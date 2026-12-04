// Tests for install.sh (what `make install-agent-sandbox` runs), against a fake
// kubectl that keeps the namespace's labels in a state dir, and for the filter that
// takes upstream's Namespace out of the manifest.
package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// upstreamShaped is laid out like upstream's sandbox-with-extensions.yaml: the
// Namespace first with no leading "---", then the rest.
const upstreamShaped = `apiVersion: v1
kind: Namespace
metadata:
  name: agent-sandbox-system
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: sandboxes.agents.x-k8s.io
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: agent-sandbox-controller
  namespace: agent-sandbox-system
`

func TestFilterDropsOnlyTheNamespace(t *testing.T) {
	out, err := withoutNamespace(upstreamShaped)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "kind: Namespace") {
		t.Errorf("Namespace still there:\n%s", out)
	}
	for _, want := range []string{"kind: CustomResourceDefinition", "kind: Deployment", "  namespace: agent-sandbox-system"} {
		if !strings.Contains(out, want) {
			t.Errorf("%q dropped:\n%s", want, out)
		}
	}
	if strings.HasPrefix(out, "---") || strings.Count(out, "---\n") != 1 {
		t.Errorf("documents not rejoined cleanly:\n%s", out)
	}
}

// listWithNamespace is the same objects as a v1 List: kubectl would apply its
// items, the Namespace among them.
const listWithNamespace = `apiVersion: v1
kind: List
items:
- apiVersion: v1
  kind: Namespace
  metadata:
    name: agent-sandbox-system
- apiVersion: apps/v1
  kind: Deployment
  metadata:
    name: agent-sandbox-controller
    namespace: agent-sandbox-system
`

// TestFilterDecodesObjects: the Namespace is recognized however it is written (quoted
// kind, other spacing, JSON), and other objects pass through byte for byte.
func TestFilterDecodesObjects(t *testing.T) {
	for name, m := range map[string]string{
		"quoted kind":       strings.Replace(upstreamShaped, "kind: Namespace", `kind: "Namespace"`, 1),
		"other spacing":     strings.Replace(upstreamShaped, "  name: agent-sandbox-system\n---", "  name:    agent-sandbox-system   \n---", 1),
		"JSON":              strings.Replace(upstreamShaped, "apiVersion: v1\nkind: Namespace\nmetadata:\n  name: agent-sandbox-system\n", `{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "agent-sandbox-system"}}`+"\n", 1),
		"separator comment": strings.Replace(upstreamShaped, "---\napiVersion: apps/v1", "--- # controller\napiVersion: apps/v1", 1),
	} {
		out, err := withoutNamespace(m)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if strings.Contains(out, "Namespace") || !strings.Contains(out, "kind: Deployment") || !strings.Contains(out, "kind: CustomResourceDefinition") {
			t.Errorf("%s: filtered to:\n%s", name, out)
		}
	}
}

// TestFilterRefusesWhatItCannotCheck: a List (whose items kubectl would apply),
// another Namespace, an undecodable document, a document without a kind, or a bad
// separator fails instead of being passed on.
func TestFilterRefusesWhatItCannotCheck(t *testing.T) {
	for name, m := range map[string]string{
		"List":            listWithNamespace,
		"List after":      upstreamShaped + "---\n" + listWithNamespace,
		"other Namespace": upstreamShaped + "---\napiVersion: v1\nkind: Namespace\nmetadata:\n  name: other\n",
		"two Namespaces":  upstreamShaped + "---\napiVersion: v1\nkind: Namespace\nmetadata:\n  name: agent-sandbox-system\n",
		"undecodable":     upstreamShaped + "---\nkind: [Namespace\n",
		"no kind":         upstreamShaped + "---\napiVersion: v1\nmetadata:\n  name: x\n",
		"bad separator":   strings.Replace(upstreamShaped, "---\napiVersion: apps/v1", "---x\napiVersion: apps/v1", 1),
	} {
		if out, err := withoutNamespace(m); err == nil {
			t.Errorf("%s: filter passed:\n%s", name, out)
		}
	}
}

// fakeKubectl keeps agent-sandbox-system in $FAKE_DIR: "exists" if it does, and
// "labels" with one key=value per line. `apply -f -` saves what it was given.
const fakeKubectl = `#!/usr/bin/env bash
d=$FAKE_DIR
args="$*"
echo "$args" >> "$d/calls"
touch "$d/labels"
label() { grep "^pod-security.kubernetes.io/$1=" "$d/labels" | head -n 1 | cut -d= -f2-; }
case "$args" in
  "get namespace agent-sandbox-system --ignore-not-found -o name")
    [ -f "$d/exists" ] && echo namespace/agent-sandbox-system; exit 0;;
  "create namespace agent-sandbox-system")
    [ -f "$d/exists" ] && { echo "AlreadyExists" >&2; exit 1; }; touch "$d/exists";;
  "get namespace agent-sandbox-system -o jsonpath="*)
    [ -f "$d/exists" ] || exit 1
    printf '%s|%s' "$(label enforce)" "$(label audit)";;
  "label namespace agent-sandbox-system "*)
    shift 3
    for kv in "$@"; do
      k=${kv%%=*}
      grep -q "^$k=" "$d/labels" && { echo "error: '$k' already has a value" >&2; exit 1; }
      echo "$kv" >> "$d/labels"
    done;;
  "apply -f -") cat > "$d/applied";;
  *) echo "fake kubectl: unexpected call: $args" >&2; exit 99;;
esac
`

type state struct {
	exists bool
	labels []string // key=value
}

type result struct {
	out, labels, applied, calls string
	err                         error
}

func run(t *testing.T, s state, manifest string) result {
	t.Helper()
	dir := t.TempDir()
	filter := filepath.Join(dir, "filter")
	if out, err := exec.Command("go", "build", "-o", filter, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	kubectl := filepath.Join(dir, "kubectl")
	if err := os.WriteFile(kubectl, []byte(fakeKubectl), 0o755); err != nil {
		t.Fatal(err)
	}
	if s.exists {
		os.WriteFile(filepath.Join(dir, "exists"), nil, 0o644)
	}
	os.WriteFile(filepath.Join(dir, "labels"), []byte(strings.Join(append(s.labels, ""), "\n")), 0o644)
	mf := filepath.Join(dir, "sandbox.yaml")
	os.WriteFile(mf, []byte(manifest), 0o644)
	script, _ := filepath.Abs("install.sh")
	cmd := exec.Command(script, mf)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "FAKE_DIR=" + dir, "KUBECTL=" + kubectl, "FILTER=" + filter}
	out, err := cmd.CombinedOutput()
	b, _ := os.ReadFile(filepath.Join(dir, "labels"))
	lines := strings.Fields(string(b))
	sort.Strings(lines)
	applied, _ := os.ReadFile(filepath.Join(dir, "applied"))
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	return result{out: string(out), labels: strings.Join(lines, " "), applied: string(applied), calls: string(calls), err: err}
}

const (
	enforceBaseline   = "pod-security.kubernetes.io/enforce=baseline"
	enforcePrivileged = "pod-security.kubernetes.io/enforce=privileged"
	auditRestricted   = "pod-security.kubernetes.io/audit=restricted"
	auditBaseline     = "pod-security.kubernetes.io/audit=baseline"
)

// TestInstallLabelsBeforeApply: a missing namespace is created and labelled
// baseline (audit restricted), then the manifest is applied without its Namespace.
func TestInstallLabelsBeforeApply(t *testing.T) {
	r := run(t, state{}, upstreamShaped)
	if r.err != nil {
		t.Fatalf("install: %v\n%s", r.err, r.out)
	}
	if r.labels != auditRestricted+" "+enforceBaseline {
		t.Errorf("labels = %q", r.labels)
	}
	if strings.Contains(r.applied, "kind: Namespace") || !strings.Contains(r.applied, "kind: Deployment") {
		t.Errorf("applied:\n%s", r.applied)
	}
	if i, j := strings.Index(r.calls, "label namespace"), strings.Index(r.calls, "apply -f -"); i < 0 || j < i {
		t.Errorf("namespace not labelled before the apply:\n%s", r.calls)
	}

	// An existing namespace with only an admin's audit label keeps that label.
	r = run(t, state{exists: true, labels: []string{auditBaseline}}, upstreamShaped)
	if r.err != nil {
		t.Fatalf("install: %v\n%s", r.err, r.out)
	}
	if r.labels != auditBaseline+" "+enforceBaseline {
		t.Errorf("labels = %q, want the admin's audit label kept", r.labels)
	}
}

// TestInstallKeepsAdminEnforce: an admin's enforce label is kept and nothing in the
// apply can touch it; "restricted" stops before anything is applied.
func TestInstallKeepsAdminEnforce(t *testing.T) {
	r := run(t, state{exists: true, labels: []string{enforcePrivileged}}, upstreamShaped)
	if r.err != nil {
		t.Fatalf("install: %v\n%s", r.err, r.out)
	}
	if r.labels != enforcePrivileged || strings.Contains(r.calls, "label namespace") {
		t.Errorf("labels = %q, calls:\n%s", r.labels, r.calls)
	}

	r = run(t, state{exists: true, labels: []string{"pod-security.kubernetes.io/enforce=restricted"}}, upstreamShaped)
	if r.err == nil || r.applied != "" {
		t.Fatalf("restricted namespace: err=%v applied=%q\n%s", r.err, r.applied, r.out)
	}
}

// TestInstallStopsOnUnfilterableManifest: if the filter cannot take the Namespace out,
// nothing is created, labelled or applied.
func TestInstallStopsOnUnfilterableManifest(t *testing.T) {
	r := run(t, state{}, listWithNamespace)
	if r.err == nil || r.calls != "" {
		t.Fatalf("err=%v calls:\n%s", r.err, r.calls)
	}
}
