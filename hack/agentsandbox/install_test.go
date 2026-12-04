// Package agentsandbox tests install.sh (what `make install-agent-sandbox` runs)
// against a fake kubectl that keeps the namespace's labels in a state dir.
package agentsandbox

import (
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// fakeKubectl keeps agent-sandbox-system in $FAKE_DIR: "exists" if it does, and
// "labels" with one key=value per line. `apply` records the manifest and, if
// "apply-drops" exists, deletes the labels it lists (what a three-way merge does
// to labels an earlier client-side apply set).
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
    printf '%s|%s|%s|%s|%s|%s' "$(label enforce)" "$(label enforce-version)" "$(label audit)" "$(label audit-version)" "$(label warn)" "$(label warn-version)";;
  "label namespace agent-sandbox-system "*)
    shift 3; over=false
    for kv in "$@"; do
      [ "$kv" = --overwrite ] && { over=true; continue; }
      k=${kv%%=*}
      if grep -q "^$k=" "$d/labels"; then
        $over || { echo "error: '$k' already has a value" >&2; exit 1; }
        grep -v "^$k=" "$d/labels" > "$d/l" || true; mv "$d/l" "$d/labels"
      fi
      echo "$kv" >> "$d/labels"
    done;;
  "apply -f "*)
    echo "$args" > "$d/applied"
    if [ -f "$d/apply-drops" ]; then
      while read -r k; do grep -v "^$k=" "$d/labels" > "$d/l" || true; mv "$d/l" "$d/labels"; done < "$d/apply-drops"
    fi;;
  *) echo "fake kubectl: unexpected call: $args" >&2; exit 99;;
esac
`

type state struct {
	exists     bool
	labels     []string // key=value
	applyDrops []string // keys
}

type result struct {
	out, labels string
	applied     bool
	err         error
}

func run(t *testing.T, s state) result {
	t.Helper()
	dir := t.TempDir()
	kubectl := filepath.Join(dir, "kubectl")
	if err := os.WriteFile(kubectl, []byte(fakeKubectl), 0o755); err != nil {
		t.Fatal(err)
	}
	if s.exists {
		os.WriteFile(filepath.Join(dir, "exists"), nil, 0o644)
	}
	os.WriteFile(filepath.Join(dir, "labels"), []byte(strings.Join(append(s.labels, ""), "\n")), 0o644)
	if len(s.applyDrops) > 0 {
		os.WriteFile(filepath.Join(dir, "apply-drops"), []byte(strings.Join(s.applyDrops, "\n")+"\n"), 0o644)
	}
	script, _ := filepath.Abs("install.sh")
	cmd := exec.Command(script, "https://example.invalid/sandbox.yaml")
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "FAKE_DIR=" + dir, "KUBECTL=" + kubectl}
	out, err := cmd.CombinedOutput()
	b, _ := os.ReadFile(filepath.Join(dir, "labels"))
	lines := strings.Fields(string(b))
	sort.Strings(lines)
	_, applyErr := os.Stat(filepath.Join(dir, "applied"))
	return result{out: string(out), labels: strings.Join(lines, " "), applied: applyErr == nil, err: err}
}

const (
	enforceBaseline   = "pod-security.kubernetes.io/enforce=baseline"
	enforcePrivileged = "pod-security.kubernetes.io/enforce=privileged"
	auditRestricted   = "pod-security.kubernetes.io/audit=restricted"
	auditBaseline     = "pod-security.kubernetes.io/audit=baseline"
)

// TestInstallLabelsBeforeApply: a missing namespace is created and labelled
// baseline (audit restricted) before upstream's manifest is applied.
func TestInstallLabelsBeforeApply(t *testing.T) {
	r := run(t, state{})
	if r.err != nil {
		t.Fatalf("install: %v\n%s", r.err, r.out)
	}
	if !r.applied || r.labels != auditRestricted+" "+enforceBaseline {
		t.Errorf("applied=%v labels=%q", r.applied, r.labels)
	}

	// An existing namespace with only an admin's audit label keeps that label.
	r = run(t, state{exists: true, labels: []string{auditBaseline}})
	if r.err != nil {
		t.Fatalf("install: %v\n%s", r.err, r.out)
	}
	if r.labels != auditBaseline+" "+enforceBaseline {
		t.Errorf("labels = %q, want the admin's audit label kept", r.labels)
	}
}

// TestInstallKeepsAdminEnforce: an admin's enforce label is neither replaced nor
// lost to the apply's three-way merge; "restricted" stops before anything is applied.
func TestInstallKeepsAdminEnforce(t *testing.T) {
	r := run(t, state{exists: true, labels: []string{enforcePrivileged}, applyDrops: []string{"pod-security.kubernetes.io/enforce"}})
	if r.err != nil {
		t.Fatalf("install: %v\n%s", r.err, r.out)
	}
	if r.labels != enforcePrivileged {
		t.Errorf("labels = %q, want the admin's %s put back", r.labels, enforcePrivileged)
	}

	r = run(t, state{exists: true, labels: []string{"pod-security.kubernetes.io/enforce=restricted"}})
	if r.err == nil || r.applied {
		t.Fatalf("restricted namespace: err=%v applied=%v\n%s", r.err, r.applied, r.out)
	}
	if r.labels != "pod-security.kubernetes.io/enforce=restricted" {
		t.Errorf("labels changed: %q", r.labels)
	}
}

// TestInstallRestoresOwnLabels: the labels install.sh set are put back too if the
// apply drops them.
func TestInstallRestoresOwnLabels(t *testing.T) {
	r := run(t, state{applyDrops: []string{"pod-security.kubernetes.io/enforce", "pod-security.kubernetes.io/audit"}})
	if r.err != nil {
		t.Fatalf("install: %v\n%s", r.err, r.out)
	}
	if r.labels != auditRestricted+" "+enforceBaseline {
		t.Errorf("labels = %q", r.labels)
	}
}
