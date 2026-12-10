// Package classapply tests apply.sh, which installs the sample provider classes by
// creating them or merge-patching only the fields a sample sets.
package classapply

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// fakeKubectl records each call's arguments, one per line. "exists" in FAKE_DIR
// makes the class exist; "create.out" (with "create.code") scripts the create's
// answer. A create or patch saves its stdin to "created" or "patched". A local
// patch (which never reaches an API server) is run by the real kubectl when
// REAL_KUBECTL names one, and otherwise echoes its input with a marker line.
const fakeKubectl = `#!/usr/bin/env bash
d=$FAKE_DIR
printf '%s\n' "$*" >> "$d/calls"
case "$*" in
  "patch --local -f - --type=merge -o json -p "*)
    if [ -n "${REAL_KUBECTL:-}" ]; then KUBECONFIG=/dev/null exec "$REAL_KUBECTL" "$@"; fi
    cat; echo "# local patch";;
  "get agentproviderclasses.agents.x-k8s.io --ignore-not-found -o name -- "*) [ -f "$d/exists" ] && echo agentproviderclass.agents.x-k8s.io/x; exit 0;;
  "create -f -") cat > "$d/created"; [ -f "$d/create.out" ] && cat "$d/create.out"; exit "$(cat "$d/create.code" 2>/dev/null || echo 0)";;
  "patch agentproviderclasses.agents.x-k8s.io --type=merge --patch-file=/dev/stdin -- "*) cat > "$d/patched";;
  *) echo "fake kubectl: unexpected call: $*" >&2; exit 99;;
esac
`

const manifest = "apiVersion: agents.x-k8s.io/v1alpha1\nkind: AgentProviderClass\nmetadata:\n  name: k8s-job\nspec:\n  provider: k8s-job\n"

type run struct {
	dir, out, calls string
	err             error
}

func (r run) file(name string) (string, bool) {
	b, err := os.ReadFile(filepath.Join(r.dir, name))
	return string(b), err == nil
}

func apply(t *testing.T, setup func(dir string), args ...string) run {
	t.Helper()
	return applyWith(t, manifest, nil, setup, args...)
}

// applyWith runs apply.sh with stdin as its standard input and env added.
func applyWith(t *testing.T, stdin string, env []string, setup func(dir string), args ...string) run {
	t.Helper()
	dir := t.TempDir()
	kubectl := filepath.Join(dir, "kubectl")
	if err := os.WriteFile(kubectl, []byte(fakeKubectl), 0o755); err != nil {
		t.Fatal(err)
	}
	if setup != nil {
		setup(dir)
	}
	cmd := exec.Command("./apply.sh", args...)
	cmd.Env = append(append(os.Environ(), "KUBECTL="+kubectl, "FAKE_DIR="+dir), env...)
	cmd.Stdin = strings.NewReader(stdin)
	out, err := cmd.CombinedOutput()
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	return run{dir: dir, out: string(out), calls: string(calls), err: err}
}

func touch(name string) func(string) {
	return func(dir string) { _ = os.WriteFile(filepath.Join(dir, name), nil, 0o644) }
}

// TestCreatesMissingClass: a class that does not exist is created from the
// manifest, and nothing is patched.
func TestCreatesMissingClass(t *testing.T) {
	r := apply(t, nil, "k8s-job")
	if r.err != nil {
		t.Fatalf("%v\n%s", r.err, r.out)
	}
	if got, ok := r.file("created"); !ok || strings.TrimSpace(got) != strings.TrimSpace(manifest) {
		t.Fatalf("created = %q, want the manifest", got)
	}
	if _, ok := r.file("patched"); ok {
		t.Fatal("a new class was patched")
	}
}

// TestPatchesExistingClass: an existing class is merge-patched with the manifest
// less its policy fields, which leaves every field the patch omits as it is. It is
// never created over, or applied.
func TestPatchesExistingClass(t *testing.T) {
	r := apply(t, touch("exists"), "k8s-job", "-")
	if r.err != nil {
		t.Fatalf("%v\n%s", r.err, r.out)
	}
	if got, ok := r.file("patched"); !ok || strings.TrimSpace(got) != strings.TrimSpace(manifest)+"\n# local patch" {
		t.Fatalf("patched = %q, want the manifest as the local patch left it", got)
	}
	if !strings.Contains(r.calls, `-p {"spec":{"placement":null,"tenants":null,"identityGrants":null}}`) {
		t.Fatalf("the manifest's policy fields were not dropped from the patch:\n%s", r.calls)
	}
	if !strings.Contains(r.calls, "-- k8s-job") || strings.Contains(r.calls, "create") || strings.Contains(r.calls, "apply") {
		t.Fatalf("calls:\n%s", r.calls)
	}
}

// TestReinstallLeavesPolicyAlone runs the local patch with a real kubectl: a
// re-install patches the class's own fields but never its placement, tenants or
// identity grants, so a placement opt-in the administrator removed (or a tenant
// they listed) is kept, while a new class still gets the manifest's defaults.
func TestReinstallLeavesPolicyAlone(t *testing.T) {
	real, err := exec.LookPath("kubectl")
	if err != nil {
		t.Skip("kubectl not installed")
	}
	const withPolicy = `apiVersion: agents.x-k8s.io/v1alpha1
kind: AgentProviderClass
metadata:
  name: durable
spec:
  provider: agent-substrate
  parameters:
    templateNamespace: aei-durable
  placement:
    allowUnverified: true
  tenants:
    - namespace: qa
  identityGrants:
    - namespace: qa
      audiences: [qa-agent]
`
	env := []string{"REAL_KUBECTL=" + real}
	r := applyWith(t, withPolicy, env, touch("exists"), "durable", "-")
	if r.err != nil {
		t.Fatalf("%v\n%s", r.err, r.out)
	}
	var patch struct {
		Spec map[string]any `json:"spec"`
	}
	got, _ := r.file("patched")
	if err := json.Unmarshal([]byte(got), &patch); err != nil {
		t.Fatalf("patch %q: %v", got, err)
	}
	for _, f := range []string{"placement", "tenants", "identityGrants"} {
		if _, ok := patch.Spec[f]; ok {
			t.Errorf("re-install patch sets spec.%s: %s", f, got)
		}
	}
	if patch.Spec["provider"] != "agent-substrate" || patch.Spec["parameters"] == nil {
		t.Errorf("re-install patch lost the class's own fields: %s", got)
	}

	r = applyWith(t, withPolicy, env, nil, "durable", "-")
	if created, _ := r.file("created"); r.err != nil || !strings.Contains(created, "allowUnverified: true") {
		t.Fatalf("a new class did not get the manifest's placement: err=%v\n%s", r.err, created)
	}
}

// TestPatchesWhenCreatedMeanwhile: a class created between the check and the
// create is patched rather than failing.
func TestPatchesWhenCreatedMeanwhile(t *testing.T) {
	r := apply(t, func(dir string) {
		_ = os.WriteFile(filepath.Join(dir, "create.out"), []byte(`Error from server (AlreadyExists): agentproviderclasses "k8s-job" already exists`), 0o644)
		_ = os.WriteFile(filepath.Join(dir, "create.code"), []byte("1"), 0o644)
	}, "k8s-job")
	if r.err != nil {
		t.Fatalf("%v\n%s", r.err, r.out)
	}
	if _, ok := r.file("patched"); !ok {
		t.Fatalf("not patched after AlreadyExists:\n%s", r.calls)
	}
}

// TestFailsOnOtherCreateErrors: any other create failure stops it.
func TestFailsOnOtherCreateErrors(t *testing.T) {
	r := apply(t, func(dir string) {
		_ = os.WriteFile(filepath.Join(dir, "create.out"), []byte("Error from server (Forbidden): nope"), 0o644)
		_ = os.WriteFile(filepath.Join(dir, "create.code"), []byte("1"), 0o644)
	}, "k8s-job")
	if r.err == nil {
		t.Fatal("succeeded after a forbidden create")
	}
	if _, ok := r.file("patched"); ok {
		t.Fatal("patched after a forbidden create")
	}
}

// TestRejectsBadNames: a name that is not a class name never reaches kubectl.
func TestRejectsBadNames(t *testing.T) {
	for _, args := range [][]string{{}, {"--kubeconfig=/tmp/evil"}, {"K8s-Job"}, {"a b"}} {
		r := apply(t, nil, args...)
		if r.err == nil || r.calls != "" {
			t.Fatalf("%q: err=%v calls=%q", args, r.err, r.calls)
		}
	}
}
