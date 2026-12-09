// Package classapply tests apply.sh, which installs the sample provider classes by
// creating them or merge-patching only the fields a sample sets.
package classapply

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// fakeKubectl records each call's arguments, one per line. "exists" in FAKE_DIR
// makes the class exist; "create.out" (with "create.code") scripts the create's
// answer. A create or patch saves its stdin to "created" or "patched".
const fakeKubectl = `#!/usr/bin/env bash
d=$FAKE_DIR
printf '%s\n' "$*" >> "$d/calls"
case "$*" in
  "get agentproviderclass --ignore-not-found -o name -- "*) [ -f "$d/exists" ] && echo agentproviderclass.agents.x-k8s.io/x; exit 0;;
  "create -f -") cat > "$d/created"; [ -f "$d/create.out" ] && cat "$d/create.out"; exit "$(cat "$d/create.code" 2>/dev/null || echo 0)";;
  "patch agentproviderclass --type=merge --patch-file=/dev/stdin -- "*) cat > "$d/patched";;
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
	dir := t.TempDir()
	kubectl := filepath.Join(dir, "kubectl")
	if err := os.WriteFile(kubectl, []byte(fakeKubectl), 0o755); err != nil {
		t.Fatal(err)
	}
	if setup != nil {
		setup(dir)
	}
	cmd := exec.Command("./apply.sh", args...)
	cmd.Env = append(os.Environ(), "KUBECTL="+kubectl, "FAKE_DIR="+dir)
	cmd.Stdin = strings.NewReader(manifest)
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

// TestPatchesExistingClass: an existing class is merge-patched with the manifest,
// which leaves every field the manifest omits (tenants, grants) as it is. It is
// never created over, or applied.
func TestPatchesExistingClass(t *testing.T) {
	r := apply(t, touch("exists"), "k8s-job", "-")
	if r.err != nil {
		t.Fatalf("%v\n%s", r.err, r.out)
	}
	if got, ok := r.file("patched"); !ok || strings.TrimSpace(got) != strings.TrimSpace(manifest) {
		t.Fatalf("patched = %q, want the manifest", got)
	}
	if !strings.Contains(r.calls, "-- k8s-job") || strings.Contains(r.calls, "create") || strings.Contains(r.calls, "apply") {
		t.Fatalf("calls:\n%s", r.calls)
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
