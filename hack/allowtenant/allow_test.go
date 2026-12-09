// Package allowtenant tests allow.sh, which `make allow-tenant`, `make samples`
// and `make register-app` use to add an entry to a provider class's spec.tenants.
package allowtenant

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// fakeKubectl records each call's arguments, one per line, and answers a get with
// the file "get" (the jsonpath read: resourceVersion, then namespace/app lines).
const fakeKubectl = `#!/usr/bin/env bash
printf '%s\n' "$*" >> "$FAKE_DIR/calls"
case "$1" in
get) cat "$FAKE_DIR/get" ;;
patch) printf '%s\n' "$*" >> "$FAKE_DIR/patches" ;;
esac
`

type run struct {
	out, calls, patches string
	err                 error
}

func allow(t *testing.T, get string, args ...string) run {
	t.Helper()
	dir := t.TempDir()
	kubectl := filepath.Join(dir, "kubectl")
	if err := os.WriteFile(kubectl, []byte(fakeKubectl), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "get"), []byte(get), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("./allow.sh", args...)
	cmd.Env = append(os.Environ(), "KUBECTL="+kubectl, "FAKE_DIR="+dir)
	out, err := cmd.CombinedOutput()
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	patches, _ := os.ReadFile(filepath.Join(dir, "patches"))
	return run{out: string(out), calls: string(calls), patches: string(patches), err: err}
}

// TestAllowCreatesListOnlyIfUnchanged: a class with no tenants gets a one-entry
// list, guarded by the resourceVersion it was read at.
func TestAllowCreatesListOnlyIfUnchanged(t *testing.T) {
	r := allow(t, "42\n", "k8s-job", "default")
	if r.err != nil {
		t.Fatalf("allow: %v\n%s", r.err, r.out)
	}
	want := `[{"op":"test","path":"/metadata/resourceVersion","value":"42"},{"op":"add","path":"/spec/tenants","value":[{"namespace":"default","app":""}]}]`
	if !strings.Contains(r.patches, want) || !strings.Contains(r.patches, "-- k8s-job") {
		t.Fatalf("patch = %q, want %s on -- k8s-job", r.patches, want)
	}
}

// TestAllowAppendsToExistingList: an existing list is appended to, never replaced.
func TestAllowAppendsToExistingList(t *testing.T) {
	r := allow(t, "7\ngofer/gofer\ndefault/\n", "isolated", "team", "pyfer")
	if r.err != nil {
		t.Fatalf("allow: %v\n%s", r.err, r.out)
	}
	want := `[{"op":"add","path":"/spec/tenants/-","value":{"namespace":"team","app":"pyfer"}}]`
	if !strings.Contains(r.patches, want) {
		t.Fatalf("patch = %q, want %s", r.patches, want)
	}
}

// TestAllowIsIdempotent: an entry already listed patches nothing, and the
// declarative entry ("default/") is told apart from an app's.
func TestAllowIsIdempotent(t *testing.T) {
	for _, args := range [][]string{{"k8s-job", "default"}, {"k8s-job", "default", "hello"}, {"k8s-job", "*", "*"}} {
		r := allow(t, "9\ndefault/\ndefault/hello\n*/*\n", args...)
		if r.err != nil || r.patches != "" {
			t.Fatalf("%v: err=%v patches=%q\n%s", args, r.err, r.patches, r.out)
		}
	}
	r := allow(t, "9\ndefault/hello\n", "k8s-job", "default")
	if !strings.Contains(r.patches, `{"namespace":"default","app":""}`) {
		t.Fatalf("declarative entry taken as already listed by an app entry: %q", r.patches)
	}
}

// TestAllowRejectsBadNames: anything that is not a name (a flag, JSON, shell) is
// refused before kubectl runs.
func TestAllowRejectsBadNames(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"k8s-job"},
		{"--kubeconfig=/tmp/evil", "default"},
		{"k8s-job", `default","app":"*`},
		{"k8s-job", "default", "$(touch PWNED)"},
		{"k8s-job", "Default"},
		{"k8s-job", "default", "-n"},
	} {
		r := allow(t, "1\n", args...)
		if r.err == nil || r.calls != "" {
			t.Fatalf("%q: err=%v calls=%q", args, r.err, r.calls)
		}
	}
}

// TestAllowRejectsOddResourceVersion: a resourceVersion that could break out of the
// patch's JSON stops it.
func TestAllowRejectsOddResourceVersion(t *testing.T) {
	r := allow(t, "1\"}]\n", "k8s-job", "default")
	if r.err == nil || r.patches != "" {
		t.Fatalf("err=%v patches=%q", r.err, r.patches)
	}
}
