// Package samplens tests samplens.sh, which creates and deletes a sample's runtime
// namespace without adopting or deleting one an administrator owns.
package samplens

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// fakeKubectl records each call's arguments. FAKE_DIR's "state" is "absent",
// "ours" (labeled by the samples) or "admin" (exists, unlabeled).
const fakeKubectl = `#!/usr/bin/env bash
d=$FAKE_DIR
state=$(cat "$d/state")
printf '%s\n' "$*" >> "$d/calls"
case "$*" in
  "create -f ns.yaml")
    if [ "$state" = absent ]; then echo "ours" > "$d/state"; echo "namespace/aei-jobs created"; exit 0; fi
    echo 'Error from server (AlreadyExists): namespaces "aei-jobs" already exists' >&2; exit 1;;
  "get namespace -o jsonpath={.metadata.labels.app\.kubernetes\.io/managed-by} -- aei-jobs")
    [ "$state" = ours ] && printf aei-samples; exit 0;;
  "get namespace --ignore-not-found -o name -- aei-jobs")
    [ "$state" != absent ] && echo namespace/aei-jobs; exit 0;;
  "apply -f policies.yaml") touch "$d/policies"; echo applied;;
  "delete namespace --ignore-not-found -l app.kubernetes.io/managed-by=aei-samples --field-selector metadata.name=aei-jobs")
    if [ "$state" = ours ]; then echo absent > "$d/state"; echo 'namespace "aei-jobs" deleted'; else echo "No resources found"; fi;;
  *) echo "fake kubectl: unexpected call: $*" >&2; exit 99;;
esac
`

type run struct {
	dir, out, calls, state string
	err                    error
}

func samplens(t *testing.T, state string, args ...string) run {
	t.Helper()
	dir := t.TempDir()
	kubectl := filepath.Join(dir, "kubectl")
	if err := os.WriteFile(kubectl, []byte(fakeKubectl), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "state"), []byte(state), 0o644); err != nil {
		t.Fatal(err)
	}
	script, _ := filepath.Abs("samplens.sh")
	cmd := exec.Command(script, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "KUBECTL="+kubectl, "FAKE_DIR="+dir)
	out, err := cmd.CombinedOutput()
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	st, _ := os.ReadFile(filepath.Join(dir, "state"))
	return run{dir: dir, out: string(out), calls: string(calls), state: strings.TrimSpace(string(st)), err: err}
}

func policiesApplied(r run) bool {
	_, err := os.Stat(filepath.Join(r.dir, "policies"))
	return err == nil
}

var ensure = []string{"ensure", "aei-jobs", "ns.yaml", "policies.yaml"}

// TestEnsureCreatesAndAppliesPolicies: a missing namespace is created, then gets
// its policies; re-running on the samples' own namespace is fine.
func TestEnsureCreatesAndAppliesPolicies(t *testing.T) {
	for _, state := range []string{"absent", "ours"} {
		r := samplens(t, state, ensure...)
		if r.err != nil || !policiesApplied(r) {
			t.Fatalf("%s: err=%v policies=%v\n%s", state, r.err, policiesApplied(r), r.out)
		}
	}
}

// TestEnsureLeavesAdminNamespaceAlone: an existing namespace without the samples'
// label is never applied over, relabeled, or given namespace-wide policies.
func TestEnsureLeavesAdminNamespaceAlone(t *testing.T) {
	r := samplens(t, "admin", ensure...)
	if r.err == nil {
		t.Fatal("ensure succeeded on an administrator's namespace")
	}
	if policiesApplied(r) || strings.Contains(r.calls, "apply") || strings.Contains(r.calls, "label namespace") {
		t.Fatalf("changed an administrator's namespace:\n%s", r.calls)
	}
	if !strings.Contains(r.out, "left unchanged") {
		t.Fatalf("no explanation:\n%s", r.out)
	}
}

// TestDeleteOnlyTheSamplesNamespace: delete removes the samples' own namespace, and
// leaves an administrator's (and its workloads) in place.
func TestDeleteOnlyTheSamplesNamespace(t *testing.T) {
	if r := samplens(t, "ours", "delete", "aei-jobs"); r.err != nil || r.state != "absent" {
		t.Fatalf("ours: err=%v state=%s\n%s", r.err, r.state, r.out)
	}
	r := samplens(t, "admin", "delete", "aei-jobs")
	if r.err != nil || r.state != "admin" || !strings.Contains(r.out, "left namespace") {
		t.Fatalf("admin: err=%v state=%s\n%s", r.err, r.state, r.out)
	}
	if r := samplens(t, "absent", "delete", "aei-jobs"); r.err != nil {
		t.Fatalf("absent: %v\n%s", r.err, r.out)
	}
}

// TestRejectsBadNames: a namespace argument that is not a name never reaches
// kubectl.
func TestRejectsBadNames(t *testing.T) {
	for _, args := range [][]string{{"delete", "--all"}, {"delete", "Kube-System"}, {"ensure", "a b", "ns.yaml", "p.yaml"}, {"bogus"}} {
		r := samplens(t, "absent", args...)
		if r.err == nil || r.calls != "" {
			t.Fatalf("%q: err=%v calls=%q", args, r.err, r.calls)
		}
	}
}
