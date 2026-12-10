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

// fakeKubectl records each call's arguments. A local patch (a manifest read, which
// never reaches an API server) is run by the real kubectl when REAL_KUBECTL names
// one, and otherwise answered from FAKE_DIR/fields/<file>/<jsonpath, sanitized>.
// FAKE_DIR's "state" is the live namespace: "absent", "ours" (owner label and
// restricted enforcement), "ours-unenforced" (owner label only), "admin"
// (exists, unlabeled) or "terminating" (ours, being deleted, with "polls" UID
// reads left before it is gone). "conflict" makes a conditional delete fail its
// precondition; "deletebody" saves the delete's body. "readfail" makes that many
// UID reads fail; every UID read also warns on stderr.
const fakeKubectl = `#!/usr/bin/env bash
d=$FAKE_DIR
state=$(cat "$d/state")
case "$1 $2" in
  "patch --local")
    if [ -n "${REAL_KUBECTL:-}" ]; then KUBECONFIG=/dev/null exec "$REAL_KUBECTL" "$@"; fi
    file=$(basename "$4"); path=${9#jsonpath==\{}; path=${path%%\}*}
    f="$d/fields/$file/$(printf %s "$path" | tr -c 'a-zA-Z0-9' _)"
    if [ -f "$f" ]; then sed 's/^/=/' "$f"; else echo =; fi; exit 0;;
esac
printf '%s\n' "$*" >> "$d/calls"
case "$*" in
  "create -f "*)
    if [ "$state" = absent ]; then echo "ours" > "$d/state"; echo "namespace/aei-jobs created"; exit 0; fi
    echo 'Error from server (AlreadyExists): namespaces "aei-jobs" already exists' >&2; exit 1;;
  "get namespace -o jsonpath="*" -- aei-jobs")
    case $state in ours) printf aei-samples/restricted/Active;; ours-unenforced) printf aei-samples//Active;; admin) printf //Active;;
      terminating) printf aei-samples/restricted/Terminating;; esac; exit 0;;
  "get namespace --ignore-not-found -o jsonpath={.metadata.uid} -- aei-jobs")
    echo "Warning: a deprecation notice on stderr" >&2
    if [ -f "$d/readfail" ]; then
      n=$(cat "$d/readfail"); if [ "$n" -gt 0 ]; then echo $((n-1)) > "$d/readfail"
        echo 'Error from server (ServiceUnavailable): the server is currently unable to handle the request' >&2; exit 1; fi
    fi
    if [ "$state" = terminating ]; then
      n=$(cat "$d/polls" 2>/dev/null || echo 0)
      if [ "$n" -gt 0 ]; then echo $((n-1)) > "$d/polls"; printf uid-1; else echo absent > "$d/state"; fi
    elif [ "$state" != absent ]; then printf uid-1; fi; exit 0;;
  "get namespace --ignore-not-found -o jsonpath="*" -- aei-jobs")
    case $state in ours|ours-unenforced) printf 'uid-1 42 aei-samples';; admin) printf 'uid-1 42 ';; esac; exit 0;;
  "apply -f "*) touch "$d/policies"; echo applied;;
  "delete --raw /api/v1/namespaces/aei-jobs -f -")
    cat > "$d/deletebody"
    if [ -f "$d/conflict" ]; then
      echo 'Error from server (Conflict): Operation cannot be fulfilled on namespaces "aei-jobs": Precondition failed: UID in precondition: uid-1, UID in object meta: uid-2' >&2; exit 1
    fi
    echo terminating > "$d/state"; echo '{"kind":"Namespace"}';;
  *) echo "fake kubectl: unexpected call: $*" >&2; exit 99;;
esac
`

// manifests are what the fake's local patch reports for each manifest file.
type manifests map[string]map[string]string

func good() manifests {
	return manifests{
		"ns.yaml": {".kind": "Namespace", ".metadata.name": "aei-jobs",
			`.metadata.labels.pod-security\.kubernetes\.io/enforce`: "restricted"},
		"policies.yaml": {".metadata.namespace": "aei-jobs\naei-jobs"},
		"class.yaml":    {".spec.parameters.namespace": "aei-jobs"},
	}
}

type run struct {
	dir, out, calls, state string
	err                    error
}

func sanitize(path string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
			return r
		}
		return '_'
	}, path)
}

func samplensWith(t *testing.T, state string, m manifests, env []string, setup func(dir string), args ...string) run {
	t.Helper()
	dir := t.TempDir()
	kubectl := filepath.Join(dir, "kubectl")
	if err := os.WriteFile(kubectl, []byte(fakeKubectl), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "state"), []byte(state), 0o644); err != nil {
		t.Fatal(err)
	}
	for file, fields := range m {
		fd := filepath.Join(dir, "fields", file)
		if err := os.MkdirAll(fd, 0o755); err != nil {
			t.Fatal(err)
		}
		for path, v := range fields {
			if err := os.WriteFile(filepath.Join(fd, sanitize(path)), []byte(v+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	if setup != nil {
		setup(dir)
	}
	script, _ := filepath.Abs("samplens.sh")
	cmd := exec.Command(script, args...)
	cmd.Dir = dir
	cmd.Env = append(append(os.Environ(), "KUBECTL="+kubectl, "FAKE_DIR="+dir), env...)
	out, err := cmd.CombinedOutput()
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	st, _ := os.ReadFile(filepath.Join(dir, "state"))
	return run{dir: dir, out: string(out), calls: string(calls), state: strings.TrimSpace(string(st)), err: err}
}

func samplens(t *testing.T, state string, args ...string) run {
	t.Helper()
	return samplensWith(t, state, good(), nil, nil, args...)
}

func policiesApplied(r run) bool {
	_, err := os.Stat(filepath.Join(r.dir, "policies"))
	return err == nil
}

var ensure = []string{"ensure", "ns.yaml", "policies.yaml", "class.yaml"}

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
	if !strings.Contains(r.out, "left unchanged") || !strings.Contains(r.out, "pod-security.kubernetes.io/enforce=restricted") {
		t.Fatalf("no explanation, or a handover that leaves out Pod Security:\n%s", r.out)
	}
}

// TestEnsureRequiresPodSecurity: a namespace handed over with only the owner label
// does not enforce the restricted profile, so ensure stops (and make does not
// install the class) without applying anything to it.
func TestEnsureRequiresPodSecurity(t *testing.T) {
	r := samplens(t, "ours-unenforced", ensure...)
	if r.err == nil || policiesApplied(r) {
		t.Fatalf("ensure accepted a namespace without restricted enforcement: err=%v policies=%v\n%s", r.err, policiesApplied(r), r.out)
	}
	if !strings.Contains(r.out, "label --overwrite namespace aei-jobs pod-security.kubernetes.io/enforce=restricted") {
		t.Fatalf("no fix offered:\n%s", r.out)
	}
}

// TestEnsureRejectsMismatchedTargets: the namespace checked is the namespace
// manifest's, and a policy or class aimed anywhere else stops ensure before it
// creates or applies anything.
func TestEnsureRejectsMismatchedTargets(t *testing.T) {
	for name, edit := range map[string]func(manifests){
		"policy elsewhere":   func(m manifests) { m["policies.yaml"][".metadata.namespace"] = "aei-jobs\nteam" },
		"policy unset last":  func(m manifests) { m["policies.yaml"][".metadata.namespace"] = "aei-jobs\n" },
		"class elsewhere":    func(m manifests) { m["class.yaml"][".spec.parameters.namespace"] = "aei-other" },
		"not a namespace":    func(m manifests) { m["ns.yaml"][".kind"] = "ConfigMap" },
		"two namespaces":     func(m manifests) { m["ns.yaml"][".kind"] = "Namespace\nNamespace" },
		"no enforce label":   func(m manifests) { delete(m["ns.yaml"], `.metadata.labels.pod-security\.kubernetes\.io/enforce`) },
		"bad namespace name": func(m manifests) { m["ns.yaml"][".metadata.name"] = "Kube-System" },
	} {
		m := good()
		edit(m)
		r := samplensWith(t, "absent", m, nil, nil, ensure...)
		if r.err == nil || r.calls != "" || r.state != "absent" {
			t.Fatalf("%s: err=%v state=%s calls=%q\n%s", name, r.err, r.state, r.calls, r.out)
		}
	}
}

// TestDeleteOnlyTheSamplesNamespace: delete removes the samples' own namespace,
// conditional on the UID and resourceVersion it saw, and leaves an administrator's
// (and its workloads) in place.
func TestDeleteOnlyTheSamplesNamespace(t *testing.T) {
	r := samplens(t, "ours", "delete", "ns.yaml")
	if r.err != nil || r.state != "absent" {
		t.Fatalf("ours: err=%v state=%s\n%s", r.err, r.state, r.out)
	}
	body, _ := os.ReadFile(filepath.Join(r.dir, "deletebody"))
	if !strings.Contains(string(body), `"preconditions":{"uid":"uid-1","resourceVersion":"42"}`) {
		t.Fatalf("delete was not conditional on what was seen: %s", body)
	}
	r = samplens(t, "admin", "delete", "ns.yaml")
	if r.err != nil || r.state != "admin" || !strings.Contains(r.out, "left namespace") || strings.Contains(r.calls, "delete") {
		t.Fatalf("admin: err=%v state=%s\n%s%s", r.err, r.state, r.out, r.calls)
	}
	if r := samplens(t, "absent", "delete", "ns.yaml"); r.err != nil || strings.Contains(r.calls, "delete") {
		t.Fatalf("absent: %v\n%s", r.err, r.out)
	}
}

// TestDeleteLeavesReclaimedNamespace: a namespace that changed between the check
// and the delete (an administrator reclaimed or recreated it) fails the delete's
// precondition and is left in place.
func TestDeleteLeavesReclaimedNamespace(t *testing.T) {
	r := samplensWith(t, "ours", good(), nil, func(dir string) {
		_ = os.WriteFile(filepath.Join(dir, "conflict"), nil, 0o644)
	}, "delete", "ns.yaml")
	if r.err != nil || r.state != "ours" || !strings.Contains(r.out, "left namespace") {
		t.Fatalf("err=%v state=%s\n%s", r.err, r.state, r.out)
	}
}

// TestShippedManifestsAgree runs the manifest reads with a real kubectl on the
// k8s-job sample's own files: they name one namespace, and ensure creates it.
func TestShippedManifestsAgree(t *testing.T) {
	real, err := exec.LookPath("kubectl")
	if err != nil {
		t.Skip("kubectl not installed")
	}
	samples, _ := filepath.Abs(filepath.Join("..", "..", "controller", "config", "samples"))
	args := []string{"ensure",
		filepath.Join(samples, "runtime-namespace-aei-jobs.yaml"),
		filepath.Join(samples, "runtime-namespace-aei-jobs-policies.yaml"),
		filepath.Join(samples, "agentproviderclass-k8s-job.yaml")}
	r := samplensWith(t, "absent", nil, []string{"REAL_KUBECTL=" + real}, nil, args...)
	if r.err != nil || !policiesApplied(r) {
		t.Fatalf("err=%v policies=%v\n%s", r.err, policiesApplied(r), r.out)
	}
}

// TestRejectsBadUsage: a call without its manifests never reaches kubectl.
func TestRejectsBadUsage(t *testing.T) {
	for _, args := range [][]string{{"delete"}, {"ensure", "ns.yaml", "policies.yaml"}, {"bogus"}} {
		r := samplens(t, "absent", args...)
		if r.err == nil || r.calls != "" {
			t.Fatalf("%q: err=%v calls=%q", args, r.err, r.calls)
		}
	}
}

// TestDeleteWaitsUntilGone: delete returns only once the namespace it deleted is
// no longer there (it stays Terminating while Kubernetes empties it).
func TestDeleteWaitsUntilGone(t *testing.T) {
	r := samplensWith(t, "ours", good(), []string{"SAMPLENS_POLL_SECONDS=0"}, func(dir string) {
		_ = os.WriteFile(filepath.Join(dir, "polls"), []byte("3"), 0o644)
	}, "delete", "ns.yaml")
	if r.err != nil || r.state != "absent" || !strings.Contains(r.out, "deleted") {
		t.Fatalf("err=%v state=%s\n%s", r.err, r.state, r.out)
	}
	if n := strings.Count(r.calls, "jsonpath={.metadata.uid} --"); n != 4 {
		t.Fatalf("checked for the namespace %d times, want 4 (3 while terminating, then gone):\n%s", n, r.calls)
	}
}

// TestDeleteFailsIfStillTerminating: a namespace that does not go within the wait
// is reported as a failure, not as deleted.
func TestDeleteFailsIfStillTerminating(t *testing.T) {
	r := samplensWith(t, "ours", good(), []string{"SAMPLENS_POLL_SECONDS=0", "SAMPLENS_WAIT_SECONDS=0"}, func(dir string) {
		_ = os.WriteFile(filepath.Join(dir, "polls"), []byte("1000"), 0o644)
	}, "delete", "ns.yaml")
	if r.err == nil || strings.Contains(r.out, `"aei-jobs" deleted`) || !strings.Contains(r.out, "still terminating") {
		t.Fatalf("err=%v\n%s", r.err, r.out)
	}
}

// TestEnsureRefusesTerminatingNamespace: a namespace still being deleted gets no
// policies, and make does not install the class into it.
func TestEnsureRefusesTerminatingNamespace(t *testing.T) {
	r := samplens(t, "terminating", ensure...)
	if r.err == nil || policiesApplied(r) || !strings.Contains(r.out, "being deleted") {
		t.Fatalf("err=%v policies=%v\n%s", r.err, policiesApplied(r), r.out)
	}
}

// TestDeleteRetriesFailedReads: a UID read that fails proves nothing, so delete
// retries it, and reports the namespace deleted only once a successful read shows
// it gone. One that never succeeds is a failure, not a deletion.
func TestDeleteRetriesFailedReads(t *testing.T) {
	r := samplensWith(t, "ours", good(), []string{"SAMPLENS_POLL_SECONDS=0"}, func(dir string) {
		_ = os.WriteFile(filepath.Join(dir, "readfail"), []byte("2"), 0o644)
		_ = os.WriteFile(filepath.Join(dir, "polls"), []byte("1"), 0o644)
	}, "delete", "ns.yaml")
	if r.err != nil || r.state != "absent" || !strings.Contains(r.out, "deleted") {
		t.Fatalf("transient read errors: err=%v state=%s\n%s", r.err, r.state, r.out)
	}
	r = samplensWith(t, "ours", good(), []string{"SAMPLENS_POLL_SECONDS=0", "SAMPLENS_WAIT_SECONDS=0"}, func(dir string) {
		_ = os.WriteFile(filepath.Join(dir, "readfail"), []byte("1000"), 0o644)
	}, "delete", "ns.yaml")
	if r.err == nil || strings.Contains(r.out, `"aei-jobs" deleted`) || !strings.Contains(r.out, "could not be read") {
		t.Fatalf("persistent read errors: err=%v state=%s\n%s", r.err, r.state, r.out)
	}
}
