// Package preflight tests preflight.sh, the cluster read behind `make preflight`
// and the gate in `make deploy` and `make dev-up`.
package preflight

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// fakeKubectl answers the current-context lookup, the CRD lookup and the inventory
// read from files, each with its own exit status, the way kubectl can print output
// and still fail. It records each call's arguments, one per line, with every
// argument bracketed so one holding spaces stays recognizable.
const fakeKubectl = `#!/usr/bin/env bash
line=; for a in "$@"; do line="$line[$a]"; done
printf '%s\n' "$line" >> "$FAKE_DIR/calls"
case "$*" in
*"config current-context"*) cat "$FAKE_DIR/ctx.out"; exit "$(cat "$FAKE_DIR/ctx.exit")" ;;
*"get crd "*) cat "$FAKE_DIR/crd.out"; exit "$(cat "$FAKE_DIR/crd.exit")" ;;
*) cat "$FAKE_DIR/inv.out"; exit "$(cat "$FAKE_DIR/inv.exit")" ;;
esac
`

// fakeCheck records its arguments and input, and exits with check.exit.
const fakeCheck = `#!/usr/bin/env bash
printf '%s\n' "$@" > "$FAKE_DIR/check.args"
cat > "$FAKE_DIR/check.in"
echo "checker ran"
exit "$(cat "$FAKE_DIR/check.exit")"
`

type cluster struct {
	crdOut   string
	crdExit  int
	invOut   string
	invExit  int
	checkRet int
	ctxOut   string
	ctxExit  int
	env      []string
}

type result struct {
	out, calls, checkArgs, checkIn string
	ran                            bool
	code                           int
}

func preflight(t *testing.T, c cluster) result {
	t.Helper()
	dir := t.TempDir()
	write := func(name, content string, mode os.FileMode) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), mode); err != nil {
			t.Fatal(err)
		}
	}
	write("kubectl", fakeKubectl, 0o755)
	write("check", fakeCheck, 0o755)
	write("crd.out", c.crdOut, 0o644)
	write("crd.exit", strconv.Itoa(c.crdExit), 0o644)
	write("inv.out", c.invOut, 0o644)
	write("inv.exit", strconv.Itoa(c.invExit), 0o644)
	write("check.exit", strconv.Itoa(c.checkRet), 0o644)
	write("ctx.out", c.ctxOut, 0o644)
	write("ctx.exit", strconv.Itoa(c.ctxExit), 0o644)
	cmd := exec.Command("./preflight.sh")
	cmd.Env = append(os.Environ(), "KUBECTL="+filepath.Join(dir, "kubectl"), "PREFLIGHT_CMD="+filepath.Join(dir, "check"), "FAKE_DIR="+dir)
	cmd.Env = append(cmd.Env, c.env...)
	out, err := cmd.CombinedOutput()
	r := result{out: string(out)}
	if ee, ok := err.(*exec.ExitError); ok {
		r.code = ee.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	read := func(name string) (string, bool) {
		b, err := os.ReadFile(filepath.Join(dir, name))
		return string(b), err == nil
	}
	r.calls, _ = read("calls")
	r.checkArgs, r.ran = read("check.args")
	r.checkIn, _ = read("check.in")
	return r
}

const crdFound = "customresourcedefinition.apiextensions.k8s.io/agentproviderclasses.agents.x-k8s.io\n"

// TestNoCRDIsAFreshInstall: only a lookup that succeeds with nothing found skips
// the check.
func TestNoCRDIsAFreshInstall(t *testing.T) {
	r := preflight(t, cluster{})
	if r.code != 0 || r.ran || !strings.Contains(r.out, "fresh install") {
		t.Fatalf("code=%d ran=%v, want 0 without the checker\n%s", r.code, r.ran, r.out)
	}
	if !strings.Contains(r.calls, "[--ignore-not-found][-o][name]") {
		t.Errorf("the CRD lookup must tell absent from failed: %q", r.calls)
	}
}

// TestFailedCRDLookupFails: a lookup that errors (no RBAC on CRDs, the API server
// unreachable) is not a fresh install.
func TestFailedCRDLookupFails(t *testing.T) {
	r := preflight(t, cluster{crdExit: 1})
	if r.code == 0 || r.ran || !strings.Contains(r.out, "NOT checked") {
		t.Fatalf("code=%d ran=%v, want a failure without the checker\n%s", r.code, r.ran, r.out)
	}
}

// TestPartialInventoryFails: kubectl prints a valid list of what it could read and
// exits nonzero (say, AgentApps forbidden). That list must not be judged.
func TestPartialInventoryFails(t *testing.T) {
	partial := `{"apiVersion":"v1","kind":"List","items":[{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox"}}]}`
	r := preflight(t, cluster{crdOut: crdFound, invOut: partial, invExit: 1})
	if r.code == 0 || r.ran || !strings.Contains(r.out, "NOT checked") {
		t.Fatalf("code=%d ran=%v, want a failure without the checker\n%s", r.code, r.ran, r.out)
	}
}

// TestCheckerJudgesTheFullInventory: a complete read goes to the checker, whose
// exit status is the script's, with the target the fixes must name.
func TestCheckerJudgesTheFullInventory(t *testing.T) {
	inv := `{"apiVersion":"v1","kind":"List","items":[]}`
	for _, ret := range []int{0, 1} {
		r := preflight(t, cluster{crdOut: crdFound, invOut: inv, checkRet: ret,
			env: []string{"PREFLIGHT_KUBECONFIG=/k/prod config", "PREFLIGHT_CONTEXT=admin"}})
		if r.code != ret || !r.ran {
			t.Fatalf("checker exit %d: code=%d ran=%v\n%s", ret, r.code, r.ran, r.out)
		}
		if r.checkIn != inv {
			t.Errorf("checker input = %q, want the inventory", r.checkIn)
		}
		for _, want := range []string{"-kubeconfig\n/k/prod config\n", "-context\nadmin\n", "-manager-namespace\naei-system\n"} {
			if !strings.Contains(r.checkArgs, want) {
				t.Errorf("checker args %q lack %q", r.checkArgs, want)
			}
		}
	}
	if r := preflight(t, cluster{crdOut: crdFound, invOut: inv}); !strings.Contains(r.calls, "[get][agentproviderclasses.agents.x-k8s.io,agentapps.agents.x-k8s.io,agentruns.agents.x-k8s.io,namespaces][-A][-o][json]") {
		t.Errorf("inventory read = %q", r.calls)
	}
}

// TestKubeconfigContextIsPinned: given a kubeconfig without a context, the script
// resolves the file's current context once, reads through it, and hands it to the
// checker, so the fixes it prints do not follow a later switch of context.
func TestKubeconfigContextIsPinned(t *testing.T) {
	inv := `{"apiVersion":"v1","kind":"List","items":[]}`
	r := preflight(t, cluster{crdOut: crdFound, invOut: inv, ctxOut: "prod admin\n",
		env: []string{"PREFLIGHT_KUBECONFIG=/k/prod"}})
	if r.code != 0 || !r.ran {
		t.Fatalf("code=%d ran=%v\n%s", r.code, r.ran, r.out)
	}
	if !strings.Contains(r.checkArgs, "-context\nprod admin\n") {
		t.Errorf("checker args %q lack the resolved context", r.checkArgs)
	}
	reads := strings.Split(strings.TrimSpace(r.calls), "\n")[1:] // after the lookup itself
	if len(reads) != 2 {
		t.Fatalf("reads = %q, want the CRD lookup and the inventory", reads)
	}
	for _, call := range reads {
		if !strings.Contains(call, "[--context][prod admin]") {
			t.Errorf("read %q is not pinned to the resolved context", call)
		}
	}
}

// TestUnresolvedContextFails: a kubeconfig whose current context cannot be told is
// not checked, rather than checked through whatever it resolves to later.
func TestUnresolvedContextFails(t *testing.T) {
	for _, c := range []cluster{{ctxExit: 1}, {ctxOut: ""}} {
		c.crdOut, c.env = crdFound, []string{"PREFLIGHT_KUBECONFIG=/k/prod"}
		r := preflight(t, c)
		if r.code == 0 || r.ran || !strings.Contains(r.out, "KUBE_CONTEXT") {
			t.Fatalf("code=%d ran=%v, want a failure without the checker\n%s", r.code, r.ran, r.out)
		}
	}
}

// TestGivenContextIsNotResolved: an explicit context is used as given.
func TestGivenContextIsNotResolved(t *testing.T) {
	inv := `{"apiVersion":"v1","kind":"List","items":[]}`
	r := preflight(t, cluster{crdOut: crdFound, invOut: inv, env: []string{"PREFLIGHT_KUBECONFIG=/k/prod", "PREFLIGHT_CONTEXT=admin"}})
	if r.code != 0 || strings.Contains(r.calls, "current-context") || !strings.Contains(r.checkArgs, "-context\nadmin\n") {
		t.Fatalf("code=%d calls=%q args=%q", r.code, r.calls, r.checkArgs)
	}
}

// TestSelectedKubectlIsPassedOn: the kubectl executable the read used, when not the
// default, goes to the checker for the fixes it prints.
func TestSelectedKubectlIsPassedOn(t *testing.T) {
	inv := `{"apiVersion":"v1","kind":"List","items":[]}`
	r := preflight(t, cluster{crdOut: crdFound, invOut: inv, env: []string{"PREFLIGHT_KIND_CLUSTER=dev", "PREFLIGHT_KUBECTL_BIN=/opt/k8s/kubectl"}})
	if r.code != 0 || !strings.Contains(r.checkArgs, "-kubectl-bin\n/opt/k8s/kubectl\n") {
		t.Fatalf("code=%d args=%q", r.code, r.checkArgs)
	}
}
