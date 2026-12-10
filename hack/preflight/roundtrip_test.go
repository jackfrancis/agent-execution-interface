package preflight

// These tests drive the real Makefile (with -n: nothing runs against a cluster) to
// check that the cluster a preflight reads is the cluster its fixes and a deploy act
// on, through make's own expansion of KUBECTL rather than the text of a command.

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// repo is the repository root, from this package's directory.
const repo = "../.."

// kubeconfig writes a kubeconfig whose current context is current.
func kubeconfig(t *testing.T, current string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "kubeconfig")
	cfg := `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster: {server: "https://cluster.invalid:6443"}
contexts:
- name: admin
  context: {cluster: c, user: u}
- name: other
  context: {cluster: c, user: u}
users:
- name: u
  user: {}
current-context: ` + current + "\n"
	if err := os.WriteFile(path, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func makeDryRun(t *testing.T, args ...string) (string, error) {
	t.Helper()
	if _, err := exec.LookPath("kubectl"); err != nil {
		t.Skip("kubectl not on PATH: the Makefile reads the kubeconfig's context with it")
	}
	cmd := exec.Command("make", append([]string{"-n", "--no-print-directory"}, args...)...)
	cmd.Dir = repo
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// TestEmittedGrantRunsOnTheCheckedCluster takes the allow-tenant command the
// checker prints, runs it through make, and checks the helper would get kubectl
// aimed at the checked kubeconfig and context, each as one argument.
func TestEmittedGrantRunsOnTheCheckedCluster(t *testing.T) {
	kc := kubeconfig(t, "other")
	check := exec.Command("go", "-C", "controller", "run", "./cmd/aei-preflight", "-kubeconfig", kc, "-context", "admin")
	check.Dir = repo
	check.Stdin = strings.NewReader(`{"kind":"List","items":[` +
		`{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox","parameters":{"namespace":"{app}-runtime"}}},` +
		`{"kind":"AgentApp","metadata":{"namespace":"gofer","name":"gofer"},"spec":{"providerClassName":"isolated"}}]}`)
	report, _ := check.CombinedOutput()
	emitted := regexp.MustCompile(`make allow-tenant [^.]*TENANT_APP=gofer`).FindString(string(report))
	if emitted == "" {
		t.Fatalf("no allow-tenant command in:\n%s", report)
	}
	cmd := exec.Command("sh", "-c", emitted+" -n --no-print-directory")
	cmd.Dir = repo
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v\n%s", emitted, err, out)
	}
	want := `KUBECTL="kubectl --kubeconfig ` + kc + ` --context admin" hack/allowtenant/allow.sh`
	if !strings.Contains(string(out), want) {
		t.Errorf("%s would not run %s:\n%s", emitted, want, out)
	}
}

// TestDeployPinsOneContext: with a kubeconfig and no KUBE_CONTEXT, every kubectl
// command of a deploy and its preflight uses the context that was current when
// make started. (No PROVIDERS here: make -n still runs a recipe line holding
// $(MAKE), and the providers recipe would then run its scripts.)
func TestDeployPinsOneContext(t *testing.T) {
	kc := kubeconfig(t, "admin")
	out, err := makeDryRun(t, "deploy", "KUBECONFIG="+kc)
	if err != nil {
		t.Fatalf("make -n deploy: %v\n%s", err, out)
	}
	calls := regexp.MustCompile(`kubectl +--kubeconfig \S+( --context \S+)?`).FindAllString(out, -1)
	if len(calls) < 5 {
		t.Fatalf("found %d kubectl commands, want the deploy's:\n%s", len(calls), out)
	}
	for _, c := range calls {
		if !strings.HasSuffix(strings.TrimRight(c, `"`), "--context admin") {
			t.Errorf("unpinned kubectl command: %q", c)
		}
	}
	if !strings.Contains(out, `PREFLIGHT_CONTEXT="admin"`) {
		t.Errorf("preflight is not given the pinned context:\n%s", out)
	}
}

// TestUnsafeSelectorsAreRefused: a context or kubeconfig path make would split is
// refused before anything runs, and so is a kubeconfig with no current context.
func TestUnsafeSelectorsAreRefused(t *testing.T) {
	kc := kubeconfig(t, "admin")
	for _, args := range [][]string{
		{"allow-tenant", "KUBECONFIG=" + kc, "KUBE_CONTEXT=prod admin", "CLASS=isolated", "TENANT_NS=gofer"},
		{"allow-tenant", "KUBECONFIG=" + kc, `KUBE_CONTEXT=it's`, "CLASS=isolated", "TENANT_NS=gofer"},
	} {
		out, err := makeDryRun(t, args...)
		if err == nil || !strings.Contains(out, "must not contain whitespace or quotes") {
			t.Errorf("%q: want a refusal, got err=%v\n%s", args, err, out)
		}
	}
	none := kubeconfig(t, `""`)
	if out, err := makeDryRun(t, "deploy", "KUBECONFIG="+none); err == nil || !strings.Contains(out, "could not read the current context") {
		t.Errorf("kubeconfig without a current context: want a refusal, got err=%v\n%s", err, out)
	}
}

// TestSubMakeKeepsThePinnedContext: a recipe that switches the kubeconfig's current
// context between make's start and a sub-make (as another terminal could) does not
// move the sub-make: it inherits the context the outer make pinned.
func TestSubMakeKeepsThePinnedContext(t *testing.T) {
	if _, err := exec.LookPath("kubectl"); err != nil {
		t.Skip("kubectl not on PATH")
	}
	kc := kubeconfig(t, "admin")
	extra := filepath.Join(t.TempDir(), "extra.mk")
	mk := "pin-outer:\n" +
		"\t@kubectl --kubeconfig $(KUBECONFIG) config use-context other >/dev/null\n" +
		"\t@$(MAKE) --no-print-directory -f Makefile -f $(EXTRA) pin-inner\n" +
		"pin-inner:\n" +
		"\t@echo 'inner-context=$(KUBE_CONTEXT)'\n" +
		"\t@echo 'inner-kubectl=$(KUBECTL)'\n"
	if err := os.WriteFile(extra, []byte(mk), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("make", "--no-print-directory", "-f", "Makefile", "-f", extra, "pin-outer", "KUBECONFIG="+kc, "EXTRA="+extra)
	cmd.Dir = repo
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "inner-context=admin\n") || !strings.Contains(string(out), "--context admin\n") {
		t.Errorf("the sub-make followed the switched context:\n%s", out)
	}
	now, _ := exec.Command("kubectl", "--kubeconfig", kc, "config", "current-context").Output()
	if strings.TrimSpace(string(now)) != "other" {
		t.Fatalf("the test did not switch the file's context (now %q)", now)
	}
}
