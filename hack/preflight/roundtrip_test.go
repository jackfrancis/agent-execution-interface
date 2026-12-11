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

// inherited are the caller's variables that would change what these makes select
// or run: cluster selectors, a kubectl override, the preflight switch, the
// providers to wire, and an outer make's flags.
var inherited = []string{"KUBECONFIG", "KUBE_CONTEXT", "KIND_CLUSTER", "KUBECTL", "KUBECTL_BIN",
	"PREFLIGHT", "PROVIDERS", "PROVIDER", "MAKEFLAGS", "MFLAGS", "MAKELEVEL", "GNUMAKEFLAGS", "MAKEFILES"}

// isolated runs cmd in the repository with the caller's environment minus
// inherited, plus extra, so a test sees only the selection it sets itself.
func isolated(cmd *exec.Cmd, extra ...string) *exec.Cmd {
	cmd.Dir = repo
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		drop := false
		for _, v := range inherited {
			drop = drop || name == v
		}
		if !drop {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, extra...)
	return cmd
}

func needKubectl(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("kubectl"); err != nil {
		t.Skip("kubectl not on PATH: the Makefile reads the kubeconfig's context with it")
	}
}

// makeDryRun runs make -n with args, in an isolated environment plus env.
func makeDryRun(t *testing.T, env []string, args ...string) (string, error) {
	t.Helper()
	needKubectl(t)
	out, err := isolated(exec.Command("make", append([]string{"-n", "--no-print-directory"}, args...)...), env...).CombinedOutput()
	return string(out), err
}

// TestEmittedGrantRunsOnTheCheckedCluster takes the allow-tenant command the
// checker prints, runs it through make, and checks the helper would get kubectl
// aimed at the checked kubeconfig and context, each as one argument.
func TestEmittedGrantRunsOnTheCheckedCluster(t *testing.T) {
	needKubectl(t)
	kc := kubeconfig(t, "other")
	check := isolated(exec.Command("go", "-C", "controller", "run", "./cmd/aei-preflight", "-kubeconfig", kc, "-context", "admin"))
	check.Stdin = strings.NewReader(`{"kind":"List","items":[` +
		`{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox","parameters":{"namespace":"{app}-runtime"}}},` +
		`{"kind":"AgentApp","metadata":{"namespace":"gofer","name":"gofer"},"spec":{"providerClassName":"isolated"}}]}`)
	report, _ := check.CombinedOutput()
	emitted := regexp.MustCompile(`make allow-tenant .*?TENANT_APP=gofer`).FindString(string(report))
	if emitted == "" {
		t.Fatalf("no allow-tenant command in:\n%s", report)
	}
	out, err := isolated(exec.Command("sh", "-c", emitted+" -n --no-print-directory")).CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v\n%s", emitted, err, out)
	}
	want := `KUBECTL="kubectl --kubeconfig ` + kc + ` --context admin" hack/allowtenant/allow.sh`
	if !strings.Contains(string(out), want) {
		t.Errorf("%s would not run %s:\n%s", emitted, want, out)
	}
}

// TestDeployPinsOneContext: with a kubeconfig and no usable KUBE_CONTEXT (unset, or
// set empty on the command line or in the environment), every kubectl command of a
// deploy and its preflight uses the context that was current when make started.
// PROVIDERS is forced empty: make -n still runs a recipe line holding $(MAKE), and
// the providers recipe would then run its scripts.
func TestDeployPinsOneContext(t *testing.T) {
	kc := kubeconfig(t, "admin")
	for _, tc := range []struct {
		name string
		env  []string
		args []string
	}{
		{"unset", nil, nil},
		{"empty on the command line", nil, []string{"KUBE_CONTEXT="}},
		{"empty in the environment", []string{"KUBE_CONTEXT="}, nil},
	} {
		out, err := makeDryRun(t, tc.env, append([]string{"deploy", "KUBECONFIG=" + kc, "PROVIDERS="}, tc.args...)...)
		if err != nil {
			t.Fatalf("%s: make -n deploy: %v\n%s", tc.name, err, out)
		}
		calls := regexp.MustCompile(`kubectl +--kubeconfig \S+( --context \S+)?`).FindAllString(out, -1)
		if len(calls) < 5 {
			t.Fatalf("%s: found %d kubectl commands, want the deploy's:\n%s", tc.name, len(calls), out)
		}
		for _, c := range calls {
			if !strings.HasSuffix(strings.TrimRight(c, `"`), "--context admin") {
				t.Errorf("%s: unpinned kubectl command: %q", tc.name, c)
			}
		}
		if !strings.Contains(out, `PREFLIGHT_CONTEXT="admin"`) {
			t.Errorf("%s: preflight is not given the pinned context:\n%s", tc.name, out)
		}
	}
}

// TestUnsafeSelectorsAreRefused: a kubeconfig path, context, kind cluster or kubectl
// binary outside the plain-value allowlist is refused before any shell sees it:
// one written into a command (even from a kubeconfig file's own current context)
// runs nothing. So is a kubeconfig with no current context, and a KUBECTL given
// from outside, which would replace the selected cluster's flags.
func TestUnsafeSelectorsAreRefused(t *testing.T) {
	needKubectl(t)
	dir := t.TempDir()
	marker := func(name string) string { return filepath.Join(dir, name) }
	kc := kubeconfig(t, "admin")
	evil := filepath.Join(dir, "evil.kubeconfig")
	b, _ := os.ReadFile(kc)
	cfg := strings.Replace(string(b), "current-context: admin", `current-context: "admin;touch `+marker("from-context")+`"`, 1)
	if err := os.WriteFile(evil, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args []string
		env  []string
		want string
	}{
		{[]string{"allow-tenant", "KUBECONFIG=" + kc, "KUBE_CONTEXT=prod admin"}, nil, "KUBE_CONTEXT must be a plain value"},
		{[]string{"allow-tenant", "KUBECONFIG=" + kc, "KUBE_CONTEXT=it's"}, nil, "KUBE_CONTEXT must be a plain value"},
		{[]string{"deploy", "KUBECONFIG=x';touch " + marker("from-path") + ";'"}, nil, "KUBECONFIG must be a plain value"},
		// abspath drops the unsafe component here; the path as given is checked too.
		{[]string{"deploy", "KUBECONFIG=" + filepath.Dir(kc) + "/x;touch " + marker("from-dropped") + "/../kubeconfig"}, nil, "KUBECONFIG must be a plain value"},
		{[]string{"deploy", "KUBECONFIG=" + evil}, nil, "KUBE_CONTEXT must be a plain value"},
		{[]string{"smoke", "KIND_CLUSTER=dev;touch " + marker("from-kind")}, nil, "KIND_CLUSTER must be a plain value"},
		{[]string{"smoke", "KIND_CLUSTER=dev", "KUBECTL_BIN=kubectl;touch " + marker("from-bin")}, nil, "KUBECTL_BIN must be a plain value"},
		{[]string{"deploy", "KUBECONFIG=" + kc, "KUBECTL=kubectl"}, nil, "KUBECTL is set from the command line"},
		{[]string{"smoke", "KIND_CLUSTER=dev"}, []string{"KUBECTL=kubectl"}, "KUBECTL is set from the environment"},
		{[]string{"deploy", "KUBECONFIG=" + kubeconfig(t, `""`)}, nil, "could not read the current context"},
	} {
		out, err := makeDryRun(t, tc.env, append(tc.args, "CLASS=isolated", "TENANT_NS=gofer", "PROVIDERS=")...)
		if err == nil || !strings.Contains(out, tc.want) {
			t.Errorf("%q: want %q, got err=%v\n%s", tc.args, tc.want, err, out)
		}
	}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "from-") {
			t.Errorf("a refused selector ran a command: %s exists", e.Name())
		}
	}
}

// TestKubectlBinIsUsed: KUBECTL_BIN replaces only the executable (also for reading
// the kubeconfig's context); the selected cluster's flags stay.
func TestKubectlBinIsUsed(t *testing.T) {
	needKubectl(t)
	bin, _ := exec.LookPath("kubectl")
	kc := kubeconfig(t, "admin")
	out, err := makeDryRun(t, nil, "allow-tenant", "KUBECONFIG="+kc, "KUBECTL_BIN="+bin, "CLASS=isolated", "TENANT_NS=gofer")
	if err != nil || !strings.Contains(out, `KUBECTL="`+bin+` --kubeconfig `+kc+` --context admin"`) {
		t.Fatalf("err=%v\n%s", err, out)
	}
	// A binary that cannot read the file stops make rather than leave it unpinned.
	if out, err := makeDryRun(t, nil, "allow-tenant", "KUBECONFIG="+kc, "KUBECTL_BIN=/nonexistent/kubectl"); err == nil || !strings.Contains(out, "could not read the current context") {
		t.Errorf("want a refusal, got err=%v\n%s", err, out)
	}
}

// TestSubMakeKeepsThePinnedContext: a recipe that switches the kubeconfig's current
// context between make's start and a sub-make (as another terminal could) does not
// move the sub-make: SUBMAKE_ARGS passes it the context the outer make pinned. That
// holds also when the outer make was given KUBE_CONTEXT= (empty), which stays in
// make's recursive flags and would otherwise beat the exported value.
func TestSubMakeKeepsThePinnedContext(t *testing.T) {
	needKubectl(t)
	for _, outer := range [][]string{nil, {"KUBE_CONTEXT="}} {
		kc := kubeconfig(t, "admin")
		extra := filepath.Join(t.TempDir(), "extra.mk")
		mk := "pin-outer:\n" +
			"\t@kubectl --kubeconfig $(KUBECONFIG) config use-context other >/dev/null\n" +
			"\t@$(MAKE) $(SUBMAKE_ARGS) --no-print-directory -f Makefile -f $(EXTRA) pin-inner\n" +
			"pin-inner:\n" +
			"\t@echo 'inner-context=$(KUBE_CONTEXT)'\n" +
			"\t@echo 'inner-kubectl=$(KUBECTL)'\n"
		if err := os.WriteFile(extra, []byte(mk), 0o644); err != nil {
			t.Fatal(err)
		}
		args := append([]string{"--no-print-directory", "-f", "Makefile", "-f", extra, "pin-outer", "KUBECONFIG=" + kc, "EXTRA=" + extra}, outer...)
		out, err := isolated(exec.Command("make", args...)).CombinedOutput()
		if err != nil {
			t.Fatalf("%q: make: %v\n%s", outer, err, out)
		}
		if !strings.Contains(string(out), "inner-context=admin\n") || !strings.Contains(string(out), "--context admin\n") {
			t.Errorf("%q: the sub-make followed the switched context:\n%s", outer, out)
		}
		now, _ := exec.Command("kubectl", "--kubeconfig", kc, "config", "current-context").Output()
		if strings.TrimSpace(string(now)) != "other" {
			t.Fatalf("%q: the test did not switch the file's context (now %q)", outer, now)
		}
	}
}

// recipeLines returns a Makefile's recipe lines, each with its backslash
// continuations joined, as the shell would get them.
func recipeLines(t *testing.T, file string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repo, file))
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	cur := ""
	for _, line := range strings.Split(string(b), "\n") {
		if cur == "" && !strings.HasPrefix(line, "\t") {
			continue
		}
		cur += strings.TrimSuffix(line, "\\") + " "
		if !strings.HasSuffix(line, "\\") {
			lines = append(lines, cur)
			cur = ""
		}
	}
	return lines
}

// TestEverySubMakeIsPinned: every recursive make of this Makefile is written
// `$(MAKE) $(SUBMAKE_ARGS) ...`, so it carries the pinned cluster and make -n still
// recurses into it; only calls into controller/'s own Makefile, which selects no
// cluster, omit SUBMAKE_ARGS. And no line that recurses also writes to the
// cluster, since make -n runs such a line.
func TestEverySubMakeIsPinned(t *testing.T) {
	recursive := regexp.MustCompile(`\$\(MAKE\)`)
	// A sub-make of this Makefile is pinned (SUBMAKE_ARGS, which also clears the raw
	// provider variables); one of controller/'s needs only the clearing.
	pinned := regexp.MustCompile(`\$\(MAKE\) \$\(SUBMAKE_ARGS\)|\$\(MAKE\) \$\(CLEAR_PROVIDERS\)( --no-print-directory)? -C controller `)
	writers := []string{"$(KUBECTL)", "$(CLASS_APPLY)", "$(INSTALL_K8S_JOB)", "$(APPLY_ISOLATED_CLASS)",
		"$(ALLOW_TENANT)", "$(AUTHORITY)", "$(APPLY_INSTALL)", "$(SAMPLE_NS_SCRIPT)", "$(PREFLIGHT_GATE)"}
	// SUBMAKE_ARGS starts by clearing the raw provider variables, so a sub-make of
	// this Makefile never holds the value make forwarded, even one that consumes
	// the validated list (set after it on the line).
	mf, err := os.ReadFile(filepath.Join(repo, "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"\nCLEAR_PROVIDERS := PROVIDERS= PROVIDER=\n", "\nSUBMAKE_ARGS  = $(CLEAR_PROVIDERS) "} {
		if !strings.Contains(string(mf), want) {
			t.Errorf("Makefile does not define %q", strings.TrimSpace(want))
		}
	}
	for _, file := range []string{"Makefile", "hack/aks/aks.mk"} {
		for _, line := range recipeLines(t, file) {
			n := len(recursive.FindAllString(line, -1))
			if n == 0 {
				continue
			}
			if len(pinned.FindAllString(line, -1)) != n {
				t.Errorf("%s: a sub-make not written $(MAKE) $(SUBMAKE_ARGS) (or $(MAKE) $(CLEAR_PROVIDERS) -C controller): %s", file, strings.TrimSpace(line))
			}
			// Handing KUBECTL to a sub-make as a value runs nothing here.
			bare := strings.ReplaceAll(line, `KUBECTL="$(KUBECTL)"`, "")
			for _, w := range writers {
				if strings.Contains(bare, w) {
					t.Errorf("%s: a line that recurses also runs %s, which make -n would run: %s", file, w, strings.TrimSpace(line))
				}
			}
		}
	}
}

// TestDryRunShowsRecursion: make -n recurses into sub-makes, so it shows what they
// would run (here, push's image build), and runs no command that writes to the
// cluster (here, providers with a kubectl that records every call).
func TestDryRunShowsRecursion(t *testing.T) {
	out, err := makeDryRun(t, nil, "push", "IMG=registry.example/aei-manager:t", "KIND_CLUSTER=dev")
	if err != nil || !strings.Contains(out, "-f controller/Dockerfile -t registry.example/aei-manager:t") {
		t.Errorf("make -n push does not show the build it would run: err=%v\n%s", err, out)
	}
	dir := t.TempDir()
	fake := filepath.Join(dir, "kubectl")
	log := filepath.Join(dir, "calls")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\necho \"$*\" >> "+log+"\ncase \"$*\" in *current-context*) echo kind-dev;; esac\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	out, err = makeDryRun(t, nil, "providers", "PROVIDERS=k8s-job,agent-sandbox,agent-substrate", "KIND_CLUSTER=dev", "KUBECTL_BIN="+fake)
	if err != nil {
		t.Fatalf("make -n providers: %v\n%s", err, out)
	}
	calls, _ := os.ReadFile(log)
	for _, c := range strings.Split(strings.TrimSpace(string(calls)), "\n") {
		if c != "" && !strings.HasPrefix(c, "config ") {
			t.Errorf("make -n providers ran kubectl %q", c)
		}
	}
	if !strings.Contains(out, "durable-class-hints") && !strings.Contains(out, "snapshotLocation") {
		t.Errorf("make -n providers does not show the durable hints sub-make:\n%s", out)
	}
}

// TestCheckClusterUsesKubectlBin: with the selected kubectl the only one there is
// (not on PATH), check-cluster finds the kind cluster's context through it.
func TestCheckClusterUsesKubectlBin(t *testing.T) {
	const path = "/usr/bin:/bin"
	for _, d := range strings.Split(path, ":") {
		if _, err := os.Stat(filepath.Join(d, "kubectl")); err == nil {
			t.Skip("a kubectl is on the minimal PATH")
		}
		if _, err := os.Stat(filepath.Join(d, "make")); err == nil {
			goto found
		}
	}
	t.Skip("make is not on the minimal PATH")
found:
	dir := t.TempDir()
	fake := filepath.Join(dir, "kubectl")
	script := "#!/bin/sh\ncase \"$*\" in *current-context*) echo kind-blue;; *get-contexts*) echo kind-blue;; esac\n"
	if err := os.WriteFile(fake, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := isolated(exec.Command("/usr/bin/make", "--no-print-directory", "check-cluster", "KUBECTL_BIN="+fake), "PATH="+path)
	if _, err := os.Stat("/usr/bin/make"); err != nil {
		cmd = isolated(exec.Command("/bin/make", "--no-print-directory", "check-cluster", "KUBECTL_BIN="+fake), "PATH="+path)
	}
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "targeting kind cluster 'blue'") {
		t.Errorf("check-cluster with only KUBECTL_BIN: err=%v\n%s", err, out)
	}
}

// TestKindDiscoveryUsesKubectlBin: the default KIND_CLUSTER comes from the current
// context as KUBECTL_BIN reports it, not whatever kubectl is first on PATH, so a
// teardown deletes the kind cluster the selected kubectl is on.
func TestKindDiscoveryUsesKubectlBin(t *testing.T) {
	dir := t.TempDir()
	fake := filepath.Join(dir, "kubectl")
	script := "#!/bin/sh\ncase \"$*\" in *current-context*) echo kind-blue;; esac\n"
	if err := os.WriteFile(fake, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	// A kubectl on PATH that reports another cluster.
	other := filepath.Join(dir, "path")
	if err := os.MkdirAll(other, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(other, "kubectl"), []byte(strings.Replace(script, "kind-blue", "kind-red", 1)), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := isolated(exec.Command("make", "-n", "--no-print-directory", "kind-down", "KUBECTL_BIN="+fake), "PATH="+other+":"+os.Getenv("PATH"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n kind-down: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "delete cluster --name blue") {
		t.Errorf("kind-down would not delete the cluster KUBECTL_BIN is on:\n%s", out)
	}
}

// TestSelectedKubectlReachesTheFixes: a KUBECTL_BIN given as a relative path is made
// absolute, handed to the preflight, and kept in the grant the checker prints,
// which still names it once run through make.
func TestSelectedKubectlReachesTheFixes(t *testing.T) {
	needKubectl(t)
	real, _ := exec.LookPath("kubectl")
	dir := t.TempDir()
	if err := os.Symlink(real, filepath.Join(dir, "kubectl")); err != nil {
		t.Fatal(err)
	}
	abs, _ := filepath.Abs(repo)
	rel, err := filepath.Rel(abs, filepath.Join(dir, "kubectl"))
	if err != nil {
		t.Fatal(err)
	}
	kc := kubeconfig(t, "admin")
	out, err := makeDryRun(t, nil, "preflight", "KUBECONFIG="+kc, "KUBECTL_BIN="+rel)
	want := filepath.Join(dir, "kubectl")
	if err != nil || !strings.Contains(out, `PREFLIGHT_KUBECTL_BIN="`+want+`"`) || !strings.Contains(out, `KUBECTL="`+want+` --kubeconfig`) {
		t.Fatalf("relative KUBECTL_BIN not made absolute for the preflight: err=%v\n%s", err, out)
	}
	// The checker's grant carries it, and make runs the helper with it.
	check := isolated(exec.Command("go", "-C", "controller", "run", "./cmd/aei-preflight", "-kubeconfig", kc, "-context", "admin", "-kubectl-bin", want))
	check.Stdin = strings.NewReader(`{"kind":"List","items":[` +
		`{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox","parameters":{"namespace":"{app}-runtime"}}},` +
		`{"kind":"AgentApp","metadata":{"namespace":"gofer","name":"gofer"},"spec":{"providerClassName":"isolated"}}]}`)
	report, _ := check.CombinedOutput()
	emitted := regexp.MustCompile(`make allow-tenant .*?TENANT_APP=gofer`).FindString(string(report))
	if !strings.Contains(emitted, "KUBECTL_BIN="+want) {
		t.Fatalf("the grant does not name the selected kubectl: %q\n%s", emitted, report)
	}
	ran, err := isolated(exec.Command("sh", "-c", emitted+" -n --no-print-directory")).CombinedOutput()
	if err != nil || !strings.Contains(string(ran), `KUBECTL="`+want+` --kubeconfig `+kc+` --context admin" hack/allowtenant/allow.sh`) {
		t.Errorf("%s does not run the helper with the selected kubectl: err=%v\n%s", emitted, err, ran)
	}
}

// TestDryRunTestRunsNoTests: make -n test prints the test commands without running
// them (recording go and bash stubs first on PATH see no call), while still
// recursing into the generated-code check to show it.
func TestDryRunTestRunsNoTests(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "calls")
	for _, tool := range []string{"go", "bash"} {
		stub := "#!/bin/sh\necho \"" + tool + " $*\" >> " + log + "\n"
		if err := os.WriteFile(filepath.Join(dir, tool), []byte(stub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	needKubectl(t)
	out, err := isolated(exec.Command("make", "-n", "--no-print-directory", "test", "KIND_CLUSTER=dev"), "PATH="+dir+":"+os.Getenv("PATH")).CombinedOutput()
	if err != nil {
		t.Fatalf("make -n test: %v\n%s", err, out)
	}
	if calls, _ := os.ReadFile(log); len(calls) > 0 {
		t.Errorf("make -n test ran:\n%s", calls)
	}
	for _, want := range []string{"go test ./...", "cluster_test.sh", "zz_generated.deepcopy.go"} {
		if !strings.Contains(string(out), want) {
			t.Errorf("make -n test does not show %q:\n%s", want, out)
		}
	}
}

// TestProvidersListIsParsedOnce: a spaced PROVIDERS list installs and hints alike.
func TestProvidersListIsParsedOnce(t *testing.T) {
	dir := t.TempDir()
	fake := filepath.Join(dir, "kubectl")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\ncase \"$*\" in *current-context*) echo kind-dev;; esac\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, list := range []string{"k8s-job,agent-substrate", "k8s-job, agent-substrate", "k8s-job agent-substrate"} {
		out, err := makeDryRun(t, nil, "providers", "PROVIDERS="+list, "KIND_CLUSTER=dev", "KUBECTL_BIN="+fake)
		if err != nil {
			t.Fatalf("%q: %v\n%s", list, err, out)
		}
		if !strings.Contains(out, "for p in k8s-job agent-substrate; do") || !strings.Contains(out, "snapshotLocation") {
			t.Errorf("%q: the install loop and the durable hints do not both see agent-substrate:\n%s", list, out)
		}
	}
}

// fakeCluster writes a kubectl stub named kubectl in dir that answers for kind
// cluster dev: its contexts, an AEI CRD, and inventory (a JSON list), recording
// every call in dir/calls.
func fakeCluster(t *testing.T, dir, inventory string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "inventory.json"), []byte(inventory), 0o644); err != nil {
		t.Fatal(err)
	}
	stub := "#!/bin/sh\necho \"$*\" >> " + filepath.Join(dir, "calls") + "\n" +
		"case \"$*\" in\n" +
		"*current-context*|*get-contexts*) echo kind-dev ;;\n" +
		"*'get crd'*) echo customresourcedefinition.apiextensions.k8s.io/agentproviderclasses.agents.x-k8s.io ;;\n" +
		"*' get agentproviderclasses.agents.x-k8s.io,'*) cat " + filepath.Join(dir, "inventory.json") + " ;;\n" +
		"esac\n"
	if err := os.WriteFile(filepath.Join(dir, "kubectl"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
}

// TestPreflightInheritsNothing: a real make preflight, with the default kubectl (a
// stub first on PATH) and a caller environment full of stale PREFLIGHT_* values,
// prints fixes for the cluster and client it read with, judged by the real checker.
func TestPreflightInheritsNothing(t *testing.T) {
	dir := t.TempDir()
	fakeCluster(t, dir, `{"kind":"List","items":[`+
		`{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox","parameters":{"namespace":"{app}-runtime"}}},`+
		`{"kind":"AgentApp","metadata":{"namespace":"gofer","name":"gofer"},"spec":{"providerClassName":"isolated"}}]}`)
	impostor := filepath.Join(dir, "impostor")
	if err := os.WriteFile(impostor, []byte("#!/bin/sh\necho 'OK    impostor'\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := isolated(exec.Command("make", "--no-print-directory", "preflight", "KIND_CLUSTER=dev"),
		"PATH="+dir+":"+os.Getenv("PATH"),
		"PREFLIGHT_KUBECTL_BIN=/opt/previous/kubectl", "PREFLIGHT_KUBECONFIG=/old/kubeconfig",
		"PREFLIGHT_CONTEXT=old", "PREFLIGHT_KIND_CLUSTER=old", "PREFLIGHT_MANAGER_NAMESPACE=elsewhere",
		"PREFLIGHT_CMD="+impostor)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("an ungranted app passed:\n%s", out)
	}
	s := string(out)
	if strings.Contains(s, "impostor") {
		t.Fatalf("an inherited PREFLIGHT_CMD replaced the checker:\n%s", s)
	}
	if !strings.Contains(s, "make allow-tenant KIND_CLUSTER=dev CLASS=isolated TENANT_NS=gofer TENANT_APP=gofer") {
		t.Errorf("the grant is not aimed at kind cluster dev with the default kubectl:\n%s", s)
	}
	for _, stale := range []string{"/opt/previous", "/old/kubeconfig", "KUBE_CONTEXT=old", "KIND_CLUSTER=old"} {
		if strings.Contains(s, stale) {
			t.Errorf("the fixes inherited %q:\n%s", stale, s)
		}
	}
}

// providersRefused reports whether make refused a provider value: one that is not
// a known provider name, or a command-line value holding a `$`, refused for every
// goal since make forwards command-line values to every child.
func providersRefused(out string) bool {
	return strings.Contains(out, "may name only") || strings.Contains(out, "given on the command line may not contain '$'")
}

// TestUnknownProvidersAreRefused: PROVIDERS and PROVIDER may name only the known
// providers. Anything else, shell syntax or a typo late in the list, stops make
// before any recipe runs, so nothing is installed and nothing it holds runs.
func TestUnknownProvidersAreRefused(t *testing.T) {
	dir := t.TempDir()
	fakeCluster(t, dir, `{"kind":"List","items":[]}`)
	marker := filepath.Join(dir, "ran")
	for _, args := range [][]string{
		{"providers", "PROVIDERS=k8s-job;touch " + marker},
		{"providers", "PROVIDERS=agent-substrate,$$(touch " + marker + ")"},
		{"providers", "PROVIDERS=k8s-job,agent-sandobx"},
		{"provider", "PROVIDER=k8s-job;touch " + marker},
		{"deploy", "PROVIDERS=k8s-job agent-sandbox x"},
	} {
		// Run for real (not -n): the refusal must come before any recipe.
		out, err := isolated(exec.Command("make", append([]string{"--no-print-directory", "KIND_CLUSTER=dev"}, args...)...),
			"PATH="+dir+":"+os.Getenv("PATH")).CombinedOutput()
		if err == nil || !providersRefused(string(out)) {
			t.Errorf("%q: want a refusal, got err=%v\n%s", args, err, out)
		}
	}
	if _, err := os.Stat(marker); err == nil {
		t.Error("a refused PROVIDERS value ran a command")
	}
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	for _, c := range strings.Split(strings.TrimSpace(string(calls)), "\n") {
		if c != "" && !strings.HasPrefix(c, "config ") {
			t.Errorf("kubectl was run for a refused provider list: %q", c)
		}
	}
}

// TestProviderInputIsReadLiterally: a PROVIDERS or PROVIDER value that would run a
// make function if expanded, given on the command line or in the environment, is
// refused without being expanded (the marker it would create never appears).
func TestProviderInputIsReadLiterally(t *testing.T) {
	needKubectl(t)
	dir := t.TempDir()
	marker := filepath.Join(dir, "expanded")
	fn := "$(shell touch " + marker + ")"
	for _, tc := range []struct {
		args []string
		env  []string
	}{
		{[]string{"-n", "deploy", "KIND_CLUSTER=dev", "PROVIDERS=k8s-job" + fn}, nil},
		{[]string{"-n", "deploy", "KIND_CLUSTER=dev"}, []string{"PROVIDERS=k8s-job" + fn}},
		{[]string{"-n", "providers", "KIND_CLUSTER=dev"}, []string{"PROVIDERS=" + fn}},
		{[]string{"-n", "provider", "KIND_CLUSTER=dev", "PROVIDER=" + fn}, nil},
		{[]string{"-n", "provider", "KIND_CLUSTER=dev"}, []string{"PROVIDER=" + fn}},
	} {
		out, err := isolated(exec.Command("make", tc.args...), tc.env...).CombinedOutput()
		if err == nil || !providersRefused(string(out)) {
			t.Errorf("%q %q: want a refusal, got err=%v\n%s", tc.args, tc.env, err, out)
		}
	}
	if _, err := os.Stat(marker); err == nil {
		t.Error("a provider value was expanded before it was checked")
	}
	// PROVIDER names one provider.
	if out, err := makeDryRun(t, nil, "provider", "KIND_CLUSTER=dev", "PROVIDER=k8s-job agent-sandbox"); err == nil || !strings.Contains(out, "only one of") {
		t.Errorf("two providers in PROVIDER: want a refusal, got err=%v\n%s", err, out)
	}
}

// TestUnrelatedGoalsIgnoreProviderInput: stale exported PROVIDERS or PROVIDER values
// do not break goals that do not consume them.
func TestUnrelatedGoalsIgnoreProviderInput(t *testing.T) {
	needKubectl(t)
	for _, goal := range []string{"help", "test-aks", "check-cluster"} {
		args := []string{"-n", goal, "KIND_CLUSTER=dev"}
		if goal == "help" {
			args = []string{goal, "KIND_CLUSTER=dev"}
		}
		out, err := isolated(exec.Command("make", args...), "PROVIDER=azure", "PROVIDERS=azure,gcp").CombinedOutput()
		if err != nil || strings.Contains(string(out), "may name only") {
			t.Errorf("make %s with stale provider variables: err=%v\n%s", goal, err, out)
		}
	}
}

// TestDeployPassesTheValidatedList: deploy hands its providers sub-make the
// normalized, validated list, never the raw PROVIDERS text.
func TestDeployPassesTheValidatedList(t *testing.T) {
	dir := t.TempDir()
	fakeCluster(t, dir, `{"kind":"List","items":[]}`)
	out, err := isolated(exec.Command("make", "-n", "--no-print-directory", "deploy", "KIND_CLUSTER=dev", "PROVIDERS=k8s-job, agent-substrate"),
		"PATH="+dir+":"+os.Getenv("PATH")).CombinedOutput()
	if err != nil {
		t.Fatalf("make -n deploy: %v\n%s", err, out)
	}
	s := string(out)
	if !strings.Contains(s, `providers PROVIDERS="k8s-job agent-substrate"`) || !strings.Contains(s, "for p in k8s-job agent-substrate; do") {
		t.Errorf("deploy does not pass the validated list to providers:\n%s", s)
	}
}

// TestProviderInputIsNeverExported: a raw PROVIDERS or PROVIDER is never expanded
// by any make: not this one, not a sub-make, not a helper's or upstream's.
//   - From the environment it is never forwarded: unexport keeps it out of every
//     child's environment (recipes, and GNU Make 4.4's parse-time shell calls), and
//     make does not put environment values in MAKEFLAGS. Goals that ignore it run
//     their recipes, including image (controller/'s sub-make runs the build engine)
//     and push (a sub-make of this Makefile, then controller/'s).
//   - From the command line, make forwards it in MAKEFLAGS to every child, so one
//     holding a `$` is refused for every goal (here also agent-substrate-enable,
//     whose helper runs upstream's make), before any recipe or shell call runs.
//
// It runs with make, and also with gmake when that is on PATH, each in its own
// subtest so a failure under one never hides the other.
func TestProviderInputIsNeverExported(t *testing.T) {
	makes := []string{"make"}
	if g, err := exec.LookPath("gmake"); err == nil {
		makes = append(makes, g)
	}
	for _, mk := range makes {
		t.Run(filepath.Base(mk), func(t *testing.T) {
			dir := t.TempDir()
			marker := filepath.Join(dir, "touched")
			// Expanded, this value runs touch and leaves "expanded" behind.
			fn := "$(shell touch " + marker + ")expanded"
			// A kubectl (for the parse-time discovery and any recipe), a kind and a
			// build engine, each recording what it was handed.
			discovery := filepath.Join(dir, "discovery")
			engine := filepath.Join(dir, "engine")
			record := func(log, extra string) string {
				return "#!/bin/sh\nprintf '%s\\n' \"PROVIDERS=${PROVIDERS-unset}\" \"PROVIDER=${PROVIDER-unset}\" >> " + log + "\n" + extra
			}
			for name, content := range map[string]string{
				"kubectl":   record(discovery, "echo kind-dev\n"),
				"kind":      record(discovery, ""),
				"engine.sh": record(engine, ""),
			} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			run := func(args, env []string) ([]byte, error) {
				args = append(args, "KUBECTL_BIN="+filepath.Join(dir, "kubectl"), "KIND="+filepath.Join(dir, "kind"), "ENGINE="+filepath.Join(dir, "engine.sh"))
				return isolated(exec.Command(mk, args...), env...).CombinedOutput()
			}
			// From the environment: the goal runs, and nothing is expanded.
			for _, goal := range [][]string{{"help"}, {"test-aks"}, {"image"}, {"push", "IMG=registry.example/aei-manager:t"}} {
				out, err := run(goal, []string{"PROVIDERS=" + fn, "PROVIDER=" + fn})
				if err != nil {
					t.Errorf("%s %q with raw provider variables in the environment: %v\n%s", mk, goal, err, out)
				}
				if _, err := os.Stat(marker); err == nil {
					t.Fatalf("%s %q: a provider value from the environment was expanded", mk, goal)
				}
			}
			// What a process saw: unset, or the caller's own environment unchanged;
			// a sub-make's recipe may also see the cleared, empty value. Never a value
			// make expanded, which would read "expanded".
			check := func(log string, allowed ...string) {
				got, err := os.ReadFile(log)
				if err != nil {
					t.Fatalf("%s: nothing recorded in %s: %v", mk, filepath.Base(log), err)
				}
				for _, line := range strings.Split(strings.TrimSpace(string(got)), "\n") {
					_, v, _ := strings.Cut(line, "=")
					ok := false
					for _, a := range allowed {
						ok = ok || v == a
					}
					if !ok {
						t.Errorf("%s: %s was handed %q", mk, filepath.Base(log), line)
					}
				}
			}
			check(discovery, "unset", fn)
			check(engine, "unset", fn, "")
			// From the command line: refused before anything runs, for every goal.
			for _, f := range []string{discovery, engine} {
				if err := os.Remove(f); err != nil {
					t.Fatal(err)
				}
			}
			for _, goal := range [][]string{{"help"}, {"test-aks"}, {"image"}, {"push", "IMG=registry.example/aei-manager:t"}, {"agent-substrate-enable", "KIND_CLUSTER=dev"}} {
				for _, v := range []string{"PROVIDERS", "PROVIDER"} {
					out, err := run(append(goal, v+"="+fn), nil)
					if err == nil || !strings.Contains(string(out), v+" given on the command line may not contain '$'") {
						t.Errorf("%s %q %s=<$-value>: want a refusal, got err=%v\n%s", mk, goal, v, err, out)
					}
				}
			}
			if _, err := os.Stat(marker); err == nil {
				t.Errorf("%s: a provider value from the command line was expanded", mk)
			}
			for _, f := range []string{discovery, engine} {
				if got, err := os.ReadFile(f); err == nil {
					t.Errorf("%s: a refused command line still ran %s:\n%s", mk, filepath.Base(f), got)
				}
			}
		})
	}
}
