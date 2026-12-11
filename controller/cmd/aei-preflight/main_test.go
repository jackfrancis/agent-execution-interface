package main

import (
	"bytes"
	"strings"
	"testing"
)

// list wraps items as `kubectl get ... -o json` prints them.
func list(items ...string) string {
	return `{"apiVersion":"v1","kind":"List","items":[` + strings.Join(items, ",") + `]}`
}

const (
	// isolated as an older install left it: a per-app agent-sandbox class with no
	// tenants and no placement.
	isolatedNoTenants = `{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox","parameters":{"namespace":"{app}-runtime"}}}`
	isolatedGofer     = `{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox","parameters":{"namespace":"{app}-runtime"},"tenants":[{"namespace":"gofer","app":"gofer"}]}}`
	goferApp          = `{"kind":"AgentApp","metadata":{"namespace":"gofer","name":"gofer"},"spec":{"providerClassName":"isolated"}}`
	k8sJobClass       = `{"kind":"AgentProviderClass","metadata":{"name":"k8s-job"},"spec":{"provider":"k8s-job","parameters":{"namespace":"aei-jobs"}}}`
)

// prod is how `make preflight KUBECONFIG=...` describes the checked cluster.
var prod = options{managerNS: "aei-system", kubeconfig: "/home/me/.kube/prod"}

func preflightOn(t *testing.T, o options, input string) (string, int) {
	t.Helper()
	var out bytes.Buffer
	code := run(strings.NewReader(input), &out, o)
	return out.String(), code
}

func preflight(t *testing.T, input string) (string, int) {
	t.Helper()
	return preflightOn(t, prod, input)
}

func TestAppWithoutTenantIsBlocked(t *testing.T) {
	out, code := preflight(t, list(isolatedNoTenants, goferApp))
	if code != 1 {
		t.Fatalf("exit = %d, want 1\n%s", code, out)
	}
	for _, want := range []string{
		`BLOCK AgentApp gofer/gofer would be refused by class "isolated"`,
		"If gofer/gofer is meant to use this class: make allow-tenant KUBECONFIG=/home/me/.kube/prod CLASS=isolated TENANT_NS=gofer TENANT_APP=gofer.",
		"If not, correct or remove its providerClassName instead of granting it.",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q:\n%s", want, out)
		}
	}
}

// TestFixesTargetTheCheckedCluster: a fix copied from the output acts on the
// cluster that was checked, never on make's or kubectl's default.
func TestFixesTargetTheCheckedCluster(t *testing.T) {
	sa := `{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox","parameters":{"namespace":"{app}-runtime","serviceAccount":"runner"},"tenants":[{"namespace":"gofer","app":"gofer"}]}}`
	for _, tc := range []struct {
		o          options
		make, kctl string
	}{
		{options{kubeconfig: "/k/prod", context: "admin"},
			"make allow-tenant KUBECONFIG=/k/prod KUBE_CONTEXT=admin CLASS=isolated",
			"kubectl --kubeconfig /k/prod --context admin edit agentproviderclasses.agents.x-k8s.io isolated"},
		{options{kindCluster: "gofer"},
			"make allow-tenant KIND_CLUSTER=gofer CLASS=isolated",
			"kubectl --context kind-gofer edit agentproviderclasses.agents.x-k8s.io isolated"},
		// A context of the default kubeconfig that is not a kind cluster's own.
		{options{context: "staging"},
			"make allow-tenant KUBE_CONTEXT=staging CLASS=isolated",
			"kubectl --context staging edit agentproviderclasses.agents.x-k8s.io isolated"},
		{options{},
			"make allow-tenant KUBECONFIG=<the checked cluster's kubeconfig> CLASS=isolated",
			"kubectl --kubeconfig <the checked cluster's kubeconfig> edit agentproviderclasses.agents.x-k8s.io isolated"},
	} {
		tc.o.managerNS = "aei-system"
		if out, _ := preflightOn(t, tc.o, list(isolatedNoTenants, goferApp)); !strings.Contains(out, tc.make) {
			t.Errorf("%+v: missing %q:\n%s", tc.o, tc.make, out)
		}
		if out, _ := preflightOn(t, tc.o, list(sa, goferApp)); !strings.Contains(out, tc.kctl) {
			t.Errorf("%+v: missing %q:\n%s", tc.o, tc.kctl, out)
		}
	}
}

func TestGrantedAppPasses(t *testing.T) {
	out, code := preflight(t, list(isolatedGofer, goferApp))
	if code != 0 || !strings.Contains(out, "OK") {
		t.Fatalf("exit = %d, want 0 and OK\n%s", code, out)
	}
}

func TestWildcardTenantPasses(t *testing.T) {
	class := `{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox","parameters":{"namespace":"{app}-runtime"},"tenants":[{"namespace":"*","app":"*"}]}}`
	if out, code := preflight(t, list(class, goferApp)); code != 0 {
		t.Fatalf("exit = %d, want 0\n%s", code, out)
	}
}

func TestNamedServiceAccountNeedsOptIn(t *testing.T) {
	class := `{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox","parameters":{"namespace":"{app}-runtime","serviceAccount":"runner"},"tenants":[{"namespace":"gofer","app":"gofer"}]}}`
	out, code := preflight(t, list(class, goferApp))
	if code != 1 || !strings.Contains(out, `ServiceAccount "runner"`) || !strings.Contains(out, "spec.placement") {
		t.Fatalf("exit = %d, want 1 naming the ServiceAccount\n%s", code, out)
	}
	allowed := strings.Replace(class, `"tenants"`, `"placement":{"serviceAccounts":["runner"]},"tenants"`, 1)
	if out, code := preflight(t, list(allowed, goferApp)); code != 0 {
		t.Fatalf("with the opt-in: exit = %d, want 0\n%s", code, out)
	}
}

func TestProtectedNamespaceIsBlocked(t *testing.T) {
	for _, ns := range []string{"aei-system", "kube-system"} {
		class := `{"kind":"AgentProviderClass","metadata":{"name":"k8s-job"},"spec":{"provider":"k8s-job","parameters":{"namespace":"` + ns + `"},"tenants":[{"namespace":"default"}]}}`
		run := `{"kind":"AgentRun","metadata":{"namespace":"default","name":"hello"},"spec":{"providerClassName":"k8s-job"}}`
		out, code := preflight(t, list(class, run))
		if code != 1 || !strings.Contains(out, "protected namespace \""+ns+"\"") {
			t.Fatalf("%s: exit = %d, want 1 naming the namespace\n%s", ns, code, out)
		}
	}
}

func TestSubstrateNeedsAllowUnverified(t *testing.T) {
	durable := `{"kind":"AgentProviderClass","metadata":{"name":"durable"},"spec":{"provider":"agent-substrate","tenants":[{"namespace":"gofer","app":"gofer"}]}}`
	app := `{"kind":"AgentApp","metadata":{"namespace":"gofer","name":"gofer"},"spec":{"providerClassName":"durable"}}`
	out, code := preflight(t, list(durable, app))
	if code != 1 || !strings.Contains(out, "allowUnverified") {
		t.Fatalf("exit = %d, want 1 naming allowUnverified\n%s", code, out)
	}
	opted := strings.Replace(durable, `"tenants"`, `"placement":{"allowUnverified":true},"tenants"`, 1)
	if out, code := preflight(t, list(opted, app)); code != 0 {
		t.Fatalf("with the opt-in: exit = %d, want 0\n%s", code, out)
	}
}

// TestUnfinishedRunsAreChecked: a replacement controller admits every run that is
// not Succeeded or Failed again, Running ones included.
func TestUnfinishedRunsAreChecked(t *testing.T) {
	for _, phase := range []string{"Succeeded", "Failed"} {
		done := `{"kind":"AgentRun","metadata":{"namespace":"default","name":"old"},"spec":{"providerClassName":"k8s-job"},"status":{"phase":"` + phase + `"}}`
		if out, code := preflight(t, list(k8sJobClass, done)); code != 0 {
			t.Fatalf("%s run: exit = %d, want 0\n%s", phase, code, out)
		}
	}
	for _, status := range []string{``, `,"status":{"phase":"Pending"}`, `,"status":{"phase":"Running"}`} {
		r := `{"kind":"AgentRun","metadata":{"namespace":"default","name":"next"},"spec":{"providerClassName":"k8s-job"}` + status + `}`
		out, code := preflight(t, list(k8sJobClass, r))
		if code != 1 || !strings.Contains(out, "If namespace default's AgentRuns are meant to use this class: make allow-tenant KUBECONFIG=/home/me/.kube/prod CLASS=k8s-job TENANT_NS=default.") {
			t.Fatalf("status %q: exit = %d, want 1 with a namespace-only grant\n%s", status, code, out)
		}
	}
}

func TestDefaultClassResolvesForEmptyName(t *testing.T) {
	class := `{"kind":"AgentProviderClass","metadata":{"name":"k8s-job","annotations":{"agents.x-k8s.io/is-default-class":"true"}},"spec":{"provider":"k8s-job","parameters":{"namespace":"aei-jobs"}}}`
	pending := `{"kind":"AgentRun","metadata":{"namespace":"default","name":"next"},"spec":{}}`
	if out, code := preflight(t, list(class, pending)); code != 1 || !strings.Contains(out, `class "k8s-job"`) {
		t.Fatalf("exit = %d, want 1 against the default class\n%s", code, out)
	}
}

func TestLegacyRuntimeNamespaceWarns(t *testing.T) {
	old := `{"kind":"Namespace","metadata":{"name":"gofer-runtime","labels":{"agents.x-k8s.io/runtime-egress":"aei"}}}`
	out, code := preflight(t, list(isolatedGofer, goferApp, old))
	if code != 0 {
		t.Fatalf("exit = %d, want 0 (a warning only)\n%s", code, out)
	}
	if !strings.Contains(out, `WARN  AgentApp gofer/gofer will run in namespace "gofer-gofer-runtime-`) || !strings.Contains(out, `not the old "gofer-runtime"`) {
		t.Errorf("missing the legacy namespace warning:\n%s", out)
	}
	// A namespace the new AEI owns is not legacy.
	owned := `{"kind":"Namespace","metadata":{"name":"gofer-runtime","labels":{"agents.x-k8s.io/runtime-owner":"app"}}}`
	if out, _ := preflight(t, list(isolatedGofer, goferApp, owned)); strings.Contains(out, "WARN") {
		t.Errorf("owned namespace flagged:\n%s", out)
	}
}

// TestLegacyPoolWarnsWhenDrained: the old shared pool is reported even when no
// run is waiting, since the next declarative run lands in the new pool.
func TestLegacyPoolWarnsWhenDrained(t *testing.T) {
	pool := `{"kind":"Namespace","metadata":{"name":"aei-runtime"}}`
	done := `{"kind":"AgentRun","metadata":{"namespace":"default","name":"old"},"spec":{"providerClassName":"isolated"},"status":{"phase":"Succeeded"}}`
	out, code := preflight(t, list(isolatedGofer, pool, done))
	if code != 0 || !strings.Contains(out, `WARN  app-less AgentRuns on class "isolated" will run in namespace "aei-runtime-pool", not the old "aei-runtime"`) {
		t.Fatalf("exit = %d, want 0 with the pool warning\n%s", code, out)
	}
	// Not for a class without per-app placement, nor for a pool the new AEI owns.
	if out, _ := preflight(t, list(k8sJobClass, pool)); strings.Contains(out, "WARN") {
		t.Errorf("literal-namespace class flagged:\n%s", out)
	}
	owned := `{"kind":"Namespace","metadata":{"name":"aei-runtime","labels":{"agents.x-k8s.io/runtime-owner":"pool"}}}`
	if out, _ := preflight(t, list(isolatedGofer, owned)); strings.Contains(out, "WARN") {
		t.Errorf("owned pool flagged:\n%s", out)
	}
}

func TestMissingClassWarns(t *testing.T) {
	out, code := preflight(t, list(goferApp))
	if code != 0 || !strings.Contains(out, `uses class "isolated", which does not exist`) {
		t.Fatalf("exit = %d, want 0 with a warning\n%s", code, out)
	}
}

func TestUnusedClassWithoutTenantsIsNoted(t *testing.T) {
	out, code := preflight(t, list(isolatedNoTenants))
	if code != 0 || !strings.Contains(out, `NOTE  class "isolated" lists no tenants`) {
		t.Fatalf("exit = %d, want 0 with a note\n%s", code, out)
	}
}

func TestBadInputFails(t *testing.T) {
	if _, code := preflight(t, "not json"); code != 2 {
		t.Fatalf("exit = %d, want 2", code)
	}
}

// TestForeignGroupIsRejected: an AgentApp from another API group is not AEI's,
// and judging it would hide that AEI's own were never read.
func TestForeignGroupIsRejected(t *testing.T) {
	foreign := `{"apiVersion":"example.com/v1","kind":"AgentApp","metadata":{"namespace":"gofer","name":"gofer"},"spec":{}}`
	if out, code := preflight(t, list(isolatedGofer, foreign)); code != 2 || !strings.Contains(out, `API group "example.com/v1"`) {
		t.Fatalf("exit = %d, want 2 naming the group\n%s", code, out)
	}
	ours := `{"apiVersion":"agents.x-k8s.io/v1alpha1","kind":"AgentApp","metadata":{"namespace":"gofer","name":"gofer"},"spec":{"providerClassName":"isolated"}}`
	if out, code := preflight(t, list(isolatedGofer, ours)); code != 0 {
		t.Fatalf("AEI's own group: exit = %d, want 0\n%s", code, out)
	}
}

// TestUnsafeSelectorPrintsNoMakeCommand: make targets refuse a kubeconfig path or
// context with whitespace or quotes (split, it would select something else), so
// the grant fix says to rename it rather than print a make command that cannot run.
// The direct kubectl edit, shell-quoted, still works and is printed.
func TestUnsafeSelectorPrintsNoMakeCommand(t *testing.T) {
	sa := `{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox","parameters":{"namespace":"{app}-runtime","serviceAccount":"runner"},"tenants":[{"namespace":"gofer","app":"gofer"}]}}`
	for _, tc := range []struct {
		o    options
		hint string
	}{
		{options{managerNS: "aei-system", kubeconfig: "/k/prod", context: "prod admin"}, "kubectl --kubeconfig /k/prod config rename-context 'prod admin' <plain-name>"},
		{options{managerNS: "aei-system", kubeconfig: "/k/prod", context: "a;id"}, "config rename-context 'a;id' <plain-name>"},
		{options{managerNS: "aei-system", kubeconfig: "/k/prod config", context: "admin"}, "move the kubeconfig file to a plain path"},
		{options{managerNS: "aei-system", context: "$(id)"}, "kubectl config rename-context '$(id)' <plain-name>"},
	} {
		o := tc.o
		out, _ := preflightOn(t, o, list(isolatedNoTenants, goferApp))
		// No make command at all: one without the selection would act on make's
		// default cluster.
		if strings.Contains(out, "make allow-tenant") || !strings.Contains(out, tc.hint) || !strings.Contains(out, "re-run make preflight") {
			t.Errorf("%+v: want %q, a re-run, and no make command:\n%s", o, tc.hint, out)
		}
		out, _ = preflightOn(t, o, list(sa, goferApp))
		if want := o.kubectl() + " edit agentproviderclasses.agents.x-k8s.io isolated"; !strings.Contains(out, want) {
			t.Errorf("%+v: missing %q:\n%s", o, want, out)
		}
	}
}

// TestFixesRunTheSelectedKubectl: a check read with a non-default kubectl prints
// fixes that run it too (the grant through make's KUBECTL_BIN, the edit directly),
// so both work as printed where no kubectl is on PATH.
func TestFixesRunTheSelectedKubectl(t *testing.T) {
	sa := `{"kind":"AgentProviderClass","metadata":{"name":"isolated"},"spec":{"provider":"agent-sandbox","parameters":{"namespace":"{app}-runtime","serviceAccount":"runner"},"tenants":[{"namespace":"gofer","app":"gofer"}]}}`
	o := options{managerNS: "aei-system", kubeconfig: "/k/prod", context: "admin", kubectlBin: "/opt/k8s/kubectl"}
	out, _ := preflightOn(t, o, list(isolatedNoTenants, goferApp))
	if want := "make allow-tenant KUBECONFIG=/k/prod KUBE_CONTEXT=admin KUBECTL_BIN=/opt/k8s/kubectl CLASS=isolated"; !strings.Contains(out, want) {
		t.Errorf("missing %q:\n%s", want, out)
	}
	out, _ = preflightOn(t, o, list(sa, goferApp))
	if want := "/opt/k8s/kubectl --kubeconfig /k/prod --context admin edit agentproviderclasses.agents.x-k8s.io isolated"; !strings.Contains(out, want) {
		t.Errorf("missing %q:\n%s", want, out)
	}
	// The default kubectl adds nothing.
	o.kubectlBin = "kubectl"
	if out, _ := preflightOn(t, o, list(isolatedNoTenants, goferApp)); strings.Contains(out, "KUBECTL_BIN") {
		t.Errorf("default kubectl named in the fix:\n%s", out)
	}
	// One make refuses gets no make command.
	o.kubectlBin = "/opt/my tools/kubectl"
	if out, _ := preflightOn(t, o, list(isolatedNoTenants, goferApp)); strings.Contains(out, "make allow-tenant") || !strings.Contains(out, "move the kubectl executable to a plain path") {
		t.Errorf("unsafe kubectl path:\n%s", out)
	}
}
