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
)

func preflight(t *testing.T, input string) (string, int) {
	t.Helper()
	var out bytes.Buffer
	code := run(strings.NewReader(input), &out, "aei-system")
	return out.String(), code
}

func TestAppWithoutTenantIsBlocked(t *testing.T) {
	out, code := preflight(t, list(isolatedNoTenants, goferApp))
	if code != 1 {
		t.Fatalf("exit = %d, want 1\n%s", code, out)
	}
	if !strings.Contains(out, "BLOCK AgentApp gofer/gofer would be refused by class \"isolated\"") ||
		!strings.Contains(out, "make allow-tenant CLASS=isolated TENANT_NS=gofer TENANT_APP=gofer") {
		t.Errorf("missing the refusal or its fix:\n%s", out)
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

func TestOnlyPendingRunsAreChecked(t *testing.T) {
	class := `{"kind":"AgentProviderClass","metadata":{"name":"k8s-job"},"spec":{"provider":"k8s-job","parameters":{"namespace":"aei-jobs"}}}`
	done := `{"kind":"AgentRun","metadata":{"namespace":"default","name":"old"},"spec":{"providerClassName":"k8s-job"},"status":{"phase":"Succeeded"}}`
	running := `{"kind":"AgentRun","metadata":{"namespace":"default","name":"busy"},"spec":{"providerClassName":"k8s-job"},"status":{"phase":"Running"}}`
	if out, code := preflight(t, list(class, done, running)); code != 0 {
		t.Fatalf("finished and running runs: exit = %d, want 0\n%s", code, out)
	}
	pending := `{"kind":"AgentRun","metadata":{"namespace":"default","name":"next"},"spec":{"providerClassName":"k8s-job"}}`
	out, code := preflight(t, list(class, pending))
	if code != 1 || !strings.Contains(out, "make allow-tenant CLASS=k8s-job TENANT_NS=default\n") {
		t.Fatalf("pending run: exit = %d, want 1 with a namespace-only grant\n%s", code, out)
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
