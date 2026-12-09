package dispatch

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/control"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/classpolicy"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/launchercache"
)

// placingLauncher counts launches and reports the placement place gives for a run,
// standing in for a provider that expands an "{app}" namespace template.
type placingLauncher struct {
	launched atomic.Int32
	place    func(aei.RunSpec) aei.Placement
}

func (l *placingLauncher) Launch(context.Context, aei.RunSpec, aei.Credential) (aei.Handle, error) {
	l.launched.Add(1)
	return aei.Handle{Provider: "test-dispatch"}, nil
}

func (l *placingLauncher) Placement(spec aei.RunSpec) aei.Placement {
	if l.place == nil {
		return aei.Placement{Namespace: "aei-jobs", Known: true}
	}
	return l.place(spec)
}

// lifecycleServer serves dispatch for AgentApp team/<app>, which requests no
// identity at all (no audience, scopes or subject), on class.
func lifecycleServer(t *testing.T, app string, class *aeiv1.AgentProviderClass, l *placingLauncher) *httptest.Server {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	class.Name = "internal-class"
	class.Spec.Provider = "test-dispatch"
	a := &aeiv1.AgentApp{
		ObjectMeta: metav1.ObjectMeta{Name: app, Namespace: "team"},
		Spec:       aeiv1.AgentAppSpec{ProviderClassName: class.Name, Image: "tenant/image:1", Dispatchers: []string{"pyfer"}},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(a, class).Build()
	plane := control.New(control.Config{Secret: []byte("k")})
	h := NewHandler(plane, echoAuth{namespace: "team"}, c)
	h.launchers = launchercache.New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return l, nil })
	mux := http.NewServeMux()
	plane.RegisterRoutes(mux)
	h.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func dispatchAs(t *testing.T, srv *httptest.Server, app string) (int, string) {
	t.Helper()
	resp := do(t, http.MethodPost, srv.URL+"/aei/v1alpha1/dispatch", "pyfer", map[string]any{"app": app, "taskRef": "t://1"})
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// TestLifecycleOnlyDispatchNeedsClassTenant: a run that requests no identity (so no
// identity grant applies) still cannot use a class whose tenants omit its app.
func TestLifecycleOnlyDispatchNeedsClassTenant(t *testing.T) {
	for name, tenants := range map[string][]aeiv1.ClassTenant{
		"no tenants":          nil,
		"another app":         {{Namespace: "team", App: "other"}},
		"declarative only":    {{Namespace: "team"}},
		"another namespace":   {{Namespace: "elsewhere", App: "pyfer"}},
		"another ns wildcard": {{Namespace: "elsewhere", App: "*"}},
	} {
		t.Run(name, func(t *testing.T) {
			l := &placingLauncher{}
			srv := lifecycleServer(t, "pyfer", &aeiv1.AgentProviderClass{Spec: aeiv1.AgentProviderClassSpec{Tenants: tenants}}, l)
			code, body := dispatchAs(t, srv, "pyfer")
			if code != http.StatusForbidden {
				t.Fatalf("status = %d %q, want 403", code, body)
			}
			if !strings.Contains(body, classpolicy.ErrClassNotPermitted.Error()) || strings.Contains(body, "internal-class") {
				t.Fatalf("body = %q: want the generic refusal, without the class name", body)
			}
			assertNotLaunched(t, l)
		})
	}
}

// TestLifecycleOnlyDispatchRefusesProtectedPlacement: a class a tenant may use still
// cannot put the tenant's image in a protected namespace, or under a named
// ServiceAccount, without the class opting in by name.
func TestLifecycleOnlyDispatchRefusesProtectedPlacement(t *testing.T) {
	granted := []aeiv1.ClassTenant{{Namespace: "team", App: "pyfer"}}
	for name, params := range map[string]map[string]string{
		"aei-system":      {"namespace": "aei-system"},
		"kube-system":     {"namespace": "kube-system"},
		"template ns":     {"templateNamespace": "kube-public"},
		"controller SA":   {"namespace": "aei-jobs", "serviceAccount": "aei-controller"},
		"named SA":        {"namespace": "aei-jobs", "serviceAccount": "cluster-admin-sa"},
		"kube-node-lease": {"namespace": "kube-node-lease"},
	} {
		t.Run(name, func(t *testing.T) {
			l := &placingLauncher{}
			class := &aeiv1.AgentProviderClass{Spec: aeiv1.AgentProviderClassSpec{Tenants: granted, Parameters: params}}
			srv := lifecycleServer(t, "pyfer", class, l)
			code, body := dispatchAs(t, srv, "pyfer")
			if code != http.StatusForbidden || !strings.Contains(body, classpolicy.ErrPlacementNotPermitted.Error()) {
				t.Fatalf("status = %d %q, want 403 placement refusal", code, body)
			}
			for _, leak := range []string{"internal-class", params["namespace"], params["serviceAccount"]} {
				if leak != "" && leak != "aei-jobs" && strings.Contains(body, leak) {
					t.Fatalf("body %q reveals %q", body, leak)
				}
			}
			assertNotLaunched(t, l)
		})
	}
}

// TestTenantAppNameCannotPickProtectedNamespace: with an "{app}" namespace template,
// the tenant names the app, so a provider resolving it to kube-system is refused.
func TestTenantAppNameCannotPickProtectedNamespace(t *testing.T) {
	l := &placingLauncher{place: func(s aei.RunSpec) aei.Placement { return aei.Placement{Namespace: s.App, Known: true} }}
	class := &aeiv1.AgentProviderClass{Spec: aeiv1.AgentProviderClassSpec{
		Tenants:    []aeiv1.ClassTenant{{Namespace: "team", App: "*"}},
		Parameters: map[string]string{"namespace": "{app}"},
	}}
	srv := lifecycleServer(t, "kube-system", class, l)
	if code, body := dispatchAs(t, srv, "kube-system"); code != http.StatusForbidden {
		t.Fatalf("status = %d %q, want 403", code, body)
	}
	assertNotLaunched(t, l)
}

// TestGrantedLifecycleOnlyDispatchRuns: the legitimate path still works, for an
// exact tenant, a namespace-wide one, and an explicit protected-namespace opt-in.
func TestGrantedLifecycleOnlyDispatchRuns(t *testing.T) {
	for name, spec := range map[string]aeiv1.AgentProviderClassSpec{
		"exact": {
			Tenants:    []aeiv1.ClassTenant{{Namespace: "team", App: "pyfer"}},
			Parameters: map[string]string{"namespace": "aei-jobs"},
		},
		"wildcard app": {Tenants: []aeiv1.ClassTenant{{Namespace: "team", App: "*"}}},
		"wildcard all": {Tenants: []aeiv1.ClassTenant{{Namespace: "*", App: "*"}}},
		"explicit opt-in": {
			Tenants:    []aeiv1.ClassTenant{{Namespace: "team", App: "pyfer"}},
			Parameters: map[string]string{"namespace": "aei-system", "serviceAccount": "runner"},
			Placement:  aeiv1.ClassPlacement{ProtectedNamespaces: []string{"aei-system"}, ServiceAccounts: []string{"runner"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			l := &placingLauncher{}
			srv := lifecycleServer(t, "pyfer", &aeiv1.AgentProviderClass{Spec: spec}, l)
			if code, body := dispatchAs(t, srv, "pyfer"); code != http.StatusAccepted {
				t.Fatalf("status = %d %q, want 202", code, body)
			}
			deadline := time.Now().Add(5 * time.Second)
			for l.launched.Load() == 0 && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if l.launched.Load() != 1 {
				t.Fatalf("launched %d runs, want 1", l.launched.Load())
			}
		})
	}
}

// TestDispatchUnverifiedPlacementNeedsOptIn: a provider that cannot say where it
// runs the app (a standing actor) is refused unless the class explicitly accepts
// that, and then dispatches.
func TestDispatchUnverifiedPlacementNeedsOptIn(t *testing.T) {
	for _, allow := range []bool{false, true} {
		l := &placingLauncher{place: func(aei.RunSpec) aei.Placement { return aei.Placement{} }}
		class := &aeiv1.AgentProviderClass{Spec: aeiv1.AgentProviderClassSpec{
			Tenants:   []aeiv1.ClassTenant{{Namespace: "team", App: "pyfer"}},
			Placement: aeiv1.ClassPlacement{AllowUnverified: allow},
		}}
		srv := lifecycleServer(t, "pyfer", class, l)
		code, body := dispatchAs(t, srv, "pyfer")
		if allow && code != http.StatusAccepted || !allow && code != http.StatusForbidden {
			t.Fatalf("allowUnverified=%v: status = %d %q", allow, code, body)
		}
		if !allow {
			assertNotLaunched(t, l)
		}
	}
}

func assertNotLaunched(t *testing.T, l *placingLauncher) {
	t.Helper()
	time.Sleep(50 * time.Millisecond) // a submitted run would launch on its own goroutine
	if n := l.launched.Load(); n != 0 {
		t.Fatalf("refused dispatch launched %d runs", n)
	}
}
