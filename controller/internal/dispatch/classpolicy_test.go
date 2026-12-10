package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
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

// closingPlacer is a placer that retires its own launcher from cache while it
// reports a placement, and records whether it was closed under that call.
type closingPlacer struct {
	cache                      *launchercache.Cache
	uid                        string
	closed, closedWhilePlacing atomic.Bool
}

func (*closingPlacer) Launch(_ context.Context, s aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	return aei.Handle{Provider: "closing", Ref: s.ID}, nil
}
func (l *closingPlacer) Close() error { l.closed.Store(true); return nil }
func (l *closingPlacer) Placement(aei.RunSpec) aei.Placement {
	l.cache.Evict(types.UID(l.uid))   // the class is deleted mid-check
	time.Sleep(50 * time.Millisecond) // give an eager Close the chance to run
	l.closedWhilePlacing.Store(l.closed.Load())
	return aei.Placement{Namespace: "agents", ServiceAccount: "agent-runner", Known: true}
}

// The provider reports a run's placement under a lease: a launcher retired while
// it does (its class deleted or edited meanwhile) is not closed under that call,
// and is closed once the check lets go of it.
func TestDispatchHoldsLauncherThroughPlacement(t *testing.T) {
	app := &aeiv1.AgentApp{
		ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team"},
		Spec: aeiv1.AgentAppSpec{
			ProviderClassName: "standard", Dispatchers: []string{"pyfer"},
			Identity: aeiv1.AgentAppIdentity{Audience: "pyfer-agent"},
		},
	}
	c := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(app, recordClass("uid-1")).Build()
	l := &closingPlacer{uid: "uid-1"}
	l.cache = launchercache.New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return l, nil })
	plane := control.New(control.Config{Secret: []byte("k")})
	h := NewHandler(plane, echoAuth{namespace: "team"}, c, WithLauncherCache(l.cache))
	mux := http.NewServeMux()
	plane.RegisterRoutes(mux)
	h.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	dispatchOnce(t, srv)
	if l.closedWhilePlacing.Load() {
		t.Fatal("the launcher was closed while the provider reported its placement")
	}
	deadline := time.Now().Add(5 * time.Second)
	for !l.closed.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the retired launcher was never closed")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// hookPlacer runs hook while it reports placement, and records Close.
type hookPlacer struct {
	hook   func()
	place  aei.Placement
	closed atomic.Bool
}

func (*hookPlacer) Launch(_ context.Context, s aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	return aei.Handle{Provider: "hook", Ref: s.ID}, nil
}
func (l *hookPlacer) Close() error { l.closed.Store(true); return nil }
func (l *hookPlacer) Placement(aei.RunSpec) aei.Placement {
	if l.hook != nil {
		l.hook()
	}
	return l.place
}

// hookServer serves dispatch for app "pyfer" on class, built as l.
func hookServer(t *testing.T, class *aeiv1.AgentProviderClass, l *hookPlacer) (http.Handler, client.Client, *launchercache.Cache) {
	t.Helper()
	app := &aeiv1.AgentApp{
		ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team"},
		Spec: aeiv1.AgentAppSpec{
			ProviderClassName: class.Name, Dispatchers: []string{"pyfer"},
			Identity: aeiv1.AgentAppIdentity{Audience: "pyfer-agent"},
		},
	}
	c := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(app, class).Build()
	cache := launchercache.New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return l, nil })
	plane := control.New(control.Config{Secret: []byte("k")})
	h := NewHandler(plane, echoAuth{namespace: "team"}, c, WithLauncherCache(cache))
	mux := http.NewServeMux()
	plane.RegisterRoutes(mux)
	h.RegisterRoutes(mux)
	return mux, c, cache
}

func dispatchRecorded(h http.Handler) int {
	body, _ := json.Marshal(dispatchRequest{App: "pyfer", TaskRef: "item://1", TimeoutSeconds: 30})
	req := httptest.NewRequest(http.MethodPost, "/aei/v1alpha1/dispatch", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer pyfer")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

// A provider whose Placement panics does not keep the launcher leased: once the
// launcher is retired, it is closed.
func TestDispatchReleasesPlacementLeaseOnPanic(t *testing.T) {
	l := &hookPlacer{hook: func() { panic("provider bug") }}
	h, _, cache := hookServer(t, recordClass("uid-1"), l)
	func() {
		defer func() { _ = recover() }()
		dispatchRecorded(h)
	}()
	cache.Evict("uid-1")
	deadline := time.Now().Add(5 * time.Second)
	for !l.closed.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the launcher stayed leased after its Placement panicked")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A placement refusal is confirmed against the API server after the provider
// answers: a class corrected while it did gets the retryable 503, not 403.
func TestDispatchRechecksClassAfterPlacement(t *testing.T) {
	for _, corrected := range []bool{false, true} {
		class := recordClass("uid-1")
		class.Spec.Parameters["namespace"] = "kube-system"
		l := &hookPlacer{place: aei.Placement{Namespace: "kube-system", Known: true}}
		h, c, _ := hookServer(t, class, l)
		if corrected {
			l.hook = func() {
				editClass(t, c, func(cl *aeiv1.AgentProviderClass) { cl.Spec.Parameters["namespace"] = "agents" })
			}
		}
		want := http.StatusForbidden
		if corrected {
			want = http.StatusServiceUnavailable
		}
		if code := dispatchRecorded(h); code != want {
			t.Fatalf("corrected=%v: dispatch = %d, want %d", corrected, code, want)
		}
	}
}

// A class edited while the provider reports an acceptable placement is checked
// again before the run is accepted: the caller gets the retryable 503, not a 202
// for a run that would then fail its start check.
func TestDispatchRechecksClassAfterPassingPlacement(t *testing.T) {
	l := &hookPlacer{place: aei.Placement{Namespace: "agents", ServiceAccount: "agent-runner", Known: true}}
	h, c, _ := hookServer(t, recordClass("uid-1"), l)
	l.hook = func() {
		editClass(t, c, func(cl *aeiv1.AgentProviderClass) { cl.Spec.Parameters["endpoint"] = "https://elsewhere.svc" })
	}
	if code := dispatchRecorded(h); code != http.StatusServiceUnavailable {
		t.Fatalf("dispatch = %d, want 503", code)
	}
	l.hook = nil
	if code := dispatchRecorded(h); code != http.StatusAccepted {
		t.Fatalf("dispatch against the edited class = %d, want 202", code)
	}
}

// A placement refusal from a launcher retired while it answered (its class
// edited and rolled back meanwhile, so the class reads the same) is not acted on:
// the caller gets the retryable 503, and the next request asks a current one.
func TestDispatchIgnoresRefusalFromRetiredLauncher(t *testing.T) {
	class := recordClass("uid-1")
	class.Spec.Parameters["namespace"] = "kube-system"
	l := &hookPlacer{place: aei.Placement{Namespace: "kube-system", Known: true}}
	h, _, cache := hookServer(t, class, l)
	l.hook = func() { cache.Evict("uid-1") }
	if code := dispatchRecorded(h); code != http.StatusServiceUnavailable {
		t.Fatalf("refusal from a retired launcher: dispatch = %d, want 503", code)
	}
	l.hook = nil
	if code := dispatchRecorded(h); code != http.StatusForbidden {
		t.Fatalf("refusal from a current launcher: dispatch = %d, want 403", code)
	}
}
