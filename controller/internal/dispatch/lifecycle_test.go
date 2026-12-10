package dispatch

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/control"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/admission"
)

// lifecycleLauncher is a capturing provider that declares a lifecycle.
type lifecycleLauncher struct {
	*specCapture
	lc aei.Lifecycle
}

func (l lifecycleLauncher) Lifecycle() aei.Lifecycle { return l.lc }

var (
	durableLauncher = lifecycleLauncher{&specCapture{specs: make(chan aei.RunSpec, 8)},
		aei.Lifecycle{Durable: true, Multiplexed: true, PersistsState: true}}
	perRunLauncher = lifecycleLauncher{&specCapture{specs: make(chan aei.RunSpec, 8)}, aei.Lifecycle{}}
	// undeclaredLauncher makes no lifecycle claim.
	undeclaredLauncher = &specCapture{specs: make(chan aei.RunSpec, 8)}
)

// gatedLifecycle is a provider whose Lifecycle waits for gate before declaring a
// per-run runtime: slow while the gate is shut, stuck if it never opens.
type gatedLifecycle struct {
	*specCapture
	gate chan struct{}
}

func (g gatedLifecycle) Lifecycle() aei.Lifecycle { <-g.gate; return aei.Lifecycle{} }

var (
	slowLauncher  = gatedLifecycle{&specCapture{specs: make(chan aei.RunSpec, 8)}, make(chan struct{})}
	stuckLauncher = gatedLifecycle{&specCapture{specs: make(chan aei.RunSpec, 8)}, make(chan struct{})}
)

func init() {
	aei.Register("test-slow", func(aei.Config) (aei.Launcher, error) { return slowLauncher, nil })
	aei.Register("test-stuck", func(aei.Config) (aei.Launcher, error) { return stuckLauncher, nil })
	aei.Register("test-durable", func(aei.Config) (aei.Launcher, error) { return durableLauncher, nil })
	aei.Register("test-perrun", func(aei.Config) (aei.Launcher, error) { return perRunLauncher, nil })
	aei.Register("test-undeclared", func(aei.Config) (aei.Launcher, error) { return undeclaredLauncher, nil })
}

// newLifecycleServer builds a data-plane server whose app is bound to a class on
// the named provider.
func newLifecycleServer(t *testing.T, provider string, caps ...string) *httptest.Server {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	app := &aeiv1.AgentApp{
		ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team"},
		Spec: aeiv1.AgentAppSpec{
			ProviderClassName: "lifecycle-" + provider,
			Dispatchers:       []string{"pyfer"},
			Identity:          aeiv1.AgentAppIdentity{Audience: "pyfer-agent"},
		},
	}
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "lifecycle-" + provider}, // per provider: lookup state is per class
		Spec: aeiv1.AgentProviderClassSpec{
			Provider:       provider,
			Capabilities:   caps,
			Tenants:        []aeiv1.ClassTenant{{Namespace: "team", App: "pyfer"}},
			IdentityGrants: []aeiv1.IdentityGrant{{Namespace: "team", App: "pyfer", Audiences: []string{"pyfer-agent"}, Subjects: []string{""}}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(app, class).Build()
	plane := control.New(control.Config{Secret: []byte("k")})
	h := NewHandler(plane, echoAuth{namespace: "team"}, c)
	mux := http.NewServeMux()
	plane.RegisterRoutes(mux)
	h.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func dispatchWith(t *testing.T, srv *httptest.Server, req aeiv1.Requirements) int {
	t.Helper()
	// An empty field is left out, as an SDK that omits empty values sends it.
	var wire dispatchRequirements
	if req.RuntimeLifecycle != "" {
		wire.RuntimeLifecycle = &req.RuntimeLifecycle
	}
	if req.StatePersistence != "" {
		wire.StatePersistence = &req.StatePersistence
	}
	resp := do(t, http.MethodPost, srv.URL+"/aei/v1alpha1/dispatch", "pyfer", dispatchRequest{
		App: "pyfer", TaskRef: "item://1", TimeoutSeconds: 30, Requirements: wire,
	})
	defer resp.Body.Close()
	return resp.StatusCode
}

// dispatchRaw posts body as the dispatch request verbatim.
func dispatchRaw(t *testing.T, srv *httptest.Server, body string) int {
	t.Helper()
	resp := do(t, http.MethodPost, srv.URL+"/aei/v1alpha1/dispatch", "pyfer", json.RawMessage(body))
	defer resp.Body.Close()
	return resp.StatusCode
}

// TestDispatchRejectsExplicitlyEmptyRequirement: a requirement sent as "" is a bad
// request, as the AgentRun schema treats it, not an omitted field that states no
// requirement — on a durable class that would admit a run the CRD refuses.
func TestDispatchRejectsExplicitlyEmptyRequirement(t *testing.T) {
	srv := newLifecycleServer(t, "test-durable")
	for _, req := range []string{
		`{"runtimeLifecycle": ""}`,
		`{"statePersistence": ""}`,
		`{"runtimeLifecycle": "", "statePersistence": ""}`,
	} {
		body := `{"app": "pyfer", "taskRef": "item://1", "timeoutSeconds": 30, "requirements": ` + req + `}`
		if code := dispatchRaw(t, srv, body); code != http.StatusBadRequest {
			t.Fatalf("requirements %s: status = %d, want 400", req, code)
		}
	}
	drained(t, durableLauncher.specCapture)

	// Omitted fields, an empty object and null still state no requirement.
	for _, req := range []string{`{}`, `null`, `{"runtimeLifecycle": null}`} {
		body := `{"app": "pyfer", "taskRef": "item://1", "timeoutSeconds": 30, "requirements": ` + req + `}`
		if code := dispatchRaw(t, srv, body); code != http.StatusAccepted {
			t.Fatalf("requirements %s: status = %d, want 202", req, code)
		}
		<-durableLauncher.specs
	}
}

func drained(t *testing.T, s *specCapture) {
	t.Helper()
	select {
	case spec := <-s.specs:
		t.Fatalf("dispatched run %q despite an unsatisfiable requirement", spec.ID)
	default:
	}
}

// TestDispatchRejectsPerRunOnDurableProvider: a caller that requires a runtime of
// its own is refused, not dispatched to a standing, shared actor.
func TestDispatchRejectsPerRunOnDurableProvider(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  aeiv1.Requirements
	}{
		{"perRun", aeiv1.Requirements{RuntimeLifecycle: "perRun"}},
		{"no persistence", aeiv1.Requirements{StatePersistence: "none"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newLifecycleServer(t, "test-durable")
			if code := dispatchWith(t, srv, tc.req); code != http.StatusUnprocessableEntity {
				t.Fatalf("status = %d, want 422", code)
			}
			drained(t, durableLauncher.specCapture)
		})
	}
}

// TestDispatchRejectsPerRunOnUndeclaredProvider: a provider that does not declare
// its lifecycle cannot satisfy a per-run requirement.
func TestDispatchRejectsPerRunOnUndeclaredProvider(t *testing.T) {
	srv := newLifecycleServer(t, "test-undeclared")
	if code := dispatchWith(t, srv, aeiv1.Requirements{RuntimeLifecycle: "perRun"}); code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", code)
	}
	drained(t, undeclaredLauncher)
}

// TestDispatchRejectsDurableLabelOnPerRunProvider: a class that advertises
// DURABLE is treated as durable even when its provider is per-run.
func TestDispatchRejectsDurableLabelOnPerRunProvider(t *testing.T) {
	srv := newLifecycleServer(t, "test-perrun", "DURABLE")
	if code := dispatchWith(t, srv, aeiv1.Requirements{RuntimeLifecycle: "perRun"}); code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", code)
	}
	drained(t, perRunLauncher.specCapture)
}

// TestDispatchRejectsUnknownRequirement: a value the API does not define is a bad
// request, never silently ignored.
func TestDispatchRejectsUnknownRequirement(t *testing.T) {
	srv := newLifecycleServer(t, "test-perrun")
	for _, req := range []aeiv1.Requirements{{RuntimeLifecycle: "durable"}, {StatePersistence: "snapshot"}} {
		if code := dispatchWith(t, srv, req); code != http.StatusBadRequest {
			t.Fatalf("requirements %+v: status = %d, want 400", req, code)
		}
	}
	drained(t, perRunLauncher.specCapture)
}

// TestDispatchAdmitsSatisfiedRequirements: matching requirements, and no
// requirements at all, dispatch as before.
func TestDispatchAdmitsSatisfiedRequirements(t *testing.T) {
	for _, tc := range []struct {
		name     string
		provider string
		launcher *specCapture
		req      aeiv1.Requirements
	}{
		{"perRun on per-run", "test-perrun", perRunLauncher.specCapture, aeiv1.Requirements{RuntimeLifecycle: "perRun", StatePersistence: "none"}},
		{"any on durable", "test-durable", durableLauncher.specCapture, aeiv1.Requirements{RuntimeLifecycle: "any"}},
		{"empty on durable", "test-durable", durableLauncher.specCapture, aeiv1.Requirements{}},
		{"empty on undeclared", "test-undeclared", undeclaredLauncher, aeiv1.Requirements{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newLifecycleServer(t, tc.provider)
			if code := dispatchWith(t, srv, tc.req); code != http.StatusAccepted {
				t.Fatalf("status = %d, want 202", code)
			}
			<-tc.launcher.specs
		})
	}
}

// TestDispatchOverlappingRequestsOnHealthyProvider: overlapping dispatches to one
// class whose provider answers slowly are all admitted.
func TestDispatchOverlappingRequestsOnHealthyProvider(t *testing.T) {
	slowLauncher.gate = make(chan struct{}) // fresh per run, so the test repeats
	srv := newLifecycleServer(t, "test-slow")
	const n = 3
	codes := make(chan int, n)
	for i := 0; i < n; i++ {
		go func() { codes <- dispatchWith(t, srv, aeiv1.Requirements{RuntimeLifecycle: "perRun"}) }()
	}
	time.Sleep(100 * time.Millisecond) // all three are waiting on the lookup
	close(slowLauncher.gate)
	for i := 0; i < n; i++ {
		if code := <-codes; code != http.StatusAccepted {
			t.Fatalf("overlapping dispatch %d: status = %d, want 202", i, code)
		}
		<-slowLauncher.specs
	}
}

// TestDispatchStuckLifecycleIsRetryable: a provider whose lifecycle cannot be read
// in time gets a retryable 503 — nothing was started — not a 422 policy refusal.
func TestDispatchStuckLifecycleIsRetryable(t *testing.T) {
	defer func(d time.Duration) { admission.LookupTimeout = d }(admission.LookupTimeout)
	admission.LookupTimeout = 50 * time.Millisecond

	srv := newLifecycleServer(t, "test-stuck")
	resp := do(t, http.MethodPost, srv.URL+"/aei/v1alpha1/dispatch", "pyfer", dispatchRequest{
		App: "pyfer", TaskRef: "item://1", TimeoutSeconds: 30,
		Requirements: dispatchRequirements{StatePersistence: ptr("none")},
	})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("status = %d, Retry-After = %q; want 503 with Retry-After", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	drained(t, stuckLauncher.specCapture)
}

func ptr(s string) *string { return &s }
