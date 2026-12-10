package controller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/control"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/admission"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/dispatch"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/launchercache"
)

// slowLifecycle is a provider whose Lifecycle declares lc once gate is closed.
type slowLifecycle struct {
	stubLauncher
	gate chan struct{}
	lc   aei.Lifecycle
}

// slowDurableCalls counts slowLifecycle Lifecycle calls, so a test can tell when
// a lookup is in flight.
var slowDurableCalls atomic.Int32

func (s slowLifecycle) Lifecycle() aei.Lifecycle {
	slowDurableCalls.Add(1)
	<-s.gate
	return s.lc
}

// slowDurableGate is the gate each newly built slowLifecycle launcher waits on.
var slowDurableGate = make(chan struct{})

func init() {
	aei.Register("envtest-slow-durable", func(aei.Config) (aei.Launcher, error) {
		return slowLifecycle{gate: slowDurableGate, lc: aei.Lifecycle{Durable: true, Multiplexed: true, PersistsState: true}}, nil
	})
	aei.Register("envtest-slow-perrun", func(aei.Config) (aei.Launcher, error) {
		return slowLifecycle{gate: slowDurableGate}, nil
	})
}

type namespaceAuth struct{ namespace string }

func (a namespaceAuth) Authenticate(_ context.Context, bearer string) (dispatch.Caller, error) {
	return dispatch.Caller{Namespace: a.namespace, ServiceAccount: bearer}, nil
}

// rebindFixture is one manager's two dispatch ingresses, the AgentRun reconciler
// and the data-plane handler, sharing one launcher cache as the manager wires
// them, over a class that tests rebind from one provider to another.
type rebindFixture struct {
	t         *testing.T
	c         client.Client
	r         *AgentRunReconciler
	srv       *httptest.Server
	launchers *launchercache.Cache
	class     string
	runs      int
}

func newRebindFixture(t *testing.T, provider string) *rebindFixture {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "rebind-class", UID: "rebind-class-uid", Generation: 1},
		Spec: aeiv1.AgentProviderClassSpec{
			Provider:       provider,
			Tenants:        []aeiv1.ClassTenant{{Namespace: "*", App: "*"}},
			IdentityGrants: []aeiv1.IdentityGrant{{Namespace: "team", App: "pyfer", Audiences: []string{"pyfer-agent"}, Subjects: []string{""}}},
		},
	}
	app := &aeiv1.AgentApp{
		ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team"},
		Spec: aeiv1.AgentAppSpec{
			ProviderClassName: class.Name,
			Dispatchers:       []string{"pyfer"},
			Identity:          aeiv1.AgentAppIdentity{Audience: "pyfer-agent"},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&aeiv1.AgentRun{}).WithObjects(class, app).Build()
	plane := control.New(control.Config{Secret: []byte("test-key")})
	shared := launchercache.New(nil)
	r := &AgentRunReconciler{Client: c, Scheme: scheme, Plane: plane, Launchers: shared, inflight: map[types.UID]bool{}}
	h := dispatch.NewHandler(plane, namespaceAuth{namespace: "team"}, c, dispatch.WithLauncherCache(shared))
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &rebindFixture{t: t, c: c, r: r, srv: srv, launchers: shared, class: class.Name}
}

// rebind points the class at provider, as an admin editing it would. The UID
// stays the same; only the spec changes.
func (f *rebindFixture) rebind(provider string) {
	f.t.Helper()
	var class aeiv1.AgentProviderClass
	if err := f.c.Get(context.Background(), types.NamespacedName{Name: f.class}, &class); err != nil {
		f.t.Fatal(err)
	}
	class.Spec.Provider = provider
	if err := f.c.Update(context.Background(), &class); err != nil {
		f.t.Fatal(err)
	}
}

// dispatchPerRun posts a perRun dispatch and returns its status code.
func (f *rebindFixture) dispatchPerRun() int {
	f.t.Helper()
	return f.dispatchRequirements(`{"runtimeLifecycle":"perRun"}`)
}

// dispatchRequirements posts a dispatch whose requirements object is the JSON
// requirements, and returns its status code.
func (f *rebindFixture) dispatchRequirements(requirements string) int {
	f.t.Helper()
	body := `{"app":"pyfer","taskRef":"item://1","timeoutSeconds":30,"requirements":` + requirements + `}`
	req, _ := http.NewRequest(http.MethodPost, f.srv.URL+"/aei/v1alpha1/dispatch", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer pyfer")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

// reconcilePerRun creates a perRun AgentRun on the class, reconciles it once, and
// returns it as stored afterwards.
func (f *rebindFixture) reconcilePerRun() aeiv1.AgentRun {
	f.t.Helper()
	key := f.createPerRun()
	if err := f.reconcile(key); err != nil {
		f.t.Fatalf("reconcile %s: %v", key.Name, err)
	}
	return f.get(key)
}

func (f *rebindFixture) reconcile(key types.NamespacedName) error {
	_, err := f.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	return err
}

func (f *rebindFixture) get(key types.NamespacedName) aeiv1.AgentRun {
	f.t.Helper()
	var got aeiv1.AgentRun
	if err := f.c.Get(context.Background(), key, &got); err != nil {
		f.t.Fatal(err)
	}
	return got
}

// createPerRun creates a perRun AgentRun on the class and returns its key.
func (f *rebindFixture) createPerRun() types.NamespacedName {
	f.t.Helper()
	return f.createRun(aeiv1.Requirements{RuntimeLifecycle: "perRun"})
}

// createRun creates an AgentRun on the class with req and returns its key. The
// fake API server does not apply the CRD schema, so req may hold values the
// schema would refuse.
func (f *rebindFixture) createRun(req aeiv1.Requirements) types.NamespacedName {
	f.t.Helper()
	f.runs++
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{
			Name: "rebind-run-" + string(rune('a'+f.runs)), Namespace: "team",
			UID: types.UID("rebind-run-uid-" + string(rune('a'+f.runs))),
		},
		Spec: aeiv1.AgentRunSpec{
			ProviderClassName: f.class, TimeoutSeconds: 30,
			Requirements: req,
		},
	}
	if err := f.c.Create(context.Background(), run); err != nil {
		f.t.Fatal(err)
	}
	return client.ObjectKeyFromObject(run)
}

func dispatchedRun(run aeiv1.AgentRun) bool {
	return apimeta.FindStatusCondition(run.Status.Conditions, "Dispatched") != nil
}

func rejectedRun(run aeiv1.AgentRun) bool {
	cond := apimeta.FindStatusCondition(run.Status.Conditions, "Finished")
	return run.Status.Phase == aeiv1.PhaseFailed && !dispatchedRun(run) &&
		cond != nil && cond.Reason == admission.ReasonRuntimeLifecycleNotSatisfied
}

// TestLifecycleFollowsClassRebindAcrossIngresses: both ingresses admit a perRun
// run against the launcher the class is bound to now. A rebind from a durable
// provider to a per-run one, and back, changes the answer on both, and neither
// reuses the lifecycle the other's launcher declared.
func TestLifecycleFollowsClassRebindAcrossIngresses(t *testing.T) {
	f := newRebindFixture(t, "envtest-durable")
	for _, step := range []struct {
		provider string
		admitted bool
	}{
		{"envtest-durable", false},
		{"envtest-perrun", true},
		{"envtest-durable", false},
	} {
		f.rebind(step.provider)
		code := f.dispatchPerRun()
		run := f.reconcilePerRun()
		if step.admitted {
			if code != http.StatusAccepted || !dispatchedRun(run) {
				t.Fatalf("bound to %s: dispatch = %d, run %+v; want both admitted", step.provider, code, run.Status)
			}
			continue
		}
		if code != http.StatusUnprocessableEntity || !rejectedRun(run) {
			t.Fatalf("bound to %s: dispatch = %d, run %+v; want both rejected", step.provider, code, run.Status)
		}
	}
}

// slowLookupInFlight resets the slow durable provider for a test and returns a
// function that waits until n of its lookups are in flight.
func slowLookupInFlight(t *testing.T) func(n int32) {
	t.Helper()
	old := admission.LookupTimeout
	admission.LookupTimeout = 10 * time.Second
	t.Cleanup(func() { admission.LookupTimeout = old })
	slowDurableGate = make(chan struct{})
	slowDurableCalls.Store(0)
	return func(n int32) {
		deadline := time.Now().Add(5 * time.Second)
		for slowDurableCalls.Load() < n {
			if time.Now().After(deadline) {
				t.Fatal("the durable launcher's lookup never started")
			}
			time.Sleep(time.Millisecond)
		}
	}
}

// TestRebindDuringLifecycleLookup: a dispatch waiting on the durable launcher's
// lifecycle while the class is rebound to a per-run provider neither lends its
// pending answer to the new launcher nor takes the new launcher's answer. The
// AgentRun admitted against the per-run launcher is dispatched. The dispatch
// against the durable launcher is refused as a class change (a retryable 503),
// not as a mismatch, because the class it would be rejected for is gone.
func TestRebindDuringLifecycleLookup(t *testing.T) {
	inFlight := slowLookupInFlight(t)
	f := newRebindFixture(t, "envtest-slow-durable")
	codes := make(chan int, 1)
	go func() { codes <- f.dispatchPerRun() }()
	inFlight(1)

	f.rebind("envtest-perrun")
	if run := f.reconcilePerRun(); !dispatchedRun(run) {
		t.Fatalf("run on the per-run launcher was held up or rejected by the durable launcher's lookup: %+v", run.Status)
	}
	close(slowDurableGate)
	if code := <-codes; code != http.StatusServiceUnavailable {
		t.Fatalf("dispatch against the rebound class's old launcher = %d, want 503", code)
	}
	// The class unchanged, a mismatch is final.
	f.rebind("envtest-durable")
	if code := f.dispatchPerRun(); code != http.StatusUnprocessableEntity {
		t.Fatalf("dispatch on an unchanged durable class = %d, want 422", code)
	}
}

// TestRebindDuringLifecycleLookupRequeuesRun: an AgentRun whose admission waits on
// the durable launcher's lifecycle while the class is rebound to a per-run
// provider is not failed for a mismatch with a class that no longer exists: the
// reconcile returns an error to requeue it, and the retry dispatches it against
// the per-run launcher.
func TestRebindDuringLifecycleLookupRequeuesRun(t *testing.T) {
	inFlight := slowLookupInFlight(t)
	f := newRebindFixture(t, "envtest-slow-durable")
	key := f.createPerRun()
	errs := make(chan error, 1)
	go func() { errs <- f.reconcile(key) }()
	inFlight(1)

	f.rebind("envtest-perrun")
	close(slowDurableGate)
	if err := <-errs; err == nil {
		t.Fatal("reconcile returned no error; the run would not be retried against the rebound class")
	}
	if run := f.get(key); run.Status.Phase != "" || len(run.Status.Conditions) != 0 {
		t.Fatalf("run recorded a result for the old class: phase %q, conditions %+v; want untouched", run.Status.Phase, run.Status.Conditions)
	}
	if err := f.reconcile(key); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if run := f.get(key); !dispatchedRun(run) {
		t.Fatalf("retry did not dispatch on the per-run launcher: %+v", run.Status)
	}
}

// TestCompatibleRebindDuringLookupRequeuesRun: a run admitted by a lookup that
// outlasted a rebind to another, equally compatible provider is not dispatched
// on the retired launcher (where its start would fail it for good): the
// reconcile requeues it untouched, and the retry dispatches it on the new one.
func TestCompatibleRebindDuringLookupRequeuesRun(t *testing.T) {
	inFlight := slowLookupInFlight(t)
	f := newRebindFixture(t, "envtest-slow-perrun")
	key := f.createPerRun()
	errs := make(chan error, 1)
	go func() { errs <- f.reconcile(key) }()
	inFlight(1)

	f.rebind("envtest-perrun")
	close(slowDurableGate)
	if err := <-errs; err == nil {
		t.Fatal("reconcile returned no error; the run was admitted on the retired launcher")
	}
	if run := f.get(key); run.Status.Phase != "" || len(run.Status.Conditions) != 0 {
		t.Fatalf("run acted on for the retired launcher: phase %q, conditions %+v; want untouched", run.Status.Phase, run.Status.Conditions)
	}
	if err := f.reconcile(key); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if run := f.get(key); !dispatchedRun(run) || run.Status.Handle.Provider != "envtest-perrun" {
		t.Fatalf("retry did not dispatch on the new provider: %+v", run.Status)
	}
}

// TestRollbackDuringLookupDoesNotReject: a class edited and rolled back to the
// same UID and spec while a lookup is pending has a new launcher; the retired
// launcher's answer is not used to reject, though its class UID and spec match
// the class as it is now. Each ingress is checked on its own, edits starting only
// once its own lookup is in flight.
func TestRollbackDuringLookupDoesNotReject(t *testing.T) {
	rollback := func(t *testing.T, f *rebindFixture, inFlight func(int32)) {
		t.Helper()
		inFlight(1)
		f.rebind("envtest-perrun")
		if run := f.reconcilePerRun(); !dispatchedRun(run) { // confirms the edit, retiring the old launcher
			t.Fatalf("run on the per-run launcher: %+v", run.Status)
		}
		f.rebind("envtest-slow-durable") // roll back: same UID and spec as the retired launcher
		close(slowDurableGate)
	}
	t.Run("dispatch", func(t *testing.T) {
		inFlight := slowLookupInFlight(t)
		f := newRebindFixture(t, "envtest-slow-durable")
		codes := make(chan int, 1)
		go func() { codes <- f.dispatchPerRun() }()
		rollback(t, f, inFlight)
		if code := <-codes; code != http.StatusServiceUnavailable {
			t.Fatalf("dispatch rejected on the retired launcher's answer: got %d, want 503", code)
		}
	})
	t.Run("AgentRun", func(t *testing.T) {
		inFlight := slowLookupInFlight(t)
		f := newRebindFixture(t, "envtest-slow-durable")
		key := f.createPerRun()
		errs := make(chan error, 1)
		go func() { errs <- f.reconcile(key) }()
		rollback(t, f, inFlight)
		if err := <-errs; err == nil {
			t.Fatal("reconcile returned no error; the run was failed on the retired launcher's answer")
		}
		if run := f.get(key); run.Status.Phase != "" || len(run.Status.Conditions) != 0 {
			t.Fatalf("run failed on the retired launcher's answer: phase %q, conditions %+v; want untouched", run.Status.Phase, run.Status.Conditions)
		}
	})
}

// TestDeleteDuringLookupRetiresLauncher: a class deleted while a dispatch waits on
// its launcher's lookup is answered as a class change, and its launcher does not
// stay cached.
func TestDeleteDuringLookupRetiresLauncher(t *testing.T) {
	inFlight := slowLookupInFlight(t)
	f := newRebindFixture(t, "envtest-slow-durable")
	codes := make(chan int, 1)
	go func() { codes <- f.dispatchPerRun() }()
	inFlight(1)

	if err := f.c.Delete(context.Background(), &aeiv1.AgentProviderClass{ObjectMeta: metav1.ObjectMeta{Name: f.class}}); err != nil {
		t.Fatal(err)
	}
	close(slowDurableGate)
	if code := <-codes; code != http.StatusServiceUnavailable {
		t.Fatalf("dispatch on a deleted class = %d, want 503", code)
	}
	if _, ok := f.launchers.Cached(f.class); ok {
		t.Fatal("the deleted class's launcher is still cached")
	}
}

// newStaleClassFixture is a rebind fixture whose informer cache still holds the
// class, on a provider whose lifecycle never answers in time, while the API
// server has already deleted it: a request reads the obsolete copy and builds a
// launcher from it after the deletion was handled.
func newStaleClassFixture(t *testing.T) *rebindFixture {
	t.Helper()
	old := admission.LookupTimeout
	admission.LookupTimeout = 50 * time.Millisecond
	slowDurableGate = make(chan struct{})
	gate := slowDurableGate
	t.Cleanup(func() { close(gate); admission.LookupTimeout = old })

	f := newRebindFixture(t, "envtest-slow-durable")
	scheme := f.r.Scheme
	api := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&aeiv1.AgentApp{
		ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team"},
		Spec: aeiv1.AgentAppSpec{
			ProviderClassName: f.class, Dispatchers: []string{"pyfer"},
			Identity: aeiv1.AgentAppIdentity{Audience: "pyfer-agent"},
		},
	}).Build() // the API server: the class is gone
	f.r.APIReader = api
	h := dispatch.NewHandler(f.r.Plane, namespaceAuth{namespace: "team"}, f.c, dispatch.WithAPIReader(api), dispatch.WithLauncherCache(f.launchers))
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

// TestTimedOutLookupRetiresDeletedClassLauncher: a request that builds a launcher
// from an obsolete copy of a deleted class, then gives up on its lifecycle
// lookup, leaves no launcher cached, on either ingress.
func TestTimedOutLookupRetiresDeletedClassLauncher(t *testing.T) {
	t.Run("dispatch", func(t *testing.T) {
		f := newStaleClassFixture(t)
		if code := f.dispatchPerRun(); code != http.StatusServiceUnavailable {
			t.Fatalf("dispatch = %d, want 503", code)
		}
		if _, ok := f.launchers.Cached(f.class); ok {
			t.Fatal("the deleted class's launcher is still cached")
		}
	})
	t.Run("AgentRun", func(t *testing.T) {
		f := newStaleClassFixture(t)
		key := f.createPerRun()
		if err := f.reconcile(key); err == nil {
			t.Fatal("reconcile returned no error for a deleted class")
		}
		if _, ok := f.launchers.Cached(f.class); ok {
			t.Fatal("the deleted class's launcher is still cached")
		}
		if run := f.get(key); run.Status.Phase != "" || len(run.Status.Conditions) != 0 {
			t.Fatalf("run acted on: phase %q, conditions %+v; want untouched", run.Status.Phase, run.Status.Conditions)
		}
	})
}

// TestInvalidRequirementsTouchNoLauncher: a requirement value the API does not
// define is refused for good (400; the AgentRun failed InvalidRequirements)
// before the class is read or a launcher built, even alongside a valid one and on
// a class whose launcher could not be checked, so nothing is left cached and the
// caller is not told to retry.
func TestInvalidRequirementsTouchNoLauncher(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire string
		req  aeiv1.Requirements
	}{
		{"unknown runtimeLifecycle", `{"runtimeLifecycle":"durable"}`, aeiv1.Requirements{RuntimeLifecycle: "durable"}},
		{"perRun with unknown statePersistence", `{"runtimeLifecycle":"perRun","statePersistence":"snapshot"}`,
			aeiv1.Requirements{RuntimeLifecycle: "perRun", StatePersistence: "snapshot"}},
	} {
		t.Run(tc.name+"/dispatch", func(t *testing.T) {
			f := newStaleClassFixture(t)
			if code := f.dispatchRequirements(tc.wire); code != http.StatusBadRequest {
				t.Fatalf("dispatch = %d, want 400", code)
			}
			if _, ok := f.launchers.Cached(f.class); ok {
				t.Fatal("a launcher was built for a request that can never be admitted")
			}
		})
		t.Run(tc.name+"/AgentRun", func(t *testing.T) {
			f := newStaleClassFixture(t)
			key := f.createRun(tc.req)
			if err := f.reconcile(key); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			run := f.get(key)
			cond := apimeta.FindStatusCondition(run.Status.Conditions, "Finished")
			if run.Status.Phase != aeiv1.PhaseFailed || cond == nil || cond.Reason != admission.ReasonInvalidRequirements {
				t.Fatalf("run %+v; want Failed with InvalidRequirements", run.Status)
			}
			if _, ok := f.launchers.Cached(f.class); ok {
				t.Fatal("a launcher was built for a run that can never be admitted")
			}
		})
	}
}
