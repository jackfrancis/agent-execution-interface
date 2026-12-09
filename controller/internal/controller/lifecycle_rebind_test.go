package controller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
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

// slowDurable is a durable provider whose Lifecycle answers once gate is closed.
type slowDurable struct {
	stubLauncher
	gate chan struct{}
}

func (s slowDurable) Lifecycle() aei.Lifecycle {
	<-s.gate
	return aei.Lifecycle{Durable: true, Multiplexed: true, PersistsState: true}
}

// slowDurableGate is the gate each newly built slowDurable launcher waits on.
var slowDurableGate = make(chan struct{})

func init() {
	aei.Register("envtest-slow-durable", func(aei.Config) (aei.Launcher, error) {
		return slowDurable{gate: slowDurableGate}, nil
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
	t     *testing.T
	c     client.Client
	r     *AgentRunReconciler
	srv   *httptest.Server
	class string
	runs  int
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
	return &rebindFixture{t: t, c: c, r: r, srv: srv, class: class.Name}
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
	body := `{"app":"pyfer","taskRef":"item://1","timeoutSeconds":30,"requirements":{"runtimeLifecycle":"perRun"}}`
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
	f.runs++
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{
			Name: "rebind-run-" + string(rune('a'+f.runs)), Namespace: "team",
			UID: types.UID("rebind-run-uid-" + string(rune('a'+f.runs))),
		},
		Spec: aeiv1.AgentRunSpec{
			ProviderClassName: f.class, TimeoutSeconds: 30,
			Requirements: aeiv1.Requirements{RuntimeLifecycle: "perRun"},
		},
	}
	if err := f.c.Create(context.Background(), run); err != nil {
		f.t.Fatal(err)
	}
	key := client.ObjectKeyFromObject(run)
	if _, err := f.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		f.t.Fatalf("reconcile %s: %v", run.Name, err)
	}
	var got aeiv1.AgentRun
	if err := f.c.Get(context.Background(), key, &got); err != nil {
		f.t.Fatal(err)
	}
	return got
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

// TestRebindDuringLifecycleLookup: a dispatch waiting on the durable launcher's
// lifecycle while the class is rebound to a per-run provider neither lends its
// pending answer to the new launcher nor takes the new launcher's answer: the
// AgentRun admitted against the per-run launcher is dispatched, and the dispatch
// against the durable launcher is not.
func TestRebindDuringLifecycleLookup(t *testing.T) {
	defer func(d time.Duration) { admission.LookupTimeout = d }(admission.LookupTimeout)
	admission.LookupTimeout = 10 * time.Second
	slowDurableGate = make(chan struct{})

	f := newRebindFixture(t, "envtest-slow-durable")
	codes := make(chan int, 1)
	go func() { codes <- f.dispatchPerRun() }()
	time.Sleep(200 * time.Millisecond) // the dispatch is waiting on the durable launcher's lookup

	f.rebind("envtest-perrun")
	if run := f.reconcilePerRun(); !dispatchedRun(run) {
		t.Fatalf("run on the per-run launcher was held up or rejected by the durable launcher's lookup: %+v", run.Status)
	}
	close(slowDurableGate)
	if code := <-codes; code == http.StatusAccepted {
		t.Fatal("dispatch admitted on the durable launcher after the class was rebound to a per-run one")
	}
}
