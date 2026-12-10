package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/control"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/launchercache"
)

// classLaunch is the class content a recordingLauncher was built from, reported
// when it launches a run (or warms an app), so a test sees which settings were used.
type classLaunch struct {
	provider string
	params   map[string]string
	run      string
}

type recordingLauncher struct {
	provider string
	params   map[string]string
	out      chan<- classLaunch
}

func (l *recordingLauncher) Launch(_ context.Context, spec aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	l.out <- classLaunch{provider: l.provider, params: l.params, run: spec.Metadata["agents.x-k8s.io/name"]}
	return aei.Handle{Provider: l.provider, Ref: spec.ID}, nil
}

// Placement reports the namespace and ServiceAccount it was built with, as a
// pod-shaped provider does.
func (l *recordingLauncher) Placement(aei.RunSpec) aei.Placement {
	return aei.Placement{Namespace: l.params["namespace"], ServiceAccount: l.params["serviceAccount"], Known: true}
}

func (l *recordingLauncher) Warm(_ context.Context, spec aei.RunSpec) error {
	l.out <- classLaunch{provider: l.provider, params: l.params, run: spec.App}
	return nil
}

// Close reports the retired launcher's class content on recordingClosed.
func (l *recordingLauncher) Close() error {
	select {
	case recordingClosed <- classLaunch{provider: l.provider, params: l.params}:
	default:
	}
	return nil
}

var (
	recordingBuilds   atomic.Int64
	recordingLaunches = make(chan classLaunch, 1024)
	recordingClosed   = make(chan classLaunch, 1024)
)

func init() {
	for _, name := range []string{"cache-record-a", "cache-record-b"} {
		aei.Register(name, func(cfg aei.Config) (aei.Launcher, error) {
			recordingBuilds.Add(1)
			return &recordingLauncher{provider: name, params: maps.Clone(cfg.Params), out: recordingLaunches}, nil
		})
	}
}

func drainRecorded() {
	for {
		select {
		case <-recordingLaunches:
		case <-recordingClosed:
		default:
			return
		}
	}
}

func nextRecorded(t *testing.T) classLaunch {
	t.Helper()
	select {
	case l := <-recordingLaunches:
		return l
	case <-time.After(5 * time.Second):
		t.Fatal("nothing was launched")
		return classLaunch{}
	}
}

func noneRecorded(t *testing.T) {
	t.Helper()
	select {
	case l := <-recordingLaunches:
		t.Fatalf("launched with %+v, want nothing", l)
	case <-time.After(100 * time.Millisecond):
	}
}

func cacheClass(name, uid string) *aeiv1.AgentProviderClass {
	return &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uid)},
		Spec: aeiv1.AgentProviderClassSpec{
			Provider: "cache-record-a",
			Parameters: map[string]string{
				"namespace":      "agents",
				"serviceAccount": "agent-runner",
				"endpoint":       "https://router.agents.svc",
				"caBundle":       "trusted-ca",
			},
			// Open to every tenant, and opted in to the ServiceAccounts these tests
			// switch between, so the class policy admits each edit under test.
			Tenants:   []aeiv1.ClassTenant{{Namespace: "*", App: "*"}},
			Placement: aeiv1.ClassPlacement{ServiceAccounts: []string{"agent-runner", "restricted", "recreated-sa"}},
		},
	}
}

func cacheScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := aeiv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func updateClass(t *testing.T, c client.Client, name string, edit func(*aeiv1.AgentProviderClass)) *aeiv1.AgentProviderClass {
	t.Helper()
	var class aeiv1.AgentProviderClass
	if err := c.Get(context.Background(), types.NamespacedName{Name: name}, &class); err != nil {
		t.Fatal(err)
	}
	edit(&class)
	if err := c.Update(context.Background(), &class); err != nil {
		t.Fatal(err)
	}
	return &class
}

// classEdits are the security-relevant class edits each path must apply on its
// next use, with no manager restart.
var classEdits = []struct {
	name string
	edit func(*aeiv1.AgentProviderClass)
}{
	{"provider", func(c *aeiv1.AgentProviderClass) { c.Spec.Provider = "cache-record-b" }},
	{"namespace", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["namespace"] = "quarantine" }},
	{"service account", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["serviceAccount"] = "restricted" }},
	{"endpoint", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["endpoint"] = "https://new.router" }},
	{"trust revoked", func(c *aeiv1.AgentProviderClass) { delete(c.Spec.Parameters, "caBundle") }},
}

// --- AgentRun reconciler ---

type runHarness struct {
	t     *testing.T
	c     client.Client
	r     *AgentRunReconciler
	class string
	n     atomic.Int64
}

func newRunHarness(t *testing.T, funcs interceptor.Funcs) *runHarness {
	t.Helper()
	return newRunHarnessAPI(t, funcs, nil)
}

// newRunHarnessAPI is newRunHarness with api as the reconciler's uncached reader.
func newRunHarnessAPI(t *testing.T, funcs interceptor.Funcs, api client.Reader) *runHarness {
	t.Helper()
	drainRecorded()
	class := cacheClass("cache-run-class", "uid-1")
	c := fake.NewClientBuilder().WithScheme(cacheScheme(t)).WithStatusSubresource(&aeiv1.AgentRun{}).
		WithObjects(class).WithInterceptorFuncs(funcs).Build()
	return &runHarness{t: t, c: c, class: class.Name, r: &AgentRunReconciler{
		Client: c, APIReader: api, Scheme: c.Scheme(), Plane: control.New(control.Config{Secret: []byte("k"), MaxQueued: 512}),
		inflight: map[types.UID]bool{},
	}}
}

// newRun creates an AgentRun on the harness class and returns its request.
func (h *runHarness) newRun() ctrl.Request {
	n := h.n.Add(1)
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("cache-run-%d", n), Namespace: "default", UID: types.UID(fmt.Sprintf("run-uid-%d", n))},
		Spec:       aeiv1.AgentRunSpec{ProviderClassName: h.class, TimeoutSeconds: 30},
	}
	if err := h.c.Create(context.Background(), run); err != nil {
		h.t.Error(err)
	}
	return ctrl.Request{NamespacedName: types.NamespacedName{Name: run.Name, Namespace: run.Namespace}}
}

// dispatch reconciles a new run and returns what it launched with.
func (h *runHarness) dispatch() classLaunch {
	h.t.Helper()
	if _, err := h.r.Reconcile(context.Background(), h.newRun()); err != nil {
		h.t.Fatalf("reconcile: %v", err)
	}
	return nextRecorded(h.t)
}

func TestAgentRunUsesEditedClass(t *testing.T) {
	for _, tc := range classEdits {
		t.Run(tc.name, func(t *testing.T) {
			h := newRunHarness(t, interceptor.Funcs{})
			before := h.dispatch()
			builds := recordingBuilds.Load()
			if again := h.dispatch(); !maps.Equal(again.params, before.params) || recordingBuilds.Load() != builds {
				t.Fatalf("unchanged class rebuilt its launcher (builds %d -> %d)", builds, recordingBuilds.Load())
			}
			edited := updateClass(t, h.c, h.class, tc.edit)
			got := h.dispatch()
			if got.provider != edited.Spec.Provider || !maps.Equal(got.params, edited.Spec.Parameters) {
				t.Fatalf("run after edit launched with %s %v, want %s %v", got.provider, got.params, edited.Spec.Provider, edited.Spec.Parameters)
			}
		})
	}
}

func TestAgentRunUsesRecreatedClass(t *testing.T) {
	h := newRunHarness(t, interceptor.Funcs{})
	h.dispatch()
	if err := h.c.Delete(context.Background(), cacheClass(h.class, "uid-1")); err != nil {
		t.Fatal(err)
	}
	// Same name and spec, new incarnation.
	if err := h.c.Create(context.Background(), cacheClass(h.class, "uid-2")); err != nil {
		t.Fatal(err)
	}
	builds := recordingBuilds.Load()
	h.dispatch()
	if recordingBuilds.Load() != builds+1 {
		t.Fatalf("recreated class reused the old incarnation's launcher (builds %d -> %d)", builds, recordingBuilds.Load())
	}
}

// A class edited or deleted between the reconciler resolving it and dispatching
// the run stops the dispatch: the run is not launched, not marked failed, and is
// left unclaimed so the requeued reconcile admits it against the current class.
func TestAgentRunRechecksClassBeforeDispatch(t *testing.T) {
	for _, tc := range []struct {
		name      string
		change    func(context.Context, client.WithWatch, *aeiv1.AgentProviderClass) error
		wantPhase aeiv1.AgentRunPhase
	}{
		{"namespace edited", func(ctx context.Context, c client.WithWatch, cl *aeiv1.AgentProviderClass) error {
			cl.Spec.Parameters["namespace"] = "quarantine"
			return c.Update(ctx, cl)
		}, aeiv1.PhaseRunning},
		{"deleted", func(ctx context.Context, c client.WithWatch, cl *aeiv1.AgentProviderClass) error {
			return c.Delete(ctx, cl)
		}, aeiv1.PhaseFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var classGets atomic.Int64
			h := newRunHarness(t, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if err := c.Get(ctx, key, obj, opts...); err != nil {
						return err
					}
					if cl, ok := obj.(*aeiv1.AgentProviderClass); ok && classGets.Add(1) == 1 {
						return tc.change(ctx, c, cl.DeepCopy())
					}
					return nil
				},
			})
			req := h.newRun()
			if _, err := h.r.Reconcile(context.Background(), req); !errors.Is(err, launchercache.ErrClassChanged) {
				t.Fatalf("reconcile = %v, want ErrClassChanged", err)
			}
			noneRecorded(t)
			var run aeiv1.AgentRun
			if err := h.c.Get(context.Background(), req.NamespacedName, &run); err != nil {
				t.Fatal(err)
			}
			if run.Status.Phase != "" || h.r.inflight[run.UID] {
				t.Fatalf("after a stopped dispatch: phase %q, claimed %v; want untouched and unclaimed", run.Status.Phase, h.r.inflight[run.UID])
			}

			// The requeue admits the run against the class as it is now.
			if _, err := h.r.Reconcile(context.Background(), req); err != nil {
				t.Fatalf("requeued reconcile: %v", err)
			}
			if tc.wantPhase == aeiv1.PhaseRunning {
				if got := nextRecorded(t); got.params["namespace"] != "quarantine" {
					t.Fatalf("requeued run launched in namespace %q, want quarantine", got.params["namespace"])
				}
			} else {
				noneRecorded(t)
				if err := h.c.Get(context.Background(), req.NamespacedName, &run); err != nil {
					t.Fatal(err)
				}
				if run.Status.Phase != tc.wantPhase {
					t.Fatalf("requeued run phase = %q, want %q", run.Status.Phase, tc.wantPhase)
				}
			}
		})
	}
}

// Reconciles racing class edits are race-free (run with -race) and every run
// launches with settings the class actually had.
func TestAgentRunConcurrentReconcileDuringClassEdits(t *testing.T) {
	h := newRunHarness(t, interceptor.Funcs{})
	var valid sync.Map
	valid.Store("agents", true)
	stop := make(chan struct{})
	var editor sync.WaitGroup
	editor.Add(1)
	go func() {
		defer editor.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			ns := fmt.Sprintf("ns-%d", i)
			valid.Store(ns, true)
			var cl aeiv1.AgentProviderClass
			if err := h.c.Get(context.Background(), types.NamespacedName{Name: h.class}, &cl); err != nil {
				t.Error(err)
				return
			}
			cl.Spec.Parameters["namespace"] = ns
			if err := h.c.Update(context.Background(), &cl); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	var workers sync.WaitGroup
	var dispatched atomic.Int64
	for range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for range 20 {
				req := h.newRun()
				for {
					_, err := h.r.Reconcile(context.Background(), req)
					if err == nil {
						dispatched.Add(1)
						break
					}
					if !errors.Is(err, launchercache.ErrClassChanged) {
						t.Errorf("reconcile during edits: %v", err)
						return
					}
				}
			}
		}()
	}
	workers.Wait()
	close(stop)
	editor.Wait()
	// A dispatched run whose class changed again before it left the queue fails
	// its start check and launches nothing, so launches can be fewer than runs.
	launched := int64(0)
	for {
		select {
		case got := <-recordingLaunches:
			launched++
			if _, ok := valid.Load(got.params["namespace"]); !ok {
				t.Fatalf("a run launched with namespace %q the class never had", got.params["namespace"])
			}
			continue
		case <-time.After(500 * time.Millisecond):
		}
		break
	}
	if launched > dispatched.Load() {
		t.Fatalf("%d launches for %d dispatched runs", launched, dispatched.Load())
	}
}

// --- AgentApp warmer ---

func warmHarness(t *testing.T, funcs interceptor.Funcs) (client.Client, *AgentAppReconciler, ctrl.Request) {
	t.Helper()
	return warmHarnessAPI(t, funcs, nil)
}

// warmHarnessAPI is warmHarness with api as the warmer's uncached reader.
func warmHarnessAPI(t *testing.T, funcs interceptor.Funcs, api client.Reader) (client.Client, *AgentAppReconciler, ctrl.Request) {
	t.Helper()
	drainRecorded()
	app := &aeiv1.AgentApp{
		ObjectMeta: metav1.ObjectMeta{Name: "gofer", Namespace: "default"},
		Spec:       aeiv1.AgentAppSpec{ProviderClassName: "cache-warm-class", Image: "reg/gofer@sha256:abc"},
	}
	c := fake.NewClientBuilder().WithScheme(cacheScheme(t)).
		WithObjects(app, cacheClass("cache-warm-class", "uid-1")).WithInterceptorFuncs(funcs).Build()
	// No build override: the warmer resolves the provider from the registry, as in
	// a deployed manager.
	r := &AgentAppReconciler{Client: c, APIReader: api, Scheme: c.Scheme()}
	return c, r, ctrl.Request{NamespacedName: types.NamespacedName{Name: app.Name, Namespace: app.Namespace}}
}

func warm(t *testing.T, r *AgentAppReconciler, req ctrl.Request) classLaunch {
	t.Helper()
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	return nextRecorded(t)
}

func TestAgentAppWarmsWithEditedClass(t *testing.T) {
	for _, tc := range classEdits {
		t.Run(tc.name, func(t *testing.T) {
			c, r, req := warmHarness(t, interceptor.Funcs{})
			before := warm(t, r, req)
			builds := recordingBuilds.Load()
			if again := warm(t, r, req); !maps.Equal(again.params, before.params) || recordingBuilds.Load() != builds {
				t.Fatalf("unchanged class rebuilt its launcher (builds %d -> %d)", builds, recordingBuilds.Load())
			}
			edited := updateClass(t, c, "cache-warm-class", tc.edit)
			got := warm(t, r, req)
			if got.provider != edited.Spec.Provider || !maps.Equal(got.params, edited.Spec.Parameters) {
				t.Fatalf("warm after edit used %s %v, want %s %v", got.provider, got.params, edited.Spec.Provider, edited.Spec.Parameters)
			}
		})
	}
}

func TestAgentAppWarmsWithRecreatedClass(t *testing.T) {
	c, r, req := warmHarness(t, interceptor.Funcs{})
	warm(t, r, req)
	if err := c.Delete(context.Background(), cacheClass("cache-warm-class", "uid-1")); err != nil {
		t.Fatal(err)
	}
	if res, err := r.Reconcile(context.Background(), req); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("reconcile with the class deleted = %+v, %v; want a requeue", res, err)
	}
	noneRecorded(t)
	if err := c.Create(context.Background(), cacheClass("cache-warm-class", "uid-2")); err != nil {
		t.Fatal(err)
	}
	builds := recordingBuilds.Load()
	warm(t, r, req)
	if recordingBuilds.Load() != builds+1 {
		t.Fatalf("recreated class reused the old incarnation's launcher (builds %d -> %d)", builds, recordingBuilds.Load())
	}
}

func TestAgentAppRechecksClassBeforeWarm(t *testing.T) {
	var classGets atomic.Int64
	_, r, req := warmHarness(t, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if cl, ok := obj.(*aeiv1.AgentProviderClass); ok && classGets.Add(1) == 1 {
				edited := cl.DeepCopy()
				edited.Spec.Parameters["serviceAccount"] = "restricted"
				return c.Update(ctx, edited)
			}
			return nil
		},
	})
	if _, err := r.Reconcile(context.Background(), req); !errors.Is(err, launchercache.ErrClassChanged) {
		t.Fatalf("reconcile = %v, want ErrClassChanged", err)
	}
	noneRecorded(t)
	if got := warm(t, r, req); got.params["serviceAccount"] != "restricted" {
		t.Fatalf("requeued warm used service account %q, want restricted", got.params["serviceAccount"])
	}
}

// staleCacheCases are class states the API server has committed while the
// informer cache (the reconciler's Client) still holds the original class.
func staleCacheCases(name string) []struct {
	name string
	api  []client.Object
} {
	edited := cacheClass(name, "uid-1")
	edited.Spec.Parameters["namespace"] = "quarantine"
	gone := cacheClass(name, "uid-1")
	now := metav1.Now()
	gone.DeletionTimestamp, gone.Finalizers = &now, []string{"example.com/hold"}
	return []struct {
		name string
		api  []client.Object
	}{
		{"edited", []client.Object{edited}},
		{"deleted", nil},
		{"recreated", []client.Object{cacheClass(name, "uid-2")}},
		{"terminating", []client.Object{gone}},
	}
}

func TestAgentRunFinalCheckReadsAPIServer(t *testing.T) {
	for _, tc := range staleCacheCases("cache-run-class") {
		t.Run(tc.name, func(t *testing.T) {
			api := fake.NewClientBuilder().WithScheme(cacheScheme(t)).WithObjects(tc.api...).Build()
			h := newRunHarnessAPI(t, interceptor.Funcs{}, api)
			if _, err := h.r.Reconcile(context.Background(), h.newRun()); !errors.Is(err, launchercache.ErrClassChanged) {
				t.Fatalf("reconcile with a stale cache = %v, want ErrClassChanged", err)
			}
			noneRecorded(t)
		})
	}
}

func TestAgentRunTerminatingClassFails(t *testing.T) {
	h := newRunHarness(t, interceptor.Funcs{})
	updateClass(t, h.c, h.class, func(c *aeiv1.AgentProviderClass) { c.Finalizers = []string{"example.com/hold"} })
	if err := h.c.Delete(context.Background(), cacheClass(h.class, "uid-1")); err != nil {
		t.Fatal(err)
	}
	req := h.newRun()
	if _, err := h.r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	noneRecorded(t)
	var run aeiv1.AgentRun
	if err := h.c.Get(context.Background(), req.NamespacedName, &run); err != nil {
		t.Fatal(err)
	}
	cond := apimeta.FindStatusCondition(run.Status.Conditions, "Finished")
	if run.Status.Phase != aeiv1.PhaseFailed || cond == nil || cond.Reason != "ClassResolutionFailed" {
		t.Fatalf("run on a terminating class: phase %q, condition %+v; want Failed ClassResolutionFailed", run.Status.Phase, cond)
	}
}

// A run dispatched before a class change but not yet started fails without
// starting: the class is checked again, from the API server, when the run leaves
// the plane's queue.
func TestAgentRunRechecksClassAtStart(t *testing.T) {
	var gets atomic.Int64
	api := fake.NewClientBuilder().WithScheme(cacheScheme(t)).WithObjects(cacheClass("cache-run-class", "uid-1")).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				// The admin edits the class right after the run is dispatched: the
				// first two reads are the checks before it is marked Running (the
				// placement lease, then the recheck once the provider has answered).
				if cl, ok := obj.(*aeiv1.AgentProviderClass); ok && gets.Add(1) == 2 {
					edited := cl.DeepCopy()
					edited.Spec.Parameters["serviceAccount"] = "restricted"
					return c.Update(ctx, edited)
				}
				return nil
			},
		}).Build()
	h := newRunHarnessAPI(t, interceptor.Funcs{}, api)
	req := h.newRun()
	if _, err := h.r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	noneRecorded(t)
	deadline := time.Now().Add(5 * time.Second)
	for {
		var run aeiv1.AgentRun
		if err := h.c.Get(context.Background(), req.NamespacedName, &run); err != nil {
			t.Fatal(err)
		}
		if run.Status.Phase == aeiv1.PhaseFailed {
			cond := apimeta.FindStatusCondition(run.Status.Conditions, "Finished")
			if cond == nil || !strings.Contains(cond.Message, "not started") || !strings.Contains(cond.Message, "provider class changed") {
				t.Fatalf("Finished condition %+v, want the run not started because the class changed", cond)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("run phase %q, want Failed", run.Status.Phase)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAgentAppFinalCheckReadsAPIServer(t *testing.T) {
	for _, tc := range staleCacheCases("cache-warm-class") {
		t.Run(tc.name, func(t *testing.T) {
			api := fake.NewClientBuilder().WithScheme(cacheScheme(t)).WithObjects(tc.api...).Build()
			_, r, req := warmHarnessAPI(t, interceptor.Funcs{}, api)
			if _, err := r.Reconcile(context.Background(), req); !errors.Is(err, launchercache.ErrClassChanged) {
				t.Fatalf("reconcile with a stale cache = %v, want ErrClassChanged", err)
			}
			noneRecorded(t)
		})
	}
}

func TestAgentAppTerminatingClassIsNotWarmed(t *testing.T) {
	c, r, req := warmHarness(t, interceptor.Funcs{})
	updateClass(t, c, "cache-warm-class", func(cl *aeiv1.AgentProviderClass) { cl.Finalizers = []string{"example.com/hold"} })
	if err := c.Delete(context.Background(), cacheClass("cache-warm-class", "uid-1")); err != nil {
		t.Fatal(err)
	}
	if res, err := r.Reconcile(context.Background(), req); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("reconcile on a terminating class = %+v, %v; want a requeue", res, err)
	}
	noneRecorded(t)
}

// TestAgentRunEnvtestClassChanges drives the manager-run reconciler, with its
// uncached API reader, against a real API server. Every run created after a class
// change has committed (an edit, a deletion held by a finalizer, a delete and
// recreate) is admitted against the class as the API server has it, never as the
// informer cache last saw it, with no manager restart.
func TestAgentRunEnvtestClassChanges(t *testing.T) {
	ctx := context.Background()
	drainRecorded()
	const name = "cache-envtest-class"
	key := types.NamespacedName{Name: name}
	if err := k8sClient.Create(ctx, cacheClass(name, "")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		var c aeiv1.AgentProviderClass
		if k8sClient.Get(ctx, key, &c) == nil {
			c.Finalizers = nil
			_ = k8sClient.Update(ctx, &c)
			_ = k8sClient.Delete(ctx, &c)
		}
	})

	n := 0
	// run creates one run, waits for it to finish, and returns it and what it
	// launched with (ok false: it launched nothing).
	run := func() (aeiv1.AgentRun, classLaunch, bool) {
		t.Helper()
		n++
		runName := fmt.Sprintf("cache-envtest-run-%d", n)
		r := &aeiv1.AgentRun{
			ObjectMeta: metav1.ObjectMeta{Name: runName, Namespace: "default"},
			Spec:       aeiv1.AgentRunSpec{ProviderClassName: name, TimeoutSeconds: 30},
		}
		if err := k8sClient.Create(ctx, r); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = k8sClient.Delete(ctx, r) })
		got := waitForPhase(t, runName, 20*time.Second)
		select {
		case l := <-recordingLaunches:
			if l.run != runName {
				t.Fatalf("launch for %q while waiting for %q", l.run, runName)
			}
			return got, l, true
		case <-time.After(200 * time.Millisecond):
			return got, classLaunch{}, false
		}
	}
	wantLaunch := func(ns string) {
		t.Helper()
		got, l, ok := run()
		if got.Status.Phase != aeiv1.PhaseSucceeded || !ok || l.params["namespace"] != ns {
			t.Fatalf("run %s: phase %q, launched %v with namespace %q; want Succeeded in %q", got.Name, got.Status.Phase, ok, l.params["namespace"], ns)
		}
	}

	wantLaunch("agents")
	updateClass(t, k8sClient, name, func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["namespace"] = "edited" })
	wantLaunch("edited")

	// Deletion held by a finalizer: the class stays readable, but no run uses it.
	updateClass(t, k8sClient, name, func(c *aeiv1.AgentProviderClass) { c.Finalizers = []string{"example.com/hold"} })
	if err := k8sClient.Delete(ctx, &aeiv1.AgentProviderClass{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		t.Fatal(err)
	}
	if got, l, ok := run(); got.Status.Phase != aeiv1.PhaseFailed || ok {
		t.Fatalf("run on a terminating class: phase %q, launched %v (%+v); want Failed, nothing launched", got.Status.Phase, ok, l)
	}

	// Release it, then recreate under the same name.
	updateClass(t, k8sClient, name, func(c *aeiv1.AgentProviderClass) { c.Finalizers = nil })
	recreated := cacheClass(name, "")
	recreated.Spec.Parameters["namespace"] = "recreated"
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := k8sClient.Create(ctx, recreated)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("recreate class: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	wantLaunch("recreated")
}

// Just after a class is recreated under the same name, the API server serves the
// new class while the informer cache still has the old one (terminating) or none
// at all. A run created then must run on the new class, not be failed for what
// only the cache says.
func TestAgentRunConfirmsCachedClassMiss(t *testing.T) {
	gone := cacheClass("cache-run-class", "uid-1")
	now := metav1.Now()
	gone.DeletionTimestamp, gone.Finalizers = &now, []string{"example.com/hold"}
	for _, tc := range []struct {
		name  string
		cache []client.Object
	}{
		{"cache has the old class terminating", []client.Object{gone}},
		{"cache has no class yet", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			drainRecorded()
			recreated := cacheClass("cache-run-class", "uid-2")
			recreated.Spec.Parameters["namespace"] = "recreated"
			api := fake.NewClientBuilder().WithScheme(cacheScheme(t)).WithObjects(recreated).Build()
			c := fake.NewClientBuilder().WithScheme(cacheScheme(t)).WithStatusSubresource(&aeiv1.AgentRun{}).
				WithObjects(tc.cache...).Build()
			h := &runHarness{t: t, c: c, class: "cache-run-class", r: &AgentRunReconciler{
				Client: c, APIReader: api, Scheme: c.Scheme(),
				Plane: control.New(control.Config{Secret: []byte("k")}), inflight: map[types.UID]bool{},
			}}
			req := h.newRun()
			if _, err := h.r.Reconcile(context.Background(), req); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if got := nextRecorded(t); got.params["namespace"] != "recreated" {
				t.Fatalf("run launched in namespace %q, want the recreated class's", got.params["namespace"])
			}
			var run aeiv1.AgentRun
			if err := c.Get(context.Background(), req.NamespacedName, &run); err != nil {
				t.Fatal(err)
			}
			if run.Status.Phase == aeiv1.PhaseFailed {
				t.Fatalf("run failed for a class only the cache was missing: %+v", run.Status.Conditions)
			}
		})
	}
}

// TestAgentRunEnvtestEvictsDeletedClass: with the manager's shared launcher cache
// watching class deletions (as cmd/manager wires it), deleting a class for good
// retires its launcher — evicted and closed — though nothing looks it up again.
func TestAgentRunEnvtestEvictsDeletedClass(t *testing.T) {
	ctx := context.Background()
	drainRecorded()
	const name = "cache-envtest-evict-class"
	class := cacheClass(name, "")
	class.Spec.Parameters["namespace"] = "evict-me"
	if err := k8sClient.Create(ctx, class); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = k8sClient.Delete(ctx, &aeiv1.AgentProviderClass{ObjectMeta: metav1.ObjectMeta{Name: name}})
	})
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "cache-envtest-evict-run", Namespace: "default"},
		Spec:       aeiv1.AgentRunSpec{ProviderClassName: name, TimeoutSeconds: 30},
	}
	if err := k8sClient.Create(ctx, run); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, run) })
	if got := waitForPhase(t, run.Name, 20*time.Second); got.Status.Phase != aeiv1.PhaseSucceeded {
		t.Fatalf("run phase %q, want Succeeded", got.Status.Phase)
	}
	if _, ok := envLaunchers.Cached(name); !ok {
		t.Fatal("the class's launcher is not in the manager's shared cache")
	}

	if err := k8sClient.Delete(ctx, &aeiv1.AgentProviderClass{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, ok := envLaunchers.Cached(name); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("a deleted class's launcher is still cached")
		}
		time.Sleep(50 * time.Millisecond)
	}
	select {
	case closed := <-recordingClosed:
		if closed.params["namespace"] != "evict-me" {
			t.Fatalf("closed a launcher for namespace %q, want the deleted class's", closed.params["namespace"])
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the deleted class's launcher was not closed")
	}
}

// staleRejections are class copies the informer cache can still hold after the
// administrator has corrected the class, each of which would reject a run.
func staleRejections() []struct {
	name, reason string
	edit         func(*aeiv1.AgentProviderClass)
} {
	return []struct {
		name, reason string
		edit         func(*aeiv1.AgentProviderClass)
	}{
		{"provider not registered", "ProviderBuildFailed", func(c *aeiv1.AgentProviderClass) { c.Spec.Provider = "cache-unregistered" }},
		{"isolation not offered", "IsolationNotSatisfied", func(c *aeiv1.AgentProviderClass) {
			c.Spec.DefaultIsolationClass, c.Spec.Capabilities = "gvisor", []string{"ISOLATION:kata"}
		}},
		{"identity not granted", "IdentityNotAuthorized", func(c *aeiv1.AgentProviderClass) { c.Spec.IdentityGrants = nil }},
		{"tenant not listed", "ClassNotPermitted", func(c *aeiv1.AgentProviderClass) { c.Spec.Tenants = nil }},
		{"placement protected", "PlacementNotPermitted", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["namespace"] = "kube-system" }},
	}
}

// A run is failed for good only over a class the API server confirms. When the
// informer cache still holds a copy that rejects the run (a provider name, an
// isolation setting, a grant, a tenant or a placement the administrator has
// already corrected), the run
// is requeued, not failed; once the API server has the same rejecting class, the
// run fails with that reason.
func TestAgentRunConfirmsCachedRejection(t *testing.T) {
	const name = "cache-run-class"
	granted := func() *aeiv1.AgentProviderClass {
		c := cacheClass(name, "uid-1")
		c.Spec.IdentityGrants = []aeiv1.IdentityGrant{{Namespace: "default", Audiences: []string{"agent"}, Subjects: []string{"agent-1"}}}
		return c
	}
	for _, tc := range staleRejections() {
		for _, confirmed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/api confirms %v", tc.name, confirmed), func(t *testing.T) {
				drainRecorded()
				stale := granted()
				tc.edit(stale)
				live := granted()
				if confirmed {
					live = stale.DeepCopy()
				}
				api := fake.NewClientBuilder().WithScheme(cacheScheme(t)).WithObjects(live).Build()
				run := &aeiv1.AgentRun{
					ObjectMeta: metav1.ObjectMeta{Name: "stale-reject", Namespace: "default", UID: "stale-reject-uid"},
					Spec: aeiv1.AgentRunSpec{ProviderClassName: name, TimeoutSeconds: 30,
						Identity: aeiv1.IdentitySpec{Audience: "agent", Subject: "agent-1"}},
				}
				c := fake.NewClientBuilder().WithScheme(cacheScheme(t)).WithStatusSubresource(&aeiv1.AgentRun{}).
					WithObjects(stale, run).Build()
				r := &AgentRunReconciler{Client: c, APIReader: api, Scheme: c.Scheme(),
					Plane: control.New(control.Config{Secret: []byte("k")}), inflight: map[types.UID]bool{}}
				key := types.NamespacedName{Name: run.Name, Namespace: run.Namespace}

				_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
				var got aeiv1.AgentRun
				if gerr := c.Get(context.Background(), key, &got); gerr != nil {
					t.Fatal(gerr)
				}
				cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished")
				if !confirmed {
					if !errors.Is(err, launchercache.ErrClassChanged) || got.Status.Phase == aeiv1.PhaseFailed {
						t.Fatalf("stale cached class: reconcile %v, phase %q, condition %+v; want a requeue, not a failure", err, got.Status.Phase, cond)
					}
					noneRecorded(t)
					return
				}
				if err != nil || got.Status.Phase != aeiv1.PhaseFailed || cond == nil || cond.Reason != tc.reason {
					t.Fatalf("confirmed class: reconcile %v, phase %q, condition %+v; want Failed %s", err, got.Status.Phase, cond, tc.reason)
				}
			})
		}
	}
}

// A reconcile that read the class just before its final delete event was handled
// must not leave a launcher cached for the deleted incarnation: the delete event
// has already been and gone, so nothing else would remove it. The final check
// rejects the run and retires that launcher.
func TestAgentRunDeleteDuringLookupLeavesNothingCached(t *testing.T) {
	const name = "cache-run-class"
	api := fake.NewClientBuilder().WithScheme(cacheScheme(t)).WithObjects(cacheClass(name, "uid-1")).Build()
	launchers := launchercache.New(nil)
	h := newRunHarnessAPI(t, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if cl, ok := obj.(*aeiv1.AgentProviderClass); ok {
				// The class is deleted, and its delete event handled, right
				// after this reconcile copied it from the cache.
				if err := api.Delete(ctx, cl.DeepCopy()); err != nil {
					return err
				}
				launchers.Evict(cl.UID)
			}
			return nil
		},
	}, api)
	h.r.Launchers = launchers
	if _, err := h.r.Reconcile(context.Background(), h.newRun()); !errors.Is(err, launchercache.ErrClassChanged) {
		t.Fatalf("reconcile = %v, want ErrClassChanged", err)
	}
	noneRecorded(t)
	if fp, ok := launchers.Cached(name); ok {
		t.Fatalf("a launcher for deleted class incarnation %s is still cached", fp.UID)
	}
}

// A class lookup the API server cannot answer (overloaded, unreachable) requeues
// the run; only a confirmed absence fails it. Here the cache has not seen the
// class yet, so the lookup falls back to the API server.
func TestAgentRunRetriesUnreadableClass(t *testing.T) {
	const name = "cache-run-class"
	var failures atomic.Int32
	failures.Store(1)
	api := fake.NewClientBuilder().WithScheme(cacheScheme(t)).WithObjects(cacheClass(name, "uid-2")).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if failures.Add(-1) >= 0 {
					return apierrors.NewServiceUnavailable("overloaded")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).Build()
	h := newRunHarnessAPI(t, interceptor.Funcs{}, api)
	if err := h.c.Delete(context.Background(), cacheClass(name, "uid-1")); err != nil {
		t.Fatal(err)
	}
	req := h.newRun()
	if _, err := h.r.Reconcile(context.Background(), req); !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("reconcile with the API server unavailable = %v, want its error returned for a retry", err)
	}
	var run aeiv1.AgentRun
	if err := h.c.Get(context.Background(), req.NamespacedName, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.Phase == aeiv1.PhaseFailed {
		t.Fatalf("run failed over an unreadable class: %+v", run.Status.Conditions)
	}
	noneRecorded(t)
	if _, err := h.r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("retry: %v", err)
	}
	nextRecorded(t)

	// A class the API server confirms is gone still fails the run.
	gone := newRunHarnessAPI(t, interceptor.Funcs{}, fake.NewClientBuilder().WithScheme(cacheScheme(t)).Build())
	if err := gone.c.Delete(context.Background(), cacheClass(name, "uid-1")); err != nil {
		t.Fatal(err)
	}
	req = gone.newRun()
	if _, err := gone.r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if err := gone.c.Get(context.Background(), req.NamespacedName, &run); err != nil {
		t.Fatal(err)
	}
	if cond := apimeta.FindStatusCondition(run.Status.Conditions, "Finished"); run.Status.Phase != aeiv1.PhaseFailed || cond == nil || cond.Reason != "ClassResolutionFailed" {
		t.Fatalf("run on a deleted class: phase %q, condition %+v; want Failed ClassResolutionFailed", run.Status.Phase, cond)
	}
}

// closingRecorder is a recordingLauncher whose Close blocks until release.
type closingRecorder struct {
	recordingLauncher
	closing, release chan struct{}
	closed           atomic.Bool
}

func (l *closingRecorder) Close() error {
	close(l.closing)
	<-l.release
	l.closed.Store(true)
	return nil
}

// A reconcile whose launcher lookup is waiting on another class's launcher being
// closed returns as soon as it is canceled, without failing the run.
func TestAgentRunCancelWhileLauncherRetires(t *testing.T) {
	h := newRunHarness(t, interceptor.Funcs{})
	shared := &closingRecorder{closing: make(chan struct{}), release: make(chan struct{})}
	var built atomic.Int32
	h.r.Launchers = launchercache.New(func(c *aeiv1.AgentProviderClass) (aei.Launcher, error) {
		built.Add(1)
		if shared.closed.Load() {
			return &recordingLauncher{provider: c.Spec.Provider, params: c.Spec.Parameters, out: recordingLaunches}, nil
		}
		return shared, nil
	})
	other := cacheClass("other-class", "other-uid")
	if _, _, err := h.r.Launchers.Get(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	retired := make(chan struct{})
	go func() { defer close(retired); h.r.Launchers.Evict(other.UID) }()
	<-shared.closing
	defer func() { close(shared.release); <-retired }()

	ctx, cancel := context.WithCancel(context.Background())
	req := h.newRun()
	done := make(chan error, 1)
	go func() { _, err := h.r.Reconcile(ctx, req); done <- err }()
	for built.Load() < 2 { // the reconcile's lookup was handed the closing launcher
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled reconcile = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled reconcile kept waiting for another class's launcher to close")
	}
	var run aeiv1.AgentRun
	if err := h.c.Get(context.Background(), req.NamespacedName, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.Phase == aeiv1.PhaseFailed {
		t.Fatalf("a canceled lookup failed the run: %+v", run.Status.Conditions)
	}
}

// leasedLauncher records whether the plane called Launch after it was closed.
type leasedLauncher struct {
	closed, launched, usedAfterClose atomic.Bool
}

// Placement: this stand-in creates no workload on a cluster.
func (*leasedLauncher) Placement(aei.RunSpec) aei.Placement { return aei.Placement{OffCluster: true} }

func (l *leasedLauncher) Close() error { l.closed.Store(true); return nil }
func (l *leasedLauncher) Launch(_ context.Context, s aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	if l.closed.Load() {
		l.usedAfterClose.Store(true)
	}
	l.launched.Store(true)
	return aei.Handle{Provider: "leased", Ref: s.ID}, nil
}

// heldMint is a credential authority whose Mint waits for release.
type heldMint struct{ entered, release chan struct{} }

func (m *heldMint) Mint(control.Claims) (string, error) {
	close(m.entered)
	<-m.release
	return "token", nil
}
func (*heldMint) Verify(string) (control.Claims, bool) { return control.Claims{}, false }

// An AgentRun whose launcher is retired after its start check passed (the class
// edited while its credential is minted) still launches on an open launcher; the
// launcher is closed once the run has let go of it.
func TestAgentRunKeepsLauncherOpenThroughLaunch(t *testing.T) {
	h := newRunHarness(t, interceptor.Funcs{})
	built := make(chan *leasedLauncher, 4)
	cache := launchercache.New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) {
		l := &leasedLauncher{}
		built <- l
		return l, nil
	})
	mint := &heldMint{make(chan struct{}), make(chan struct{})}
	unblock := sync.OnceFunc(func() { close(mint.release) })
	defer unblock()
	h.r.Launchers = cache
	h.r.Plane = control.New(control.Config{Authority: mint})

	ctx := context.Background()
	if _, err := h.r.Reconcile(ctx, h.newRun()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	l := <-built
	fp, _ := cache.Cached(h.class)
	select {
	case <-mint.entered: // the start check has passed
	case <-time.After(5 * time.Second):
		t.Fatal("the run's credential was never minted")
	}
	var class aeiv1.AgentProviderClass
	if err := h.c.Get(ctx, types.NamespacedName{Name: h.class}, &class); err != nil {
		t.Fatal(err)
	}
	class.Spec.Parameters["serviceAccount"] = "edited"
	if err := h.c.Update(ctx, &class); err != nil {
		t.Fatal(err)
	}
	_, efp, err := cache.Get(ctx, &class)
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Recheck(ctx, h.c, h.class, efp); err != nil {
		t.Fatal(err)
	}
	if got, _ := cache.Cached(h.class); got == fp {
		t.Fatal("the edit did not retire the run's launcher")
	}
	time.Sleep(50 * time.Millisecond) // give an eager Close the chance to run
	unblock()

	deadline := time.Now().Add(5 * time.Second)
	for !l.launched.Load() || !l.closed.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("launched=%v closed=%v; want the run launched, then its launcher closed", l.launched.Load(), l.closed.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if l.usedAfterClose.Load() {
		t.Fatal("the plane called Launch on a launcher the cache had already closed")
	}
}

// heldWarmer is a warming provider whose Warm returns when gate closes.
type heldWarmer struct {
	leasedLauncher
	entered, gate chan struct{}
}

func (w *heldWarmer) Warm(context.Context, aei.RunSpec) error {
	close(w.entered)
	<-w.gate
	if w.closed.Load() {
		w.usedAfterClose.Store(true)
	}
	return nil
}

// The warmer holds its launcher open until Warm returns: a class edit confirmed
// meanwhile retires the launcher, which is closed only after the warm is done.
func TestAgentAppKeepsLauncherOpenThroughWarm(t *testing.T) {
	_, r, req := warmHarness(t, interceptor.Funcs{})
	w := &heldWarmer{entered: make(chan struct{}), gate: make(chan struct{})}
	r.Launchers = launchercache.New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return w, nil })
	ctx := context.Background()
	done := make(chan error, 1)
	go func() { _, err := r.Reconcile(ctx, req); done <- err }()
	select {
	case <-w.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Warm was never called")
	}
	r.Launchers.Evict("uid-1") // the class is deleted while the warm is in progress
	time.Sleep(50 * time.Millisecond)
	if w.closed.Load() {
		t.Fatal("the launcher was closed while Warm was still running")
	}
	close(w.gate)
	if err := <-done; err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !w.closed.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the retired launcher was never closed after Warm returned")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if w.usedAfterClose.Load() {
		t.Fatal("Warm ran on a closed launcher")
	}
}
