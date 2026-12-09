package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

func (l *recordingLauncher) Warm(_ context.Context, spec aei.RunSpec) error {
	l.out <- classLaunch{provider: l.provider, params: l.params, run: spec.App}
	return nil
}

var (
	recordingBuilds   atomic.Int64
	recordingLaunches = make(chan classLaunch, 1024)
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
	drainRecorded()
	class := cacheClass("cache-run-class", "uid-1")
	c := fake.NewClientBuilder().WithScheme(cacheScheme(t)).WithStatusSubresource(&aeiv1.AgentRun{}).
		WithObjects(class).WithInterceptorFuncs(funcs).Build()
	return &runHarness{t: t, c: c, class: class.Name, r: &AgentRunReconciler{
		Client: c, Scheme: c.Scheme(), Plane: control.New(control.Config{Secret: []byte("k"), MaxQueued: 512}),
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
	for range dispatched.Load() {
		got := nextRecorded(t)
		if _, ok := valid.Load(got.params["namespace"]); !ok {
			t.Fatalf("a run launched with namespace %q the class never had", got.params["namespace"])
		}
	}
}

// --- AgentApp warmer ---

func warmHarness(t *testing.T, funcs interceptor.Funcs) (client.Client, *AgentAppReconciler, ctrl.Request) {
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
	r := &AgentAppReconciler{Client: c, Scheme: c.Scheme()}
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

// TestAgentRunEnvtestPicksUpClassEdit drives the manager-run reconciler against a
// real API server: an edit to the class reaches new runs, and so does a delete and
// recreate, with no manager restart.
func TestAgentRunEnvtestPicksUpClassEdit(t *testing.T) {
	ctx := context.Background()
	drainRecorded()
	class := cacheClass("cache-envtest-class", "")
	if err := k8sClient.Create(ctx, class); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = k8sClient.Delete(ctx, &aeiv1.AgentProviderClass{ObjectMeta: metav1.ObjectMeta{Name: class.Name}})
	})

	n := 0
	// runUntil creates runs until one launches with namespace want: the manager's
	// cache sees an edit shortly after it is written, never only after a restart.
	runUntil := func(want string) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			n++
			name := fmt.Sprintf("cache-envtest-run-%d", n)
			run := &aeiv1.AgentRun{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
				Spec:       aeiv1.AgentRunSpec{ProviderClassName: class.Name, TimeoutSeconds: 30},
			}
			if err := k8sClient.Create(ctx, run); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = k8sClient.Delete(ctx, run) })
			waitForPhase(t, name, 20*time.Second)
			for {
				select {
				case got := <-recordingLaunches:
					if got.run == name && got.params["namespace"] == want {
						return
					}
					continue
				case <-time.After(200 * time.Millisecond):
				}
				break
			}
		}
		t.Fatalf("no run launched with namespace %q", want)
	}

	runUntil("agents")
	updateClass(t, k8sClient, class.Name, func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["namespace"] = "edited" })
	runUntil("edited")

	if err := k8sClient.Delete(ctx, &aeiv1.AgentProviderClass{ObjectMeta: metav1.ObjectMeta{Name: class.Name}}); err != nil {
		t.Fatal(err)
	}
	recreated := cacheClass(class.Name, "")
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
	runUntil("recreated")
}
