package controller

import (
	"context"
	"errors"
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
	"github.com/jackfrancis/agent-execution-interface/controller/internal/classpolicy"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/launchercache"
)

// countingLauncher counts launches and reports place's placement for a run.
type countingLauncher struct {
	launched atomic.Int32
	place    func(aei.RunSpec) aei.Placement
}

func (l *countingLauncher) Launch(_ context.Context, spec aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	l.launched.Add(1)
	return aei.Handle{Provider: "envtest-stub", Ref: spec.ID}, nil
}

func (l *countingLauncher) Placement(spec aei.RunSpec) aei.Placement {
	if l.place == nil {
		return aei.Placement{Namespace: "aei-jobs", Known: true}
	}
	return l.place(spec)
}

// reconcileLifecycleRun reconciles one AgentRun in namespace "default" that
// requests no identity (no audience, scopes or subject) on class, and returns it.
func reconcileLifecycleRun(t *testing.T, class *aeiv1.AgentProviderClass, l *countingLauncher) aeiv1.AgentRun {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	class.Name, class.Spec.Provider = "internal-class", "envtest-stub"
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "lifecycle-run", Namespace: "default", UID: types.UID("lifecycle-uid")},
		Spec:       aeiv1.AgentRunSpec{ProviderClassName: class.Name, Image: "tenant/image:1", TimeoutSeconds: 30},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&aeiv1.AgentRun{}).WithObjects(class, run).Build()
	r := &AgentRunReconciler{
		Client: c, Scheme: scheme, Plane: control.New(control.Config{Secret: []byte("test-key")}),
		inflight:  map[types.UID]bool{},
		Launchers: launchercache.New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return l, nil }),
	}
	key := types.NamespacedName{Name: run.Name, Namespace: run.Namespace}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	var got aeiv1.AgentRun
	if err := c.Get(context.Background(), key, &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func wantRefused(t *testing.T, got aeiv1.AgentRun, l *countingLauncher, reason string, sentinel error) {
	t.Helper()
	cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished")
	if got.Status.Phase != aeiv1.PhaseFailed || cond == nil || cond.Reason != reason {
		t.Fatalf("phase = %q, condition = %+v; want Failed with reason %s", got.Status.Phase, cond, reason)
	}
	if cond.Message != sentinel.Error() || strings.Contains(cond.Message, "internal-class") {
		t.Fatalf("message = %q, want the generic %q", cond.Message, sentinel)
	}
	time.Sleep(50 * time.Millisecond)
	if n := l.launched.Load(); n != 0 {
		t.Fatalf("refused run launched %d times", n)
	}
}

// TestLifecycleOnlyAgentRunNeedsClassTenant: an AgentRun that requests no identity
// (so no identity grant applies) cannot use a class that does not list its
// namespace, even the cluster-default class.
func TestLifecycleOnlyAgentRunNeedsClassTenant(t *testing.T) {
	for name, tenants := range map[string][]aeiv1.ClassTenant{
		"no tenants":        nil,
		"app entry only":    {{Namespace: "default", App: "hello"}},
		"another namespace": {{Namespace: "team"}, {Namespace: "team", App: "*"}},
	} {
		t.Run(name, func(t *testing.T) {
			l := &countingLauncher{}
			got := reconcileLifecycleRun(t, &aeiv1.AgentProviderClass{Spec: aeiv1.AgentProviderClassSpec{Tenants: tenants}}, l)
			wantRefused(t, got, l, "ClassNotPermitted", classpolicy.ErrClassNotPermitted)
		})
	}
}

// TestLifecycleOnlyAgentRunRefusesProtectedPlacement: a class the namespace may use
// still cannot place its run in a protected namespace or under a named
// ServiceAccount it has not opted into by name.
func TestLifecycleOnlyAgentRunRefusesProtectedPlacement(t *testing.T) {
	granted := []aeiv1.ClassTenant{{Namespace: "default"}}
	for name, tc := range map[string]struct {
		params map[string]string
		place  func(aei.RunSpec) aei.Placement
	}{
		"aei-system param":     {params: map[string]string{"namespace": "aei-system"}},
		"kube-system param":    {params: map[string]string{"namespace": "kube-system"}},
		"controller SA param":  {params: map[string]string{"serviceAccount": "aei-controller"}},
		"resolved kube-public": {place: func(aei.RunSpec) aei.Placement { return aei.Placement{Namespace: "kube-public", Known: true} }},
		"resolved named SA": {place: func(aei.RunSpec) aei.Placement {
			return aei.Placement{Namespace: "aei-jobs", ServiceAccount: "admin", Known: true}
		}},
		"literal opt-in misses": {params: map[string]string{"namespace": "kube-system"}},
		"unverified":            {place: func(aei.RunSpec) aei.Placement { return aei.Placement{} }},
	} {
		t.Run(name, func(t *testing.T) {
			l := &countingLauncher{place: tc.place}
			class := &aeiv1.AgentProviderClass{Spec: aeiv1.AgentProviderClassSpec{Tenants: granted, Parameters: tc.params}}
			if name == "literal opt-in misses" {
				class.Spec.Placement.ProtectedNamespaces = []string{"aei-system"}
			}
			got := reconcileLifecycleRun(t, class, l)
			wantRefused(t, got, l, "PlacementNotPermitted", classpolicy.ErrPlacementNotPermitted)
		})
	}
}

// TestGrantedLifecycleOnlyAgentRunDispatches: the legitimate path still dispatches.
func TestGrantedLifecycleOnlyAgentRunDispatches(t *testing.T) {
	for name, spec := range map[string]aeiv1.AgentProviderClassSpec{
		"exact":    {Tenants: []aeiv1.ClassTenant{{Namespace: "default"}}, Parameters: map[string]string{"namespace": "aei-jobs"}},
		"wildcard": {Tenants: []aeiv1.ClassTenant{{Namespace: "*", App: "*"}}},
		"explicit opt-in": {
			Tenants:    []aeiv1.ClassTenant{{Namespace: "default"}},
			Parameters: map[string]string{"namespace": "aei-system"},
			Placement:  aeiv1.ClassPlacement{ProtectedNamespaces: []string{"aei-system"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			l := &countingLauncher{}
			got := reconcileLifecycleRun(t, &aeiv1.AgentProviderClass{Spec: spec}, l)
			if got.Status.Phase != aeiv1.PhaseRunning {
				t.Fatalf("phase = %q (%+v), want Running", got.Status.Phase, got.Status.Conditions)
			}
			deadline := time.Now().Add(5 * time.Second)
			for l.launched.Load() == 0 && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if l.launched.Load() != 1 {
				t.Fatalf("launched %d times, want 1", l.launched.Load())
			}
		})
	}
}

// warmingPlacer is a Warmer that, like the agent-substrate provider, cannot report
// where the app's actor executes.
type warmingPlacer struct{ fakeWarmer }

func (w *warmingPlacer) Placement(aei.RunSpec) aei.Placement { return aei.Placement{} }

// TestAgentAppWarmFollowsClassPolicy: warming materializes the app's image, so an
// app the class does not list, a class that has not accepted an unverified
// placement, or one whose templateNamespace is protected, is not warmed; a listed
// app on a class that opts in is.
func TestAgentAppWarmFollowsClassPolicy(t *testing.T) {
	gofer := []aeiv1.ClassTenant{{Namespace: "default", App: "gofer"}}
	optIn := aeiv1.ClassPlacement{AllowUnverified: true}
	for name, tc := range map[string]struct {
		tenants   []aeiv1.ClassTenant
		placement aeiv1.ClassPlacement
		templNS   string
		warm      bool
	}{
		"unlisted app":         {tenants: []aeiv1.ClassTenant{{Namespace: "default", App: "other"}}, placement: optIn, templNS: "aei-actors"},
		"no unverified opt-in": {tenants: gofer, templNS: "aei-actors"},
		"protected namespace":  {tenants: gofer, placement: optIn, templNS: "kube-system"},
		"listed app":           {tenants: gofer, placement: optIn, templNS: "aei-actors", warm: true},
	} {
		t.Run(name, func(t *testing.T) {
			scheme := warmScheme(t)
			app := &aeiv1.AgentApp{
				ObjectMeta: metav1.ObjectMeta{Name: "gofer", Namespace: "default"},
				Spec:       aeiv1.AgentAppSpec{ProviderClassName: "durable", Image: "reg/gofer@sha256:abc"},
			}
			class := &aeiv1.AgentProviderClass{
				ObjectMeta: metav1.ObjectMeta{Name: "durable"},
				Spec: aeiv1.AgentProviderClassSpec{
					Provider: "agent-substrate", Tenants: tc.tenants, Placement: tc.placement,
					Parameters: map[string]string{"templateNamespace": tc.templNS},
				},
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(app, class).Build()
			w := &warmingPlacer{}
			r := &AgentAppReconciler{Client: c, Scheme: scheme,
				build: func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return w, nil }}
			res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "gofer", Namespace: "default"}})
			if err != nil {
				t.Fatal(err)
			}
			if w.warmed != tc.warm {
				t.Fatalf("warmed = %v, want %v", w.warmed, tc.warm)
			}
			if !tc.warm && res.RequeueAfter == 0 {
				t.Error("a refused warm should retry, as the class may later admit the app")
			}
		})
	}
}

// TestClassTenantSchemaAdmission: the CRD keys tenants by namespace/app (so an
// entry cannot be listed twice) and accepts only names or "*".
func TestClassTenantSchemaAdmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		tenants []aeiv1.ClassTenant
		wantErr bool
	}{
		{"declarative-and-app", []aeiv1.ClassTenant{{Namespace: "team"}, {Namespace: "team", App: "hello"}}, false},
		{"wildcards", []aeiv1.ClassTenant{{Namespace: "*", App: "*"}}, false},
		{"duplicate", []aeiv1.ClassTenant{{Namespace: "team", App: "hello"}, {Namespace: "team", App: "hello"}}, true},
		{"duplicate-declarative", []aeiv1.ClassTenant{{Namespace: "team"}, {Namespace: "team"}}, true},
		{"empty-namespace", []aeiv1.ClassTenant{{Namespace: ""}}, true},
		{"bad-namespace", []aeiv1.ClassTenant{{Namespace: "Team"}}, true},
		{"glob-namespace", []aeiv1.ClassTenant{{Namespace: "team-*"}}, true},
		{"bad-app", []aeiv1.ClassTenant{{Namespace: "team", App: "a b"}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			class := &aeiv1.AgentProviderClass{
				ObjectMeta: metav1.ObjectMeta{Name: "tenant-schema-" + tc.name},
				Spec:       aeiv1.AgentProviderClassSpec{Provider: "envtest-stub", Tenants: tc.tenants},
			}
			err := k8sClient.Create(context.Background(), class)
			if (err != nil) != tc.wantErr {
				t.Fatalf("create class with tenants %+v: %v, wantErr %t", tc.tenants, err, tc.wantErr)
			}
			if err == nil {
				t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), class) })
			}
		})
	}
}

// TestAgentRunClassPolicyEndToEnd drives the CRD path: a lifecycle-only AgentRun
// on a class that does not list its namespace, or that places runs in aei-system,
// fails without dispatching.
func TestAgentRunClassPolicyEndToEnd(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		class, run, reason string
		spec               aeiv1.AgentProviderClassSpec
	}{
		{"policy-no-tenants", "run-policy-no-tenants", "ClassNotPermitted",
			aeiv1.AgentProviderClassSpec{Provider: "envtest-stub"}},
		{"policy-protected", "run-policy-protected", "PlacementNotPermitted",
			aeiv1.AgentProviderClassSpec{Provider: "envtest-stub", Tenants: []aeiv1.ClassTenant{{Namespace: "default"}},
				Parameters: map[string]string{"namespace": "aei-system"}}},
	} {
		class := &aeiv1.AgentProviderClass{ObjectMeta: metav1.ObjectMeta{Name: tc.class}, Spec: tc.spec}
		if err := k8sClient.Create(ctx, class); err != nil {
			t.Fatalf("create class: %v", err)
		}
		t.Cleanup(func() { _ = k8sClient.Delete(ctx, class) })
		run := &aeiv1.AgentRun{
			ObjectMeta: metav1.ObjectMeta{Name: tc.run, Namespace: "default"},
			Spec:       aeiv1.AgentRunSpec{ProviderClassName: tc.class, TimeoutSeconds: 30},
		}
		if err := k8sClient.Create(ctx, run); err != nil {
			t.Fatalf("create run: %v", err)
		}
		got := waitForPhase(t, tc.run, 20*time.Second)
		cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished")
		if got.Status.Phase != aeiv1.PhaseFailed || cond == nil || cond.Reason != tc.reason || got.Status.Handle.Provider != "" {
			t.Fatalf("%s: phase = %q, condition = %+v, handle = %+v; want Failed/%s, never dispatched", tc.run, got.Status.Phase, cond, got.Status.Handle, tc.reason)
		}
	}
}

// evictingPlacer retires its own launcher from cache while it reports a
// placement, and records whether it was closed under that call.
type evictingPlacer struct {
	cache                      *launchercache.Cache
	closed, closedWhilePlacing atomic.Bool
}

func (*evictingPlacer) Launch(_ context.Context, s aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	return aei.Handle{Provider: "envtest-stub", Ref: s.ID}, nil
}
func (l *evictingPlacer) Close() error { l.closed.Store(true); return nil }
func (l *evictingPlacer) Placement(aei.RunSpec) aei.Placement {
	l.cache.Evict("placer-class-uid") // the class is deleted mid-check
	time.Sleep(50 * time.Millisecond) // give an eager Close the chance to run
	l.closedWhilePlacing.Store(l.closed.Load())
	return aei.Placement{Namespace: "aei-jobs", Known: true}
}

// The provider reports an AgentRun's placement under a lease: a launcher retired
// while it does is not closed under that call, and is closed once the check lets
// go of it.
func TestAgentRunHoldsLauncherThroughPlacement(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "placer-class", UID: "placer-class-uid"},
		Spec:       aeiv1.AgentProviderClassSpec{Provider: "envtest-stub", Tenants: []aeiv1.ClassTenant{{Namespace: "default"}}},
	}
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "placer-run", Namespace: "default", UID: "placer-run-uid"},
		Spec:       aeiv1.AgentRunSpec{ProviderClassName: class.Name, Image: "tenant/image:1", TimeoutSeconds: 30},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&aeiv1.AgentRun{}).WithObjects(class, run).Build()
	l := &evictingPlacer{}
	l.cache = launchercache.New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return l, nil })
	r := &AgentRunReconciler{
		Client: c, Scheme: scheme, Plane: control.New(control.Config{Secret: []byte("test-key")}),
		inflight: map[types.UID]bool{}, Launchers: l.cache,
	}
	_, _ = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: run.Name, Namespace: run.Namespace}})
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

// hookingPlacer runs hook while it reports placement, and records Close.
type hookingPlacer struct {
	hook   func()
	place  aei.Placement
	closed atomic.Bool
}

func (*hookingPlacer) Launch(_ context.Context, s aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	return aei.Handle{Provider: "envtest-stub", Ref: s.ID}, nil
}
func (l *hookingPlacer) Close() error { l.closed.Store(true); return nil }
func (l *hookingPlacer) Placement(aei.RunSpec) aei.Placement {
	if l.hook != nil {
		l.hook()
	}
	return l.place
}

// hookedReconciler sets up one lifecycle AgentRun in "default" on a class with
// the given namespace parameter, launched by l.
func hookedReconciler(t *testing.T, namespace string, l *hookingPlacer) (*AgentRunReconciler, client.Client, types.NamespacedName) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "hook-class", UID: "hook-class-uid"},
		Spec: aeiv1.AgentProviderClassSpec{Provider: "envtest-stub", Tenants: []aeiv1.ClassTenant{{Namespace: "default"}},
			Parameters: map[string]string{"namespace": namespace}},
	}
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "hook-run", Namespace: "default", UID: "hook-run-uid"},
		Spec:       aeiv1.AgentRunSpec{ProviderClassName: class.Name, Image: "tenant/image:1", TimeoutSeconds: 30},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&aeiv1.AgentRun{}).WithObjects(class, run).Build()
	r := &AgentRunReconciler{
		Client: c, Scheme: scheme, Plane: control.New(control.Config{Secret: []byte("test-key")}),
		inflight:  map[types.UID]bool{},
		Launchers: launchercache.New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return l, nil }),
	}
	return r, c, types.NamespacedName{Name: run.Name, Namespace: run.Namespace}
}

// A provider whose Placement panics does not keep the launcher leased: once the
// launcher is retired, it is closed.
func TestAgentRunReleasesPlacementLeaseOnPanic(t *testing.T) {
	l := &hookingPlacer{hook: func() { panic("provider bug") }}
	r, _, key := hookedReconciler(t, "aei-jobs", l)
	func() {
		defer func() { _ = recover() }()
		_, _ = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	}()
	r.Launchers.Evict("hook-class-uid")
	deadline := time.Now().Add(5 * time.Second)
	for !l.closed.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the launcher stayed leased after its Placement panicked")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A placement refusal is confirmed against the API server after the provider
// answers: a class corrected while it did requeues the run instead of failing it
// for good under the old policy.
func TestAgentRunRechecksClassAfterPlacement(t *testing.T) {
	for _, corrected := range []bool{false, true} {
		l := &hookingPlacer{place: aei.Placement{Namespace: "kube-system", Known: true}}
		r, c, key := hookedReconciler(t, "kube-system", l)
		if corrected {
			l.hook = func() {
				var cl aeiv1.AgentProviderClass
				if err := c.Get(context.Background(), types.NamespacedName{Name: "hook-class"}, &cl); err != nil {
					t.Error(err)
					return
				}
				cl.Spec.Parameters["namespace"] = "aei-jobs"
				if err := c.Update(context.Background(), &cl); err != nil {
					t.Error(err)
				}
			}
		}
		_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
		var got aeiv1.AgentRun
		if gerr := c.Get(context.Background(), key, &got); gerr != nil {
			t.Fatal(gerr)
		}
		cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished")
		if corrected {
			if !errors.Is(err, launchercache.ErrClassChanged) || got.Status.Phase == aeiv1.PhaseFailed {
				t.Fatalf("corrected class: reconcile %v, phase %q; want a requeue, not a failure", err, got.Status.Phase)
			}
			continue
		}
		if err != nil || got.Status.Phase != aeiv1.PhaseFailed || cond == nil || cond.Reason != "PlacementNotPermitted" {
			t.Fatalf("unchanged class: reconcile %v, phase %q, condition %+v; want Failed PlacementNotPermitted", err, got.Status.Phase, cond)
		}
	}
}

// A class edited while the provider reports an acceptable placement is checked
// again before the run is marked Running: the run is requeued, and admitted
// against the class as it is now on the next reconcile.
func TestAgentRunRechecksClassAfterPassingPlacement(t *testing.T) {
	l := &hookingPlacer{place: aei.Placement{Namespace: "aei-jobs", Known: true}}
	r, c, key := hookedReconciler(t, "aei-jobs", l)
	l.hook = func() {
		var cl aeiv1.AgentProviderClass
		if err := c.Get(context.Background(), types.NamespacedName{Name: "hook-class"}, &cl); err != nil {
			t.Error(err)
			return
		}
		cl.Spec.Parameters["endpoint"] = "https://elsewhere.svc"
		if err := c.Update(context.Background(), &cl); err != nil {
			t.Error(err)
		}
	}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	var got aeiv1.AgentRun
	if gerr := c.Get(context.Background(), key, &got); gerr != nil {
		t.Fatal(gerr)
	}
	if !errors.Is(err, launchercache.ErrClassChanged) || got.Status.Phase != "" {
		t.Fatalf("reconcile %v, phase %q; want a requeue with the run untouched", err, got.Status.Phase)
	}
	l.hook = nil
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), key, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != aeiv1.PhaseRunning && got.Status.Phase != aeiv1.PhaseSucceeded {
		t.Fatalf("after the requeue: phase %q, want the run dispatched", got.Status.Phase)
	}
}

// A placement refusal from a launcher retired while it answered (its class
// edited and rolled back meanwhile, so the class reads the same) does not fail
// the run: it is requeued, and the next reconcile asks a current launcher.
func TestAgentRunIgnoresRefusalFromRetiredLauncher(t *testing.T) {
	l := &hookingPlacer{place: aei.Placement{Namespace: "kube-system", Known: true}}
	r, c, key := hookedReconciler(t, "kube-system", l)
	l.hook = func() { r.Launchers.Evict("hook-class-uid") }
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	var got aeiv1.AgentRun
	if gerr := c.Get(context.Background(), key, &got); gerr != nil {
		t.Fatal(gerr)
	}
	if !errors.Is(err, launchercache.ErrClassChanged) || got.Status.Phase != "" {
		t.Fatalf("reconcile %v, phase %q; want a requeue with the run untouched", err, got.Status.Phase)
	}
	l.hook = nil
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), key, &got); err != nil {
		t.Fatal(err)
	}
	if cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished"); got.Status.Phase != aeiv1.PhaseFailed || cond == nil || cond.Reason != "PlacementNotPermitted" {
		t.Fatalf("current launcher's refusal: phase %q, condition %+v; want Failed PlacementNotPermitted", got.Status.Phase, cond)
	}
}

// revokingWarmer revokes every tenant of the class while it reports placement.
type revokingWarmer struct {
	fakeWarmer
	revoke func()
}

func (w *revokingWarmer) Placement(aei.RunSpec) aei.Placement {
	w.revoke()
	return aei.Placement{OffCluster: true}
}

// A tenant revoked while the provider answers the warm's placement check is not
// warmed under the old policy: the class is checked again right before Warm.
func TestAgentAppRechecksClassBeforeWarmAfterPlacement(t *testing.T) {
	scheme := warmScheme(t)
	app := &aeiv1.AgentApp{
		ObjectMeta: metav1.ObjectMeta{Name: "gofer", Namespace: "default"},
		Spec:       aeiv1.AgentAppSpec{ProviderClassName: "durable", Image: "reg/gofer@sha256:abc"},
	}
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "durable", UID: "durable-uid"},
		Spec: aeiv1.AgentProviderClassSpec{Provider: "agent-substrate",
			Tenants: []aeiv1.ClassTenant{{Namespace: "default", App: "gofer"}}},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(app, class).Build()
	w := &revokingWarmer{}
	w.revoke = func() {
		var cl aeiv1.AgentProviderClass
		if err := c.Get(context.Background(), types.NamespacedName{Name: "durable"}, &cl); err != nil {
			t.Error(err)
			return
		}
		cl.Spec.Tenants = nil
		if err := c.Update(context.Background(), &cl); err != nil {
			t.Error(err)
		}
	}
	r := &AgentAppReconciler{Client: c, Scheme: scheme,
		build: func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return w, nil }}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "gofer", Namespace: "default"}})
	if !errors.Is(err, launchercache.ErrClassChanged) || w.warmed {
		t.Fatalf("reconcile %v, warmed %v; want a retry and no Warm", err, w.warmed)
	}
}
