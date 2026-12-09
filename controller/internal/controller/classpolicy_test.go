package controller

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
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
		return aei.Placement{}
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
		launchers: launchercache.New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return l, nil }),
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
		"aei-system param":      {params: map[string]string{"namespace": "aei-system"}},
		"kube-system param":     {params: map[string]string{"namespace": "kube-system"}},
		"controller SA param":   {params: map[string]string{"serviceAccount": "aei-controller"}},
		"resolved kube-public":  {place: func(aei.RunSpec) aei.Placement { return aei.Placement{Namespace: "kube-public"} }},
		"resolved named SA":     {place: func(aei.RunSpec) aei.Placement { return aei.Placement{Namespace: "aei-jobs", ServiceAccount: "admin"} }},
		"literal opt-in misses": {params: map[string]string{"namespace": "kube-system"}},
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

// warmingPlacer is a Warmer that also reports where it places the app's actor.
type warmingPlacer struct {
	fakeWarmer
	ns string
}

func (w *warmingPlacer) Placement(aei.RunSpec) aei.Placement { return aei.Placement{Namespace: w.ns} }

// TestAgentAppWarmFollowsClassPolicy: warming materializes the app's image, so an
// app the class does not list, or a class that would place it in a protected
// namespace, is not warmed; a listed app on an ordinary placement is.
func TestAgentAppWarmFollowsClassPolicy(t *testing.T) {
	for name, tc := range map[string]struct {
		tenants []aeiv1.ClassTenant
		ns      string
		warm    bool
	}{
		"unlisted app":        {tenants: []aeiv1.ClassTenant{{Namespace: "default", App: "other"}}, ns: "aei-actors"},
		"protected namespace": {tenants: []aeiv1.ClassTenant{{Namespace: "default", App: "gofer"}}, ns: "kube-system"},
		"listed app":          {tenants: []aeiv1.ClassTenant{{Namespace: "default", App: "gofer"}}, ns: "aei-actors", warm: true},
	} {
		t.Run(name, func(t *testing.T) {
			scheme := warmScheme(t)
			app := &aeiv1.AgentApp{
				ObjectMeta: metav1.ObjectMeta{Name: "gofer", Namespace: "default"},
				Spec:       aeiv1.AgentAppSpec{ProviderClassName: "durable", Image: "reg/gofer@sha256:abc"},
			}
			class := &aeiv1.AgentProviderClass{
				ObjectMeta: metav1.ObjectMeta{Name: "durable"},
				Spec:       aeiv1.AgentProviderClassSpec{Provider: "agent-substrate", Tenants: tc.tenants},
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(app, class).Build()
			w := &warmingPlacer{ns: tc.ns}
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
				t.Error("a refused warm should retry, as the class may later list the app")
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
