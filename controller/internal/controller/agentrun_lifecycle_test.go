package controller

import (
	"context"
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
	"github.com/jackfrancis/agent-execution-interface/controller/internal/admission"
)

// lifecycleStub is a provider that completes immediately and declares lc.
type lifecycleStub struct {
	stubLauncher
	lc aei.Lifecycle
}

func (l lifecycleStub) Lifecycle() aei.Lifecycle { return l.lc }

func init() {
	aei.Register("envtest-durable", func(aei.Config) (aei.Launcher, error) {
		return lifecycleStub{lc: aei.Lifecycle{Durable: true, Multiplexed: true, PersistsState: true}}, nil
	})
	aei.Register("envtest-perrun", func(aei.Config) (aei.Launcher, error) { return lifecycleStub{}, nil })
	aei.Register("envtest-stuck", func(aei.Config) (aei.Launcher, error) { return stuckLifecycle{}, nil })
}

// stuckLifecycle is a provider whose Lifecycle never returns.
type stuckLifecycle struct{ stubLauncher }

func (stuckLifecycle) Lifecycle() aei.Lifecycle { select {} }

// TestAgentRunRequeuesWhenLifecycleUnknown: a provider whose lifecycle cannot be
// read in time leaves a constrained run undispatched and unfailed; the reconcile
// returns an error so it is retried, and releases the run for that retry.
func TestAgentRunRequeuesWhenLifecycleUnknown(t *testing.T) {
	defer func(d time.Duration) { admission.LookupTimeout = d }(admission.LookupTimeout)
	admission.LookupTimeout = 50 * time.Millisecond

	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "stuck-lifecycle-class"},
		Spec:       aeiv1.AgentProviderClassSpec{Provider: "envtest-stuck", Tenants: []aeiv1.ClassTenant{{Namespace: "default"}}},
	}
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "stuck-lifecycle-run", Namespace: "default", UID: types.UID("stuck-lifecycle-uid")},
		Spec: aeiv1.AgentRunSpec{
			ProviderClassName: class.Name, TimeoutSeconds: 30,
			Requirements: aeiv1.Requirements{RuntimeLifecycle: "perRun"},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&aeiv1.AgentRun{}).WithObjects(class, run).Build()
	r := &AgentRunReconciler{
		Client: c, Scheme: scheme, Plane: control.New(control.Config{Secret: []byte("test-key")}),
		inflight: map[types.UID]bool{},
	}
	key := types.NamespacedName{Name: run.Name, Namespace: run.Namespace}
	for i := 0; i < 2; i++ {
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err == nil {
			t.Fatalf("reconcile %d returned no error for an unknown lifecycle; the run would not be retried", i)
		}
		if r.inflight[run.UID] {
			t.Fatalf("reconcile %d left the run claimed", i)
		}
		var got aeiv1.AgentRun
		if err := c.Get(context.Background(), key, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Phase != "" || len(got.Status.Conditions) != 0 {
			t.Fatalf("reconcile %d: phase = %q, conditions = %+v; want the run untouched", i, got.Status.Phase, got.Status.Conditions)
		}
	}
}

// reconcileOnce runs one reconcile of run, bound to a class on provider, against a
// fake API server, and returns the run as stored afterwards.
func reconcileOnce(t *testing.T, provider string, caps []string, req aeiv1.Requirements) aeiv1.AgentRun {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "lifecycle-class"},
		Spec:       aeiv1.AgentProviderClassSpec{Provider: provider, Capabilities: caps, Tenants: []aeiv1.ClassTenant{{Namespace: "default"}}},
	}
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "lifecycle-run", Namespace: "default", UID: types.UID("lifecycle-uid")},
		Spec:       aeiv1.AgentRunSpec{ProviderClassName: class.Name, Requirements: req, TimeoutSeconds: 30},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&aeiv1.AgentRun{}).WithObjects(class, run).Build()
	r := &AgentRunReconciler{
		Client: c, Scheme: scheme, Plane: control.New(control.Config{Secret: []byte("test-key")}),
		inflight: map[types.UID]bool{},
	}
	key := types.NamespacedName{Name: run.Name, Namespace: run.Namespace}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var got aeiv1.AgentRun
	if err := c.Get(context.Background(), key, &got); err != nil {
		t.Fatal(err)
	}
	return got
}

// TestAgentRunLifecycleRequirements: a run's runtimeLifecycle and statePersistence
// requirements are matched against what the class's provider declares before
// anything is dispatched.
func TestAgentRunLifecycleRequirements(t *testing.T) {
	for _, tc := range []struct {
		name       string
		provider   string
		caps       []string
		req        aeiv1.Requirements
		wantReason string // "" means dispatched
	}{
		{"perRun on durable is rejected", "envtest-durable", nil, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, "RuntimeLifecycleNotSatisfied"},
		{"no persistence on durable is rejected", "envtest-durable", nil, aeiv1.Requirements{StatePersistence: "none"}, "StatePersistenceNotSatisfied"},
		{"perRun on undeclared is rejected", "envtest-stub", nil, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, "RuntimeLifecycleNotSatisfied"},
		{"perRun on DURABLE-labelled per-run is rejected", "envtest-perrun", []string{"DURABLE"}, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, "RuntimeLifecycleNotSatisfied"},
		{"unknown lifecycle is rejected", "envtest-perrun", nil, aeiv1.Requirements{RuntimeLifecycle: "durable"}, "InvalidRequirements"},
		{"perRun on per-run is dispatched", "envtest-perrun", nil, aeiv1.Requirements{RuntimeLifecycle: "perRun", StatePersistence: "none"}, ""},
		{"any on durable is dispatched", "envtest-durable", nil, aeiv1.Requirements{RuntimeLifecycle: "any"}, ""},
		{"empty on durable is dispatched", "envtest-durable", nil, aeiv1.Requirements{}, ""},
		{"empty on undeclared is dispatched", "envtest-stub", nil, aeiv1.Requirements{}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := reconcileOnce(t, tc.provider, tc.caps, tc.req)
			if tc.wantReason == "" {
				if got.Status.Phase != aeiv1.PhaseRunning || apimeta.FindStatusCondition(got.Status.Conditions, "Dispatched") == nil {
					t.Fatalf("phase = %q, conditions = %+v; want Running and Dispatched", got.Status.Phase, got.Status.Conditions)
				}
				return
			}
			if got.Status.Phase != aeiv1.PhaseFailed {
				t.Fatalf("phase = %q, want Failed", got.Status.Phase)
			}
			if apimeta.FindStatusCondition(got.Status.Conditions, "Dispatched") != nil {
				t.Fatal("run was dispatched despite an unsatisfiable requirement")
			}
			cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished")
			if cond == nil || cond.Reason != tc.wantReason {
				t.Fatalf("Finished condition = %+v, want reason %s", cond, tc.wantReason)
			}
		})
	}
}

// TestAgentRunFailsPerRunOnDurableClass drives the same rejection through the
// real API server: the CRD accepts the requirement, and the reconciler fails the
// run instead of dispatching it to a durable provider.
func TestAgentRunFailsPerRunOnDurableClass(t *testing.T) {
	ctx := context.Background()
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "durable-class"},
		Spec:       aeiv1.AgentProviderClassSpec{Provider: "envtest-durable", Tenants: []aeiv1.ClassTenant{{Namespace: "default"}}},
	}
	if err := k8sClient.Create(ctx, class); err != nil {
		t.Fatalf("create class: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, class) })

	for _, tc := range []struct {
		name      string
		req       aeiv1.Requirements
		wantPhase aeiv1.AgentRunPhase
	}{
		{"run-perrun-durable", aeiv1.Requirements{RuntimeLifecycle: "perRun"}, aeiv1.PhaseFailed},
		{"run-any-durable", aeiv1.Requirements{RuntimeLifecycle: "any"}, aeiv1.PhaseSucceeded},
	} {
		run := &aeiv1.AgentRun{
			ObjectMeta: metav1.ObjectMeta{Name: tc.name, Namespace: "default"},
			Spec:       aeiv1.AgentRunSpec{ProviderClassName: class.Name, Requirements: tc.req, TimeoutSeconds: 30},
		}
		if err := k8sClient.Create(ctx, run); err != nil {
			t.Fatalf("create run: %v", err)
		}
		t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), run) })
		got := waitForPhase(t, tc.name, 20*time.Second)
		if got.Status.Phase != tc.wantPhase {
			t.Fatalf("%s phase = %q, want %q", tc.name, got.Status.Phase, tc.wantPhase)
		}
		if tc.wantPhase == aeiv1.PhaseFailed {
			cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished")
			if cond == nil || cond.Reason != "RuntimeLifecycleNotSatisfied" {
				t.Fatalf("%s condition = %+v, want RuntimeLifecycleNotSatisfied", tc.name, cond)
			}
		}
	}
}

// TestRequirementsSchemaRejectsUnknownValues: the CRD schema refuses a lifecycle
// or persistence value it does not define, before the reconciler sees it.
func TestRequirementsSchemaRejectsUnknownValues(t *testing.T) {
	for i, req := range []aeiv1.Requirements{{RuntimeLifecycle: "durable"}, {StatePersistence: "snapshot"}} {
		run := &aeiv1.AgentRun{
			ObjectMeta: metav1.ObjectMeta{Name: "run-bad-requirement-" + string(rune('a'+i)), Namespace: "default"},
			Spec:       aeiv1.AgentRunSpec{ProviderClassName: "none", Requirements: req},
		}
		if err := k8sClient.Create(context.Background(), run); err == nil {
			_ = k8sClient.Delete(context.Background(), run)
			t.Fatalf("API server accepted requirements %+v", req)
		}
	}
}
