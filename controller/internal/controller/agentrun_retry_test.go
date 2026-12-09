package controller

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/go-logr/logr/funcr"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/control"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

func TestRejectedAgentRunRetriesFailedStatusWrite(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "retry-grant-class"},
		Spec:       aeiv1.AgentProviderClassSpec{Provider: "envtest-stub", Tenants: []aeiv1.ClassTenant{{Namespace: "default"}}},
	}
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "retry-grant-run", Namespace: "default", UID: types.UID("retry-grant-uid")},
		Spec: aeiv1.AgentRunSpec{
			ProviderClassName: class.Name,
			Identity:          aeiv1.IdentitySpec{Audience: "ungranted-agent"},
		},
	}
	transient := errors.New("transient status write")
	var reconciler *AgentRunReconciler
	statusWrites := 0
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&aeiv1.AgentRun{}).
		WithObjects(class, run).WithInterceptorFuncs(interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if name == "status" && obj.GetUID() == run.UID {
				statusWrites++
				if !reconciler.inflight[run.UID] {
					t.Fatal("run UID was released before the terminal status write")
				}
				if statusWrites == 1 {
					return transient
				}
			}
			return c.SubResource(name).Update(ctx, obj, opts...)
		},
	}).Build()
	reconciler = &AgentRunReconciler{
		Client: c, Scheme: scheme, Plane: control.New(control.Config{Secret: []byte("test-key")}),
		inflight: map[types.UID]bool{}, launchers: map[string]aei.Launcher{},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: run.Name, Namespace: run.Namespace}}
	if _, err := reconciler.Reconcile(context.Background(), req); !errors.Is(err, transient) {
		t.Fatalf("first reconcile = %v, want transient status-write error", err)
	}
	if reconciler.inflight[run.UID] {
		t.Fatal("failed status write left the run claimed")
	}
	if _, err := reconciler.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("retry reconcile: %v", err)
	}
	var got aeiv1.AgentRun
	if err := c.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatal(err)
	}
	if statusWrites != 2 || got.Status.Phase != aeiv1.PhaseFailed {
		t.Fatalf("status writes = %d, phase = %q; want two writes and Failed", statusWrites, got.Status.Phase)
	}
}

func TestDeclarativeMalformedGrantHidesDetails(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	grant := aeiv1.IdentityGrant{Namespace: "default", Audiences: []string{"hello-agent"}, Subjects: []string{""}}
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "malformed-class"},
		Spec:       aeiv1.AgentProviderClassSpec{Provider: "envtest-stub", Tenants: []aeiv1.ClassTenant{{Namespace: "default"}}, IdentityGrants: []aeiv1.IdentityGrant{grant, grant}},
	}
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "malformed-run", Namespace: "default", UID: types.UID("malformed-uid")},
		Spec:       aeiv1.AgentRunSpec{ProviderClassName: class.Name, Identity: aeiv1.IdentitySpec{Audience: "hello-agent"}},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&aeiv1.AgentRun{}).WithObjects(class, run).Build()
	reconciler := &AgentRunReconciler{
		Client: c, Scheme: scheme, Plane: control.New(control.Config{Secret: []byte("test-key")}),
		inflight: map[types.UID]bool{}, launchers: map[string]aei.Launcher{},
	}
	var logged strings.Builder
	ctx := log.IntoContext(context.Background(), funcr.New(func(prefix, args string) { logged.WriteString(prefix + args) }, funcr.Options{}))
	key := types.NamespacedName{Name: run.Name, Namespace: run.Namespace}
	if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	var got aeiv1.AgentRun
	if err := c.Get(ctx, key, &got); err != nil {
		t.Fatal(err)
	}
	cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished")
	if cond == nil || cond.Message != "identity not authorized" {
		t.Fatalf("malformed grant leaked into run status: %+v", cond)
	}
	for _, want := range []string{"malformed-class", "default", "duplicate"} {
		if !strings.Contains(logged.String(), want) {
			t.Fatalf("operator log %q does not include %q", logged.String(), want)
		}
	}
}

func TestDeclarativeMissingGrantHidesDefaultClass(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "internal-default-class", Annotations: map[string]string{aeiv1.IsDefaultClassAnnotation: "true"},
		},
		Spec: aeiv1.AgentProviderClassSpec{Provider: "envtest-stub", Tenants: []aeiv1.ClassTenant{{Namespace: "default"}}},
	}
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "no-grant-run", Namespace: "default", UID: types.UID("no-grant-uid")},
		Spec:       aeiv1.AgentRunSpec{Identity: aeiv1.IdentitySpec{Audience: "hello-agent"}},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&aeiv1.AgentRun{}).WithObjects(class, run).Build()
	reconciler := &AgentRunReconciler{
		Client: c, Scheme: scheme, Plane: control.New(control.Config{Secret: []byte("test-key")}),
		inflight: map[types.UID]bool{}, launchers: map[string]aei.Launcher{},
	}
	key := types.NamespacedName{Name: run.Name, Namespace: run.Namespace}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	var got aeiv1.AgentRun
	if err := c.Get(context.Background(), key, &got); err != nil {
		t.Fatal(err)
	}
	cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished")
	if cond == nil || cond.Reason != "IdentityNotAuthorized" || strings.Contains(cond.Message, class.Name) {
		t.Fatalf("missing grant leaked the default class: %+v", cond)
	}
}
