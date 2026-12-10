package k8sjob

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/providers/internal/runtimespec"
)

// TestDispatchPerAppPlacementSeparatesTenants: under a per-app ({app}) placement
// policy, two tenants' apps with the same name run in different runtime namespaces,
// each owned by its tenant, and an app-less run lands in the pool.
func TestDispatchPerAppPlacementSeparatesTenants(t *testing.T) {
	ctx := context.Background()
	kube := tenantKube()
	l := New(kube, Options{Namespace: "{app}-runtime", Image: "img:1", ControlURL: "http://cp/aei/v1alpha1"})
	seen := map[string]bool{}
	for _, spec := range []aei.RunSpec{
		{ID: "run-a", AppNamespace: "team-a", AppNamespaceUID: "uid-team-a", App: "gofer"},
		{ID: "run-b", AppNamespace: "team-b", AppNamespaceUID: "uid-team-b", App: "gofer"},
		{ID: "run-pool"},
	} {
		h, err := l.Dispatch(ctx, spec, aei.Credential{Value: "tok"})
		if err != nil {
			t.Fatalf("dispatch %s: %v", spec.ID, err)
		}
		want, _ := runtimespec.Namespace("{app}-runtime", spec)
		if h.Namespace != want || seen[h.Namespace] {
			t.Fatalf("run %s placed in %q (seen before: %v), want its own %q", spec.ID, h.Namespace, seen[h.Namespace], want)
		}
		seen[h.Namespace] = true
		if _, err := kube.BatchV1().Jobs(h.Namespace).Get(ctx, h.Ref, metav1.GetOptions{}); err != nil {
			t.Errorf("job for %s not in %q: %v", spec.ID, h.Namespace, err)
		}
		ns, err := kube.CoreV1().Namespaces().Get(ctx, h.Namespace, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if spec.App == "" {
			if h.Namespace != runtimespec.PoolNamespace || ns.Labels[runtimespec.RuntimeOwnerLabel] != runtimespec.OwnerKindPool {
				t.Errorf("app-less run in %q labelled %v, want the pool", h.Namespace, ns.Labels)
			}
		} else if ns.Annotations[runtimespec.RuntimeOriginNamespace] != spec.AppNamespace || ns.Annotations[runtimespec.RuntimeOriginApp] != spec.App {
			t.Errorf("namespace %q owner annotations = %v, want %s/%s", h.Namespace, ns.Annotations, spec.AppNamespace, spec.App)
		}
	}
}

// TestDispatchRefusesUnownedRuntimeNamespace: a run whose runtime namespace already
// exists without its owner's marks fails, and no Job is created there.
func TestDispatchRefusesUnownedRuntimeNamespace(t *testing.T) {
	ctx := context.Background()
	spec := aei.RunSpec{ID: "run-a", AppNamespace: "team-a", AppNamespaceUID: "uid-team-a", App: "gofer"}
	name, _ := runtimespec.Namespace("{app}-runtime", spec)
	kube := tenantKube(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})
	l := New(kube, Options{Namespace: "{app}-runtime", Image: "img:1", ControlURL: "http://cp/aei/v1alpha1"})
	if _, err := l.Dispatch(ctx, spec, aei.Credential{Value: "tok"}); err == nil || !strings.Contains(err.Error(), "no AEI runtime owner") {
		t.Fatalf("dispatch = %v, want a refusal", err)
	}
	if jobs, _ := kube.BatchV1().Jobs(name).List(ctx, metav1.ListOptions{}); len(jobs.Items) != 0 {
		t.Errorf("job created in a refused namespace: %v", jobs.Items)
	}
}

// tenantKube is a fake cluster with tenant namespaces team-a, team-b and team-c,
// each with a UID, and objs.
func tenantKube(objs ...runtime.Object) *fake.Clientset {
	for _, n := range []string{"team-a", "team-b", "team-c"} {
		objs = append(objs, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: n, UID: types.UID("uid-" + n)}})
	}
	return fake.NewSimpleClientset(objs...)
}
