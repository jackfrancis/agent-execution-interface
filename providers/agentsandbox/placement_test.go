package agentsandbox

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
// policy, two tenants' apps with the same name get Sandboxes in different runtime
// namespaces, and a run is refused in a namespace another tenant owns.
func TestDispatchPerAppPlacementSeparatesTenants(t *testing.T) {
	ctx := context.Background()
	l := testLauncher()
	l.opts.Namespace = "{app}-runtime"
	kube := tenantKube()
	l.kube = kube
	a := aei.RunSpec{ID: "run-a", AppNamespace: "team-a", AppNamespaceUID: "uid-team-a", App: "gofer"}
	b := aei.RunSpec{ID: "run-b", AppNamespace: "team-b", AppNamespaceUID: "uid-team-b", App: "gofer"}
	ha, err := l.Dispatch(ctx, a, aei.Credential{Value: "tok"})
	if err != nil {
		t.Fatalf("dispatch a: %v", err)
	}
	hb, err := l.Dispatch(ctx, b, aei.Credential{Value: "tok"})
	if err != nil {
		t.Fatalf("dispatch b: %v", err)
	}
	if ha.Namespace == hb.Namespace {
		t.Fatalf("both tenants' runs placed in %q", ha.Namespace)
	}
	for _, h := range []aei.Handle{ha, hb} {
		if _, err := l.client.Resource(sandboxGVR).Namespace(h.Namespace).Get(ctx, h.Ref, metav1.GetOptions{}); err != nil {
			t.Errorf("sandbox %s not in %q: %v", h.Ref, h.Namespace, err)
		}
	}

	// A namespace squatted by another tenant, under the name team-c's app maps to.
	c := aei.RunSpec{ID: "run-c", AppNamespace: "team-c", AppNamespaceUID: "uid-team-c", App: "gofer"}
	squat, _ := runtimespec.Namespace("{app}-runtime", c)
	_, err = kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:        squat,
		Labels:      map[string]string{runtimespec.RuntimeOwnerLabel: runtimespec.OwnerKindApp},
		Annotations: map[string]string{runtimespec.RuntimeOriginNamespace: "team-a", runtimespec.RuntimeOriginApp: "gofer"},
	}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Dispatch(ctx, c, aei.Credential{Value: "tok"}); err == nil || !strings.Contains(err.Error(), `in namespace "team-a"`) {
		t.Fatalf("dispatch into another tenant's namespace = %v, want a refusal", err)
	}
	if list, _ := l.client.Resource(sandboxGVR).Namespace(squat).List(ctx, metav1.ListOptions{}); len(list.Items) != 0 {
		t.Errorf("sandbox created in a refused namespace")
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
