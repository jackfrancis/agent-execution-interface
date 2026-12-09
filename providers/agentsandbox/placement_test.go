package agentsandbox

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestPlacementMatchesDispatch: Placement reports the namespace and ServiceAccount
// Dispatch actually uses, for a literal namespace and for an "{app}" template.
func TestPlacementMatchesDispatch(t *testing.T) {
	for _, tc := range []struct{ param, sa, app string }{
		{"aei-runtime", "", "pyfer"},
		{"{app}-runtime", "runner", "pyfer"},
	} {
		l := testLauncher()
		l.kube = fake.NewSimpleClientset()
		l.opts.Namespace, l.opts.ServiceAccount = tc.param, tc.sa
		spec := aei.RunSpec{ID: "run-1", App: tc.app, AppNamespace: "team"}
		p := l.Placement(spec)
		h, err := l.Dispatch(context.Background(), spec, aei.Credential{Value: "tok"})
		if err != nil {
			t.Fatalf("%+v: dispatch: %v", tc, err)
		}
		if p.Namespace != h.Namespace || p.Namespace == "" {
			t.Fatalf("%+v: Placement namespace %q, Dispatch used %q", tc, p.Namespace, h.Namespace)
		}
		sb, err := l.client.Resource(sandboxGVR).Namespace(h.Namespace).Get(context.Background(), h.Ref, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		got, _, _ := unstructured.NestedString(sb.Object, "spec", "podTemplate", "spec", "serviceAccountName")
		if got != p.ServiceAccount {
			t.Fatalf("%+v: Placement ServiceAccount %q, Sandbox runs as %q", tc, p.ServiceAccount, got)
		}
	}
}
