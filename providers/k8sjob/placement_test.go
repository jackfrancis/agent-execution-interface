package k8sjob

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestPlacementMatchesDispatch: Placement reports the namespace and ServiceAccount
// Dispatch actually uses, for a literal namespace and for an "{app}" template, so
// the controller can refuse a placement before anything is created.
func TestPlacementMatchesDispatch(t *testing.T) {
	for _, tc := range []struct{ param, sa, app string }{
		{"aei-jobs", "", "pyfer"},
		{"{app}-runtime", "runner", "pyfer"},
		{"{app}-runtime", "", ""}, // a declarative run has no app
	} {
		l := New(fake.NewSimpleClientset(), Options{Namespace: tc.param, ServiceAccount: tc.sa, Image: "img:1"})
		spec := aei.RunSpec{ID: "run-1", App: tc.app, AppNamespace: "team"}
		p := l.Placement(spec)
		h, err := l.Dispatch(context.Background(), spec, aei.Credential{Value: "tok"})
		if err != nil {
			t.Fatalf("%+v: dispatch: %v", tc, err)
		}
		if p.Namespace != h.Namespace || p.Namespace == "" {
			t.Fatalf("%+v: Placement namespace %q, Dispatch used %q", tc, p.Namespace, h.Namespace)
		}
		job, err := l.client.BatchV1().Jobs(h.Namespace).Get(context.Background(), h.Ref, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := job.Spec.Template.Spec.ServiceAccountName; got != p.ServiceAccount {
			t.Fatalf("%+v: Placement ServiceAccount %q, Job runs as %q", tc, p.ServiceAccount, got)
		}
	}
}
