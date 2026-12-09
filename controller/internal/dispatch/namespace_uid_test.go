package dispatch

import (
	"net/http"
	"net/http/httptest"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jackfrancis/agent-execution-interface/control"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

// TestDispatchCarriesNamespaceUID: a run carries the UID its caller's namespace had
// when the dispatch was authorized, so a provider placing runs per app can tell that
// namespace from one created later under the same name. Without a namespace reader
// (or when the read fails) the run carries none, and such providers refuse it.
func TestDispatchCarriesNamespaceUID(t *testing.T) {
	for _, tc := range []struct {
		name       string
		withReader bool
		withNS     bool
		want       string
	}{
		{"read", true, true, "uid-team"},
		{"no reader", false, true, ""},
		{"read fails", true, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := clientgoscheme.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			if err := aeiv1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			className := "uid-" + map[bool]string{true: "r", false: "n"}[tc.withReader] + map[bool]string{true: "ns", false: "x"}[tc.withNS]
			objs := []runtime.Object{
				&aeiv1.AgentApp{
					ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team"},
					Spec: aeiv1.AgentAppSpec{
						ProviderClassName: className,
						Dispatchers:       []string{"pyfer"},
						Identity:          aeiv1.AgentAppIdentity{Audience: "pyfer-agent"},
					},
				},
				&aeiv1.AgentProviderClass{
					ObjectMeta: metav1.ObjectMeta{Name: className},
					Spec: aeiv1.AgentProviderClassSpec{
						Provider:       "test-isolation",
						Capabilities:   []string{"ASYNC"},
						IdentityGrants: []aeiv1.IdentityGrant{{Namespace: "team", App: "pyfer", Audiences: []string{"pyfer-agent"}, Subjects: []string{""}}},
					},
				},
			}
			if tc.withNS {
				objs = append(objs, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team", UID: types.UID("uid-team")}})
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(objs...).Build()
			plane := control.New(control.Config{Secret: []byte("k")})
			h := NewHandler(plane, echoAuth{namespace: "team"}, c)
			if tc.withReader {
				h.SetNamespaceReader(c)
			}
			mux := http.NewServeMux()
			plane.RegisterRoutes(mux)
			h.RegisterRoutes(mux)
			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)

			resp := do(t, http.MethodPost, srv.URL+"/aei/v1alpha1/dispatch", "pyfer", dispatchRequest{App: "pyfer", TaskRef: "item://1", TimeoutSeconds: 30})
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusAccepted {
				t.Fatalf("status = %d, want 202", resp.StatusCode)
			}
			spec := <-isolationLauncher.specs
			if spec.AppNamespace != "team" || spec.AppNamespaceUID != tc.want {
				t.Errorf("RunSpec namespace = %q, UID %q; want team, %q", spec.AppNamespace, spec.AppNamespaceUID, tc.want)
			}
		})
	}
}
