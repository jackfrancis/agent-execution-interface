package dispatch

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/control"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

// originLauncher is a provider that binds its runs to their origin namespace, as
// per-app runtime placement does.
type originLauncher struct{ specCapture }

func (*originLauncher) BindsOrigin(spec aei.RunSpec) bool { return spec.App != "" }

var boundLauncher = &originLauncher{specCapture{specs: make(chan aei.RunSpec, 8)}}

func init() {
	aei.Register("test-origin", func(aei.Config) (aei.Launcher, error) { return boundLauncher, nil })
}

// countingReader counts reads, so a test can tell that dispatch never made one.
type countingReader struct {
	client.Reader
	reads int
}

func (c *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.reads++
	if c.Reader == nil {
		return errors.New("unavailable")
	}
	return c.Reader.Get(ctx, key, obj, opts...)
}

func uidScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func pyferApp(class string, dispatchers ...string) *aeiv1.AgentApp {
	return &aeiv1.AgentApp{
		ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team"},
		Spec: aeiv1.AgentAppSpec{
			ProviderClassName: class,
			Dispatchers:       dispatchers,
			Identity:          aeiv1.AgentAppIdentity{Audience: "pyfer-agent"},
		},
	}
}

func uidClass(name, provider string) *aeiv1.AgentProviderClass {
	return &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: aeiv1.AgentProviderClassSpec{
			Provider:       provider,
			Capabilities:   []string{"ASYNC"},
			IdentityGrants: []aeiv1.IdentityGrant{{Namespace: "team", App: "pyfer", Audiences: []string{"pyfer-agent"}, Subjects: []string{""}}},
		},
	}
}

// dispatchWith posts one dispatch as caller "pyfer" in namespace "team", resolving
// apps and classes through cached and reading live through live (nil: no reader).
func dispatchWith(t *testing.T, cached client.Client, live client.Reader) int {
	t.Helper()
	plane := control.New(control.Config{Secret: []byte("k")})
	h := NewHandler(plane, echoAuth{namespace: "team"}, cached)
	if live != nil {
		h.SetLiveReader(live)
	}
	mux := http.NewServeMux()
	plane.RegisterRoutes(mux)
	h.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	resp := do(t, http.MethodPost, srv.URL+"/aei/v1alpha1/dispatch", "pyfer", dispatchRequest{App: "pyfer", TaskRef: "item://1", TimeoutSeconds: 30})
	defer resp.Body.Close()
	return resp.StatusCode
}

func noRun(t *testing.T, ch chan aei.RunSpec) {
	t.Helper()
	select {
	case spec := <-ch:
		t.Fatalf("dispatched run %+v", spec)
	default:
	}
}

// TestDispatchPinsOrigin: a run whose provider binds it to its origin namespace
// carries that namespace's UID, read live, and is admitted against the AgentApp read
// live after it, never the cached registration, which after the namespace is
// deleted and created again may still be the old tenant's.
func TestDispatchPinsOrigin(t *testing.T) {
	scheme := uidScheme(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team", UID: types.UID("uid-team")}}
	class := uidClass("bound", "test-origin")
	cached := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pyferApp("bound", "pyfer"), class).Build()

	t.Run("carries the live UID", func(t *testing.T) {
		live := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, pyferApp("bound", "pyfer")).Build()
		if code := dispatchWith(t, cached, live); code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202", code)
		}
		if spec := <-boundLauncher.specs; spec.AppNamespace != "team" || spec.AppNamespaceUID != "uid-team" {
			t.Errorf("RunSpec namespace = %q, UID %q; want team, uid-team", spec.AppNamespace, spec.AppNamespaceUID)
		}
	})

	for _, tc := range []struct {
		name string
		live client.Reader
		want int
	}{
		// The namespace was recreated: the cache still holds the old tenant's app,
		// which lists pyfer, but the live registration does not.
		{"stale cached app", fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, pyferApp("bound", "someone-else")).Build(), http.StatusForbidden},
		{"app gone", fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns).Build(), http.StatusNotFound},
		{"app moved class", fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, pyferApp("other", "pyfer")).Build(), http.StatusServiceUnavailable},
		{"namespace unreadable", &countingReader{}, http.StatusServiceUnavailable},
		{"no reader", nil, http.StatusInternalServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if code := dispatchWith(t, cached, tc.live); code != tc.want {
				t.Errorf("status = %d, want %d", code, tc.want)
			}
			noRun(t, boundLauncher.specs)
		})
	}
}

// TestDispatchSkipsOriginReads: a run whose provider does not bind it to its origin
// (a literal namespace, the substrate) makes no live read and carries no UID, so it
// never waits on, or fails with, the API server.
func TestDispatchSkipsOriginReads(t *testing.T) {
	scheme := uidScheme(t)
	cached := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pyferApp("unbound", "pyfer"), uidClass("unbound", "test-isolation")).Build()
	live := &countingReader{}
	if code := dispatchWith(t, cached, live); code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", code)
	}
	if spec := <-isolationLauncher.specs; spec.AppNamespaceUID != "" {
		t.Errorf("RunSpec UID = %q, want none", spec.AppNamespaceUID)
	}
	if live.reads != 0 {
		t.Errorf("made %d live reads, want none", live.reads)
	}
}
