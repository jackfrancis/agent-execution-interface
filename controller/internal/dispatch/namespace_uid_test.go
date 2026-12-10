package dispatch

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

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

// boundLauncher captures runs of "test-origin", a provider that binds every app
// run to its origin namespace, as per-app runtime placement does. "test-param"
// binds them only when its namespace parameter has {app}, like k8s-job.
var boundLauncher = &specCapture{specs: make(chan aei.RunSpec, 8)}

func init() {
	aei.Register("test-origin", func(aei.Config) (aei.Launcher, error) { return boundLauncher, nil })
	aei.RegisterOriginBinder("test-origin", func(_ aei.Config, spec aei.RunSpec) bool { return spec.App != "" })
	aei.Register("test-param", func(aei.Config) (aei.Launcher, error) { return isolationLauncher, nil })
	aei.RegisterOriginBinder("test-param", func(cfg aei.Config, spec aei.RunSpec) bool {
		return spec.App != "" && strings.Contains(cfg.Param("namespace"), "{app}")
	})
}

// replacedNamespace serves namespace "team" with UID uid-team on the first read and
// uid-new after: the namespace is deleted and created again mid-dispatch.
type replacedNamespace struct {
	client.Reader
	nsReads int
}

func (r *replacedNamespace) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.Reader.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if ns, ok := obj.(*corev1.Namespace); ok {
		if r.nsReads++; r.nsReads > 1 {
			ns.UID = "uid-new"
		}
	}
	return nil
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
			Tenants:        []aeiv1.ClassTenant{{Namespace: "team", App: "pyfer"}},
			IdentityGrants: []aeiv1.IdentityGrant{{Namespace: "team", App: "pyfer", Audiences: []string{"pyfer-agent"}, Subjects: []string{""}}},
		},
	}
}

// fixedAuth authenticates every bearer as ServiceAccount "pyfer" in namespace
// "team", with the given credential details.
type fixedAuth Caller

func (f fixedAuth) Authenticate(context.Context, string) (Caller, error) {
	c := Caller(f)
	c.Namespace, c.ServiceAccount = "team", "pyfer"
	return c, nil
}

// reviewed is a TokenReview caller whose ServiceAccount has UID uid-sa.
var reviewed = fixedAuth{ServiceAccountUID: "uid-sa"}

// dispatchPinned posts one dispatch, resolving apps and classes through cached and
// reading live through live (nil: no reader). It returns the status and body.
func dispatchPinned(t *testing.T, auth Authenticator, cached client.Client, live client.Reader) (int, string) {
	t.Helper()
	plane := control.New(control.Config{Secret: []byte("k")})
	h := NewHandler(plane, auth, cached)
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
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func noRun(t *testing.T, chans ...chan aei.RunSpec) {
	t.Helper()
	for _, ch := range chans {
		select {
		case spec := <-ch:
			t.Fatalf("dispatched run %+v", spec)
		default:
		}
	}
}

// TestDispatchPinsOrigin: a run whose provider binds it to its origin namespace
// carries that namespace's UID, read live; the caller's credential must be that
// namespace's; and the run is admitted against the AgentApp read live after it,
// never the cached registration, which after the namespace is deleted and created
// again may still be the old tenant's.
func TestDispatchPinsOrigin(t *testing.T) {
	scheme := uidScheme(t)
	created := metav1.NewTime(time.Unix(1_000_000, 0))
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team", UID: types.UID("uid-team"), CreationTimestamp: created}}
	sa := func(uid string) *corev1.ServiceAccount {
		return &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team", UID: types.UID(uid)}}
	}
	liveWith := func(objs ...client.Object) client.Reader {
		return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	}
	cached := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pyferApp("bound", "pyfer"), uidClass("bound", "test-origin")).Build()

	t.Run("carries the live UID", func(t *testing.T) {
		if code, body := dispatchPinned(t, reviewed, cached, liveWith(ns, sa("uid-sa"), pyferApp("bound", "pyfer"))); code != http.StatusAccepted {
			t.Fatalf("status = %d %q, want 202", code, body)
		}
		if spec := <-boundLauncher.specs; spec.AppNamespace != "team" || spec.AppNamespaceUID != "uid-team" {
			t.Errorf("RunSpec namespace = %q, UID %q; want team, uid-team", spec.AppNamespace, spec.AppNamespaceUID)
		}
	})

	for _, tc := range []struct {
		name   string
		auth   Authenticator
		cached client.Client
		live   client.Reader
		want   int
		body   string
	}{
		// The namespace was recreated: the cache still holds the old tenant's app,
		// which lists pyfer, but the live registration does not.
		{"stale cached app", reviewed, cached, liveWith(ns, sa("uid-sa"), pyferApp("bound", "someone-else")), http.StatusForbidden, "caller not authorized for app"},
		{"app gone", reviewed, cached, liveWith(ns, sa("uid-sa")), http.StatusNotFound, "unknown app"},
		{"app moved class", reviewed, cached, liveWith(ns, sa("uid-sa"), pyferApp("other", "pyfer")), http.StatusServiceUnavailable, "changed"},
		// The cache still routes the app to a class that does not bind it, but the
		// cluster has one that does, so the live reads still run and catch it.
		{"stale route to an unbound class", reviewed,
			fake.NewClientBuilder().WithScheme(scheme).WithObjects(pyferApp("literal", "pyfer"), uidClass("literal", "test-isolation"), uidClass("bound", "test-origin")).Build(),
			liveWith(ns, sa("uid-sa"), pyferApp("bound", "pyfer")), http.StatusServiceUnavailable, "changed"},
		// The caller's token was reviewed for a ServiceAccount of an earlier namespace.
		{"caller's account recreated", reviewed, cached, liveWith(ns, sa("uid-other"), pyferApp("bound", "pyfer")), http.StatusForbidden, "not this namespace's"},
		{"caller's account gone", reviewed, cached, liveWith(ns, pyferApp("bound", "pyfer")), http.StatusForbidden, "not this namespace's"},
		// An offline SVID names the namespace and account, not their UIDs: refused,
		// as is any credential not bound to its ServiceAccount's UID.
		{"credential not bound to an account UID", fixedAuth{}, cached, liveWith(ns, pyferApp("bound", "pyfer")), http.StatusForbidden, "not bound to its ServiceAccount's UID"},
		// The namespace is replaced after the caller and app were read.
		{"namespace replaced during dispatch", reviewed, cached, &replacedNamespace{Reader: liveWith(ns, sa("uid-sa"), pyferApp("bound", "pyfer"))}, http.StatusServiceUnavailable, "changed during dispatch"},
		{"namespace unreadable", reviewed, cached, &countingReader{}, http.StatusServiceUnavailable, "namespace"},
		{"no reader", reviewed, cached, nil, http.StatusInternalServerError, "namespace"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if code, body := dispatchPinned(t, tc.auth, tc.cached, tc.live); code != tc.want || !strings.Contains(body, tc.body) {
				t.Errorf("status = %d %q, want %d %q", code, body, tc.want, tc.body)
			}
			noRun(t, boundLauncher.specs, isolationLauncher.specs)
		})
	}
}

// TestDispatchSkipsOriginReads: where no provider class binds runs to their origin
// (literal namespaces, the substrate), dispatch makes no live read and the run
// carries no UID, so it never waits on, or fails with, the API server.
func TestDispatchSkipsOriginReads(t *testing.T) {
	scheme := uidScheme(t)
	cached := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pyferApp("unbound", "pyfer"), uidClass("unbound", "test-isolation")).Build()
	live := &countingReader{}
	if code, body := dispatchPinned(t, fixedAuth{}, cached, live); code != http.StatusAccepted {
		t.Fatalf("status = %d %q, want 202", code, body)
	}
	if spec := <-isolationLauncher.specs; spec.AppNamespaceUID != "" {
		t.Errorf("RunSpec UID = %q, want none", spec.AppNamespaceUID)
	}
	if live.reads != 0 {
		t.Errorf("made %d live reads, want none", live.reads)
	}
}

// TestDispatchJudgesClassesAsTheyAreNow: whether dispatch must pin is decided from
// each class's current configuration, never a launcher built earlier, so a class
// edited to place runs per app makes the next dispatch go through the live reads.
func TestDispatchJudgesClassesAsTheyAreNow(t *testing.T) {
	scheme := uidScheme(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team", UID: types.UID("uid-team")}}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team", UID: types.UID("uid-sa")}}
	other := uidClass("other", "test-param")
	other.Spec.Parameters = map[string]string{"namespace": "shared"}
	cached := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pyferApp("unbound", "pyfer"), uidClass("unbound", "test-isolation"), other).Build()
	live := &countingReader{Reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, sa, pyferApp("unbound", "pyfer")).Build()}

	plane := control.New(control.Config{Secret: []byte("k")})
	h := NewHandler(plane, reviewed, cached)
	h.SetLiveReader(live)
	mux := http.NewServeMux()
	plane.RegisterRoutes(mux)
	h.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	post := func() *http.Response {
		return do(t, http.MethodPost, srv.URL+"/aei/v1alpha1/dispatch", "pyfer", dispatchRequest{App: "pyfer", TaskRef: "item://1", TimeoutSeconds: 30})
	}

	resp := post()
	resp.Body.Close()
	if spec := <-isolationLauncher.specs; resp.StatusCode != http.StatusAccepted || spec.AppNamespaceUID != "" || live.reads != 0 {
		t.Fatalf("literal classes only: status %d, UID %q, %d live reads; want 202, none, none", resp.StatusCode, spec.AppNamespaceUID, live.reads)
	}

	other.Spec.Parameters["namespace"] = "{app}-runtime"
	if err := cached.Update(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	resp = post()
	resp.Body.Close()
	if spec := <-isolationLauncher.specs; resp.StatusCode != http.StatusAccepted || spec.AppNamespaceUID != "uid-team" || live.reads == 0 {
		t.Fatalf("after a class turned per-app: status %d, UID %q, %d live reads; want 202, uid-team, some", resp.StatusCode, spec.AppNamespaceUID, live.reads)
	}
}

// An app that has moved to another class, while the cache still routes it to a
// class that does not list it, gets the route check's retryable 503, not a
// refusal over the class it no longer uses.
func TestDispatchChecksLiveRouteBeforeClassUse(t *testing.T) {
	scheme := uidScheme(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team", UID: types.UID("uid-team")}}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team", UID: types.UID("uid-sa")}}
	old := uidClass("old", "test-origin")
	old.Spec.Tenants = nil
	cached := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pyferApp("old", "pyfer"), old, uidClass("bound", "test-origin")).Build()
	live := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, sa, pyferApp("bound", "pyfer")).Build()
	if code, body := dispatchPinned(t, reviewed, cached, live); code != http.StatusServiceUnavailable || !strings.Contains(body, "changed") {
		t.Fatalf("status = %d %q, want 503 for the changed route", code, body)
	}
	noRun(t, boundLauncher.specs)
}
