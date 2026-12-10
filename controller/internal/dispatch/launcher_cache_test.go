package dispatch

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/control"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/launchercache"
)

// launchRecord is what a recordLauncher was built from, reported when it launches.
type launchRecord struct {
	provider string
	params   map[string]string
}

// recordLauncher reports, on every launch, the class content it was built from,
// so a test sees which launcher (and so which settings) actually dispatched a run.
type recordLauncher struct {
	launchRecord
	out chan<- launchRecord
}

func (l *recordLauncher) Launch(_ context.Context, spec aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	l.out <- l.launchRecord
	return aei.Handle{Provider: l.provider, Ref: spec.ID}, nil
}

// Placement reports the namespace and ServiceAccount it was built with, as a
// pod-shaped provider does.
func (l *recordLauncher) Placement(aei.RunSpec) aei.Placement {
	return aei.Placement{Namespace: l.params["namespace"], ServiceAccount: l.params["serviceAccount"], Known: true}
}

var (
	recordBuilds   atomic.Int64
	recordLaunches = make(chan launchRecord, 1024)
)

func init() {
	for _, name := range []string{"test-record-a", "test-record-b"} {
		aei.Register(name, func(cfg aei.Config) (aei.Launcher, error) {
			recordBuilds.Add(1)
			return &recordLauncher{launchRecord{provider: name, params: maps.Clone(cfg.Params)}, recordLaunches}, nil
		})
	}
}

// drainLaunches empties recordLaunches so a test sees only its own runs.
func drainLaunches() {
	for {
		select {
		case <-recordLaunches:
		default:
			return
		}
	}
}

func nextLaunch(t *testing.T) launchRecord {
	t.Helper()
	select {
	case r := <-recordLaunches:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("no run was launched")
		return launchRecord{}
	}
}

func noLaunch(t *testing.T) {
	t.Helper()
	select {
	case r := <-recordLaunches:
		t.Fatalf("a run was launched with %+v, want none", r)
	case <-time.After(100 * time.Millisecond):
	}
}

func recordClass(uid string) *aeiv1.AgentProviderClass {
	return &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "standard", UID: types.UID(uid)},
		Spec: aeiv1.AgentProviderClassSpec{
			Provider: "test-record-a",
			Parameters: map[string]string{
				"namespace":      "agents",
				"serviceAccount": "agent-runner",
				"endpoint":       "https://router.agents.svc",
				"caBundle":       "trusted-ca",
			},
			// Open to every tenant, and opted in to the ServiceAccounts these tests
			// switch between, so the class policy admits each edit under test.
			Tenants:   []aeiv1.ClassTenant{{Namespace: "*", App: "*"}},
			Placement: aeiv1.ClassPlacement{ServiceAccounts: []string{"agent-runner", "restricted", "recreated-sa"}},
			IdentityGrants: []aeiv1.IdentityGrant{{
				Namespace: "team", App: "pyfer", Audiences: []string{"pyfer-agent"}, Subjects: []string{""},
			}},
		},
	}
}

// recordServer serves the dispatch API for app "pyfer" bound to class "standard"
// (recordClass), over a fake client the test edits, with funcs intercepting it.
func recordServer(t *testing.T, funcs interceptor.Funcs) (*httptest.Server, client.Client) {
	t.Helper()
	return recordServerAPI(t, funcs, nil)
}

// recordServerAPI is recordServer with api as the handler's uncached reader
// (nil: none, so the final checks read through the client).
func recordServerAPI(t *testing.T, funcs interceptor.Funcs, api client.Reader) (*httptest.Server, client.Client) {
	t.Helper()
	drainLaunches()
	scheme := runtime.NewScheme()
	if err := aeiv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	app := &aeiv1.AgentApp{
		ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team"},
		Spec: aeiv1.AgentAppSpec{
			ProviderClassName: "standard", Dispatchers: []string{"pyfer"},
			Identity: aeiv1.AgentAppIdentity{Audience: "pyfer-agent"},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(app, recordClass("uid-1")).WithInterceptorFuncs(funcs).Build()
	plane := control.New(control.Config{Secret: []byte("k"), MaxQueued: 512})
	var opts []Option
	if api != nil {
		opts = append(opts, WithAPIReader(api))
	}
	h := NewHandler(plane, echoAuth{namespace: "team"}, c, opts...)
	mux := http.NewServeMux()
	plane.RegisterRoutes(mux)
	h.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, c
}

func dispatchOnce(t *testing.T, srv *httptest.Server) int {
	t.Helper()
	resp := do(t, http.MethodPost, srv.URL+"/aei/v1alpha1/dispatch", "pyfer",
		dispatchRequest{App: "pyfer", TaskRef: "item://1", TimeoutSeconds: 30})
	_ = resp.Body.Close()
	return resp.StatusCode
}

func editClass(t *testing.T, c client.Client, edit func(*aeiv1.AgentProviderClass)) *aeiv1.AgentProviderClass {
	t.Helper()
	var class aeiv1.AgentProviderClass
	if err := c.Get(context.Background(), types.NamespacedName{Name: "standard"}, &class); err != nil {
		t.Fatal(err)
	}
	edit(&class)
	if err := c.Update(context.Background(), &class); err != nil {
		t.Fatal(err)
	}
	return &class
}

// An admin's edit to a class (its provider, or the namespace, service account,
// endpoint or trust settings it passes the provider) applies to the very next
// dispatch, with no manager restart; an unchanged class keeps its launcher.
func TestDispatchUsesEditedClass(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*aeiv1.AgentProviderClass)
	}{
		{"provider", func(c *aeiv1.AgentProviderClass) { c.Spec.Provider = "test-record-b" }},
		{"namespace", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["namespace"] = "quarantine" }},
		{"service account", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["serviceAccount"] = "restricted" }},
		{"endpoint", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["endpoint"] = "https://new.router" }},
		{"trust revoked", func(c *aeiv1.AgentProviderClass) { delete(c.Spec.Parameters, "caBundle") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, c := recordServer(t, interceptor.Funcs{})
			if code := dispatchOnce(t, srv); code != http.StatusAccepted {
				t.Fatalf("first dispatch = %d, want 202", code)
			}
			before := nextLaunch(t)
			builds := recordBuilds.Load()

			// Unchanged class: the cached launcher is reused.
			if code := dispatchOnce(t, srv); code != http.StatusAccepted {
				t.Fatalf("second dispatch = %d, want 202", code)
			}
			if got := nextLaunch(t); !maps.Equal(got.params, before.params) || recordBuilds.Load() != builds {
				t.Fatalf("unchanged class rebuilt its launcher (builds %d -> %d)", builds, recordBuilds.Load())
			}

			edited := editClass(t, c, tc.edit)
			if code := dispatchOnce(t, srv); code != http.StatusAccepted {
				t.Fatalf("dispatch after edit = %d, want 202", code)
			}
			got := nextLaunch(t)
			if got.provider != edited.Spec.Provider || !maps.Equal(got.params, edited.Spec.Parameters) {
				t.Fatalf("dispatch after edit ran with %s %v, want the edited %s %v",
					got.provider, got.params, edited.Spec.Provider, edited.Spec.Parameters)
			}
		})
	}
}

// A class deleted and recreated under the same name (even with the same spec) is
// a new class: the next dispatch builds a new launcher rather than reusing the old
// one, and a deleted class dispatches nothing.
func TestDispatchUsesRecreatedClass(t *testing.T) {
	srv, c := recordServer(t, interceptor.Funcs{})
	if code := dispatchOnce(t, srv); code != http.StatusAccepted {
		t.Fatalf("first dispatch = %d, want 202", code)
	}
	nextLaunch(t)

	if err := c.Delete(context.Background(), recordClass("uid-1")); err != nil {
		t.Fatal(err)
	}
	if code := dispatchOnce(t, srv); code != http.StatusBadGateway {
		t.Fatalf("dispatch with the class deleted = %d, want 502", code)
	}
	noLaunch(t)

	recreated := recordClass("uid-2")
	recreated.Spec.Parameters["serviceAccount"] = "recreated-sa"
	if err := c.Create(context.Background(), recreated); err != nil {
		t.Fatal(err)
	}
	builds := recordBuilds.Load()
	if code := dispatchOnce(t, srv); code != http.StatusAccepted {
		t.Fatalf("dispatch after recreate = %d, want 202", code)
	}
	if got := nextLaunch(t); got.params["serviceAccount"] != "recreated-sa" || recordBuilds.Load() != builds+1 {
		t.Fatalf("recreated class ran with %v (builds %d -> %d), want a new launcher with recreated-sa",
			got.params, builds, recordBuilds.Load())
	}

	// Same name, same spec, new UID: still a new launcher.
	if err := c.Delete(context.Background(), recreated); err != nil {
		t.Fatal(err)
	}
	same := recordClass("uid-3")
	same.Spec.Parameters["serviceAccount"] = "recreated-sa"
	if err := c.Create(context.Background(), same); err != nil {
		t.Fatal(err)
	}
	builds = recordBuilds.Load()
	if code := dispatchOnce(t, srv); code != http.StatusAccepted {
		t.Fatalf("dispatch after identical recreate = %d, want 202", code)
	}
	nextLaunch(t)
	if recordBuilds.Load() != builds+1 {
		t.Fatalf("identical recreate reused the old incarnation's launcher (builds %d -> %d)", builds, recordBuilds.Load())
	}
}

// A class edited or deleted after the dispatch resolved and admitted it, but
// before the run is launched, stops the dispatch: nothing runs with the settings
// the class no longer has, and the caller is told to retry.
func TestDispatchRechecksClassBeforeLaunch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(context.Context, client.WithWatch, *aeiv1.AgentProviderClass) error
	}{
		{"grant revoked", func(ctx context.Context, c client.WithWatch, cl *aeiv1.AgentProviderClass) error {
			cl.Spec.IdentityGrants = nil
			return c.Update(ctx, cl)
		}},
		{"namespace edited", func(ctx context.Context, c client.WithWatch, cl *aeiv1.AgentProviderClass) error {
			cl.Spec.Parameters["namespace"] = "quarantine"
			return c.Update(ctx, cl)
		}},
		{"deleted", func(ctx context.Context, c client.WithWatch, cl *aeiv1.AgentProviderClass) error {
			return c.Delete(ctx, cl)
		}},
		{"recreated", func(ctx context.Context, c client.WithWatch, cl *aeiv1.AgentProviderClass) error {
			if err := c.Delete(ctx, cl); err != nil {
				return err
			}
			return c.Create(ctx, recordClass("uid-2"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var classGets atomic.Int64
			srv, _ := recordServer(t, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if err := c.Get(ctx, key, obj, opts...); err != nil {
						return err
					}
					// Change the class right after the dispatch first resolves it.
					if cl, ok := obj.(*aeiv1.AgentProviderClass); ok && classGets.Add(1) == 1 {
						return tc.change(ctx, c, cl.DeepCopy())
					}
					return nil
				},
			})
			if code := dispatchOnce(t, srv); code != http.StatusServiceUnavailable {
				t.Fatalf("dispatch with the class changed before launch = %d, want 503", code)
			}
			noLaunch(t)
		})
	}
}

// Dispatches racing class edits are race-free (run with -race), each launches with
// settings the class actually had, and once the edits stop the next dispatch uses
// the class's final settings.
func TestConcurrentDispatchDuringClassEdits(t *testing.T) {
	srv, c := recordServer(t, interceptor.Funcs{})
	valid := sync.Map{} // every namespace the class has held
	valid.Store("agents", true)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			ns := fmt.Sprintf("ns-%d", i)
			valid.Store(ns, true)
			var cl aeiv1.AgentProviderClass
			if err := c.Get(context.Background(), types.NamespacedName{Name: "standard"}, &cl); err != nil {
				t.Error(err)
				return
			}
			cl.Spec.Parameters["namespace"] = ns
			if err := c.Update(context.Background(), &cl); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	var dispatchers sync.WaitGroup
	var accepted atomic.Int64
	for range 8 {
		dispatchers.Add(1)
		go func() {
			defer dispatchers.Done()
			for range 20 {
				switch code := dispatchOnce(t, srv); code {
				case http.StatusAccepted:
					accepted.Add(1)
				case http.StatusServiceUnavailable: // the class changed mid-dispatch
				default:
					t.Errorf("dispatch during edits = %d, want 202 or 503", code)
				}
			}
		}()
	}
	dispatchers.Wait()
	close(stop)
	wg.Wait()

	// An accepted run whose class changed again before it left the queue fails its
	// start check and launches nothing, so launches can be fewer than accepted runs.
	launched := int64(0)
	for {
		select {
		case got := <-recordLaunches:
			launched++
			if _, ok := valid.Load(got.params["namespace"]); !ok {
				t.Fatalf("a run launched with namespace %q the class never had", got.params["namespace"])
			}
			continue
		case <-time.After(500 * time.Millisecond):
		}
		break
	}
	if launched > accepted.Load() {
		t.Fatalf("%d launches for %d accepted runs", launched, accepted.Load())
	}
	final := editClass(t, c, func(cl *aeiv1.AgentProviderClass) { cl.Spec.Parameters["namespace"] = "final" })
	if code := dispatchOnce(t, srv); code != http.StatusAccepted {
		t.Fatalf("dispatch after edits = %d, want 202", code)
	}
	if got := nextLaunch(t); got.params["namespace"] != final.Spec.Parameters["namespace"] {
		t.Fatalf("dispatch after edits ran in namespace %q, want %q", got.params["namespace"], "final")
	}
}

func classScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := aeiv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func terminating(c *aeiv1.AgentProviderClass) *aeiv1.AgentProviderClass {
	now := metav1.Now()
	c.DeletionTimestamp, c.Finalizers = &now, []string{"example.com/hold"}
	return c
}

// The final class check reads the API server, not the informer cache: while the
// cache still holds the old class, a revocation, deletion, recreate or deletion in
// progress the API server has already committed stops the dispatch.
func TestDispatchFinalCheckReadsAPIServer(t *testing.T) {
	for _, tc := range []struct {
		name string
		api  []client.Object
	}{
		{"grant revoked", []client.Object{func() *aeiv1.AgentProviderClass {
			c := recordClass("uid-1")
			c.Spec.IdentityGrants = nil
			return c
		}()}},
		{"namespace edited", []client.Object{func() *aeiv1.AgentProviderClass {
			c := recordClass("uid-1")
			c.Spec.Parameters["namespace"] = "quarantine"
			return c
		}()}},
		{"deleted", nil},
		{"recreated", []client.Object{recordClass("uid-2")}},
		{"terminating", []client.Object{terminating(recordClass("uid-1"))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(tc.api...).Build()
			srv, _ := recordServerAPI(t, interceptor.Funcs{}, api) // the client (cache) keeps the old class
			if code := dispatchOnce(t, srv); code != http.StatusServiceUnavailable {
				t.Fatalf("dispatch with a stale cache = %d, want 503", code)
			}
			noLaunch(t)
		})
	}

	// The same class in both: the dispatch goes through.
	api := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(recordClass("uid-1")).Build()
	srv, _ := recordServerAPI(t, interceptor.Funcs{}, api)
	if code := dispatchOnce(t, srv); code != http.StatusAccepted {
		t.Fatalf("dispatch with an up-to-date cache = %d, want 202", code)
	}
	nextLaunch(t)
}

// Just after a same-name recreate the API server has the new class while the
// cache still has the old one terminating: the dispatch confirms the cached miss
// and runs on the new class rather than refusing it.
func TestDispatchConfirmsCachedClassMiss(t *testing.T) {
	recreated := recordClass("uid-2")
	recreated.Spec.Parameters["namespace"] = "recreated"
	api := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(recreated).Build()
	srv, c := recordServerAPI(t, interceptor.Funcs{}, api)
	editClass(t, c, func(cl *aeiv1.AgentProviderClass) { cl.Finalizers = []string{"example.com/hold"} })
	if err := c.Delete(context.Background(), recordClass("uid-1")); err != nil { // the cache: old class terminating
		t.Fatal(err)
	}
	if code := dispatchOnce(t, srv); code != http.StatusAccepted {
		t.Fatalf("dispatch just after a recreate = %d, want 202", code)
	}
	if got := nextLaunch(t); got.params["namespace"] != "recreated" {
		t.Fatalf("dispatch ran in namespace %q, want the recreated class's", got.params["namespace"])
	}
}

// A class whose deletion is in progress (held by a finalizer, still readable with
// its UID and spec) dispatches nothing.
func TestDispatchTerminatingClassIsUnavailable(t *testing.T) {
	srv, c := recordServer(t, interceptor.Funcs{})
	editClass(t, c, func(cl *aeiv1.AgentProviderClass) { cl.Finalizers = []string{"example.com/hold"} })
	if err := c.Delete(context.Background(), recordClass("uid-1")); err != nil {
		t.Fatal(err)
	}
	if code := dispatchOnce(t, srv); code != http.StatusBadGateway {
		t.Fatalf("dispatch on a terminating class = %d, want 502", code)
	}
	noLaunch(t)
}

// A run accepted before a class change but not yet started never starts with the
// old settings: the class is checked again, from the API server, when the run
// leaves the plane's queue, and the run fails without launching.
func TestDispatchAcceptedRunRechecksClassAtStart(t *testing.T) {
	var gets atomic.Int64
	api := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(recordClass("uid-1")).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				// The admin revokes the grant right after the run is accepted: the
				// first two reads are the checks before acceptance (the placement
				// lease, then the recheck once the provider has answered).
				if cl, ok := obj.(*aeiv1.AgentProviderClass); ok && gets.Add(1) == 2 {
					edited := cl.DeepCopy()
					edited.Spec.IdentityGrants = nil
					return c.Update(ctx, edited)
				}
				return nil
			},
		}).Build()
	srv, _ := recordServerAPI(t, interceptor.Funcs{}, api)
	resp := do(t, http.MethodPost, srv.URL+"/aei/v1alpha1/dispatch", "pyfer",
		dispatchRequest{App: "pyfer", TaskRef: "item://1", TimeoutSeconds: 30})
	var body struct{ RunID string }
	err := json.NewDecoder(resp.Body).Decode(&body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || err != nil {
		t.Fatalf("dispatch = %d (%v), want 202", resp.StatusCode, err)
	}
	noLaunch(t)

	deadline := time.Now().Add(5 * time.Second)
	for {
		resp := do(t, http.MethodGet, srv.URL+"/aei/v1alpha1/runs/"+body.RunID, "pyfer", nil)
		var st struct{ Phase, Message string }
		_ = json.NewDecoder(resp.Body).Decode(&st)
		_ = resp.Body.Close()
		if st.Phase == "Failed" {
			if !strings.Contains(st.Message, "not started") || !strings.Contains(st.Message, "provider class changed") {
				t.Fatalf("run message %q, want it not started because the class changed", st.Message)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("run phase %q, want Failed", st.Phase)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A request is denied (403 for class use, identity or placement, 422 for
// isolation) only over a class the API server confirms. When the informer cache
// still holds a copy that denies an authorized request (a tenant or grant already
// added, a placement or isolation setting already fixed), or the API server cannot
// be read, the caller gets the retryable 503
// and nothing starts; once the API server has the same denying class, the denial
// stands.
func TestDispatchConfirmsCachedDenial(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
		edit func(*aeiv1.AgentProviderClass)
	}{
		{"identity not granted", http.StatusForbidden, func(c *aeiv1.AgentProviderClass) { c.Spec.IdentityGrants = nil }},
		{"tenant not listed", http.StatusForbidden, func(c *aeiv1.AgentProviderClass) { c.Spec.Tenants = nil }},
		{"placement protected", http.StatusForbidden, func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["namespace"] = "kube-system" }},
		{"isolation not offered", http.StatusUnprocessableEntity, func(c *aeiv1.AgentProviderClass) {
			c.Spec.DefaultIsolationClass, c.Spec.Capabilities = "gvisor", []string{"ISOLATION:kata"}
		}},
	} {
		denying := recordClass("uid-1")
		tc.edit(denying)
		for _, api := range []struct {
			name    string
			objects []client.Object
			funcs   interceptor.Funcs
			code    int
		}{
			{"api has the fix", []client.Object{recordClass("uid-1")}, interceptor.Funcs{}, http.StatusServiceUnavailable},
			{"api unreadable", []client.Object{recordClass("uid-1")}, interceptor.Funcs{
				Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
					return apierrors.NewServiceUnavailable("overloaded")
				},
			}, http.StatusServiceUnavailable},
			{"api agrees", []client.Object{denying.DeepCopy()}, interceptor.Funcs{}, tc.code},
		} {
			t.Run(tc.name+"/"+api.name, func(t *testing.T) {
				reader := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(api.objects...).
					WithInterceptorFuncs(api.funcs).Build()
				srv, c := recordServerAPI(t, interceptor.Funcs{}, reader)
				editClass(t, c, tc.edit)
				if code := dispatchOnce(t, srv); code != api.code {
					t.Fatalf("dispatch = %d, want %d", code, api.code)
				}
				noLaunch(t)
			})
		}
	}
}

// leasedLauncher records whether the plane called Launch after it was closed.
type leasedLauncher struct {
	closed, launched, usedAfterClose atomic.Bool
}

// Placement: this stand-in creates no workload on a cluster.
func (*leasedLauncher) Placement(aei.RunSpec) aei.Placement { return aei.Placement{OffCluster: true} }

func (l *leasedLauncher) Close() error { l.closed.Store(true); return nil }
func (l *leasedLauncher) Launch(_ context.Context, s aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	if l.closed.Load() {
		l.usedAfterClose.Store(true)
	}
	l.launched.Store(true)
	return aei.Handle{Provider: "leased", Ref: s.ID}, nil
}

// heldMint is a credential authority whose Mint waits for release.
type heldMint struct{ entered, release chan struct{} }

func (m *heldMint) Mint(control.Claims) (string, error) {
	close(m.entered)
	<-m.release
	return "token", nil
}
func (*heldMint) Verify(string) (control.Claims, bool) { return control.Claims{}, false }

// A launcher retired after a run's start check passed (the class was edited
// while the run's credential was minted) stays open until the run's provider
// calls are done: the plane's Launch never reaches a closed launcher, and the
// launcher is closed once the run lets go of it.
func TestDispatchKeepsLauncherOpenThroughLaunch(t *testing.T) {
	drainLaunches()
	scheme := classScheme(t)
	app := &aeiv1.AgentApp{
		ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team"},
		Spec: aeiv1.AgentAppSpec{
			ProviderClassName: "standard", Dispatchers: []string{"pyfer"},
			Identity: aeiv1.AgentAppIdentity{Audience: "pyfer-agent"},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(app, recordClass("uid-1")).Build()
	built := make(chan *leasedLauncher, 4)
	cache := launchercache.New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) {
		l := &leasedLauncher{}
		built <- l
		return l, nil
	})
	mint := &heldMint{make(chan struct{}), make(chan struct{})}
	unblock := sync.OnceFunc(func() { close(mint.release) })
	defer unblock()
	plane := control.New(control.Config{Authority: mint})
	h := NewHandler(plane, echoAuth{namespace: "team"}, c, WithLauncherCache(cache))
	mux := http.NewServeMux()
	plane.RegisterRoutes(mux)
	h.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	if code := dispatchOnce(t, srv); code != http.StatusAccepted {
		t.Fatalf("dispatch = %d, want 202", code)
	}
	fp, ok := cache.Cached("standard")
	if !ok {
		t.Fatal("no launcher cached")
	}
	l := <-built // the run's launcher
	select {
	case <-mint.entered: // the start check has passed
	case <-time.After(5 * time.Second):
		t.Fatal("the run's credential was never minted")
	}
	ctx := context.Background()
	edited := editClass(t, c, func(cl *aeiv1.AgentProviderClass) { cl.Spec.Parameters["namespace"] = "edited" })
	_, efp, err := cache.Get(ctx, edited)
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Recheck(ctx, c, "standard", efp); err != nil {
		t.Fatal(err)
	}
	if got, _ := cache.Cached("standard"); got == fp {
		t.Fatal("the edit did not retire the run's launcher")
	}
	time.Sleep(50 * time.Millisecond) // give an eager Close the chance to run
	unblock()

	deadline := time.Now().Add(5 * time.Second)
	for !l.launched.Load() || !l.closed.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("launched=%v closed=%v; want the run launched, then its launcher closed", l.launched.Load(), l.closed.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if l.usedAfterClose.Load() {
		t.Fatal("the plane called Launch on a launcher the cache had already closed")
	}
}
