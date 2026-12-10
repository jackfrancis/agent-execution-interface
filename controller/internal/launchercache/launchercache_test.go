package launchercache

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

// builtLauncher records the class content it was built from.
type builtLauncher struct {
	provider string
	params   map[string]string
}

func (*builtLauncher) Launch(context.Context, aei.RunSpec, aei.Credential) (aei.Handle, error) {
	return aei.Handle{}, nil
}

func recordingBuilder(builds *atomic.Int64) Builder {
	return func(c *aeiv1.AgentProviderClass) (aei.Launcher, error) {
		builds.Add(1)
		return &builtLauncher{provider: c.Spec.Provider, params: maps.Clone(c.Spec.Parameters)}, nil
	}
}

func baseClass() *aeiv1.AgentProviderClass {
	return &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "standard", UID: types.UID("uid-1"), Generation: 1},
		Spec: aeiv1.AgentProviderClassSpec{
			Provider: "k8s-job",
			Parameters: map[string]string{
				"namespace":      "agents",
				"serviceAccount": "agent-runner",
				"endpoint":       "https://router.agents.svc",
				"caBundle":       "trusted-ca",
			},
			IdentityGrants: []aeiv1.IdentityGrant{{Namespace: "team", App: "pyfer", Audiences: []string{"pyfer-agent"}}},
		},
	}
}

func TestUnchangedClassReusesLauncher(t *testing.T) {
	var builds atomic.Int64
	c := New(recordingBuilder(&builds))
	first, fp1, err := c.Get(context.Background(), baseClass())
	if err != nil {
		t.Fatal(err)
	}
	// A fresh copy of the same object (as each informer read returns), plus metadata
	// churn no launcher is built from, still reuses the launcher.
	again := baseClass()
	again.ResourceVersion = "42"
	again.Annotations = map[string]string{aeiv1.IsDefaultClassAnnotation: "true"}
	second, fp2, err := c.Get(context.Background(), again)
	if err != nil {
		t.Fatal(err)
	}
	if first != second || fp1 != fp2 || builds.Load() != 1 {
		t.Fatalf("unchanged class: same launcher %v, same fingerprint %v, builds %d; want reuse and 1 build",
			first == second, fp1 == fp2, builds.Load())
	}
}

// Every security-relevant edit to the class, and a delete-and-recreate under the
// same name, gets a launcher built from the class as it is now.
func TestChangedClassGetsNewLauncher(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*aeiv1.AgentProviderClass)
	}{
		{"provider", func(c *aeiv1.AgentProviderClass) { c.Spec.Provider = "agent-sandbox" }},
		{"namespace", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["namespace"] = "other" }},
		{"service account", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["serviceAccount"] = "restricted" }},
		{"endpoint", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["endpoint"] = "https://new.router" }},
		{"trust revoked", func(c *aeiv1.AgentProviderClass) { delete(c.Spec.Parameters, "caBundle") }},
		{"identity grant revoked", func(c *aeiv1.AgentProviderClass) { c.Spec.IdentityGrants = nil }},
		{"isolation", func(c *aeiv1.AgentProviderClass) { c.Spec.DefaultIsolationClass = "gvisor" }},
		{"recreated", func(c *aeiv1.AgentProviderClass) { c.UID = "uid-2" }},
		// generation is not trusted to move: a spec change is enough on its own.
		{"same generation", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["namespace"] = "other"; c.Generation = 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var builds atomic.Int64
			c := New(recordingBuilder(&builds))
			old, oldFP, err := c.Get(context.Background(), baseClass())
			if err != nil {
				t.Fatal(err)
			}
			edited := baseClass()
			tc.edit(edited)
			if oldFP.Matches(edited) {
				t.Fatal("fingerprint of the old class matches the edited class")
			}
			got, fp, err := c.Get(context.Background(), edited)
			if err != nil {
				t.Fatal(err)
			}
			if got == old || builds.Load() != 2 || !fp.Matches(edited) {
				t.Fatalf("edited class reused the stale launcher (same %v, builds %d)", got == old, builds.Load())
			}
			bl := got.(*builtLauncher)
			if bl.provider != edited.Spec.Provider || !maps.Equal(bl.params, edited.Spec.Parameters) {
				t.Fatalf("launcher built from %s %v, want %s %v", bl.provider, bl.params, edited.Spec.Provider, edited.Spec.Parameters)
			}
			// The new launcher is reused while the class stays as edited.
			if again, _, _ := c.Get(context.Background(), edited); again != got || builds.Load() != 2 {
				t.Fatal("edited class did not reuse its own launcher")
			}
			// Reverting is another change: the superseded launcher is gone for good.
			if back, _, _ := c.Get(context.Background(), baseClass()); back == old {
				t.Fatal("superseded launcher was handed out again")
			}
		})
	}
}

func TestBuildErrorIsNotCachedAndDropsStale(t *testing.T) {
	fail := errors.New("bad endpoint")
	var builds atomic.Int64
	ok := recordingBuilder(&builds)
	failing := false
	c := New(func(cl *aeiv1.AgentProviderClass) (aei.Launcher, error) {
		if failing {
			return nil, fail
		}
		return ok(cl)
	})
	old, _, err := c.Get(context.Background(), baseClass())
	if err != nil {
		t.Fatal(err)
	}
	failing = true
	edited := baseClass()
	edited.Spec.Parameters["endpoint"] = "::bad"
	if _, _, err := c.Get(context.Background(), edited); !errors.Is(err, fail) {
		t.Fatalf("Get(edited) = %v, want the build error", err)
	}
	failing = false
	if got, _, _ := c.Get(context.Background(), baseClass()); got == old {
		t.Fatal("a failed rebuild left the superseded launcher in the cache")
	}
}

func TestMatchesNilClass(t *testing.T) {
	fp, err := Of(baseClass())
	if err != nil {
		t.Fatal(err)
	}
	if fp.Matches(nil) {
		t.Fatal("a deleted (nil) class matched")
	}
	if !fp.Matches(baseClass()) {
		t.Fatal("an identical class did not match")
	}
}

// Lookups racing class edits never hand out a launcher built from another spec
// than the class they were asked for. Run with -race.
func TestConcurrentGetDuringEdits(t *testing.T) {
	var builds atomic.Int64
	c := New(recordingBuilder(&builds))
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				cl := baseClass()
				cl.Spec.Parameters["namespace"] = fmt.Sprintf("ns-%d", (g+i)%3)
				l, fp, err := c.Get(context.Background(), cl)
				if err != nil {
					t.Error(err)
					return
				}
				if got := l.(*builtLauncher).params["namespace"]; got != cl.Spec.Parameters["namespace"] || !fp.Matches(cl) {
					t.Errorf("Get(namespace %s) returned a launcher built for %s", cl.Spec.Parameters["namespace"], got)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func classScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := aeiv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

// terminatingClass is a class held by a finalizer after its deletion began.
func terminatingClass(name string) *aeiv1.AgentProviderClass {
	c := baseClass()
	c.Name = name
	now := metav1.Now()
	c.DeletionTimestamp, c.Finalizers = &now, []string{"example.com/hold"}
	return c
}

func TestTerminatingClassIsUnavailable(t *testing.T) {
	ctx := context.Background()
	fp, err := Of(baseClass())
	if err != nil {
		t.Fatal(err)
	}
	gone := baseClass()
	now := metav1.Now()
	gone.DeletionTimestamp = &now
	if fp.Matches(gone) {
		t.Fatal("a terminating class with the same UID and spec matched")
	}

	def := terminatingClass("old-default")
	def.Annotations = map[string]string{aeiv1.IsDefaultClassAnnotation: "true"}
	live := baseClass()
	live.Name, live.UID = "new-default", "uid-live"
	live.Annotations = map[string]string{aeiv1.IsDefaultClassAnnotation: "true"}
	r := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(terminatingClass("standard"), def, live).Build()

	if _, err := Resolve(ctx, r, "standard"); !errors.Is(err, ErrClassTerminating) {
		t.Fatalf("Resolve(terminating) = %v, want ErrClassTerminating", err)
	}
	got, err := Resolve(ctx, r, "")
	if err != nil || got.Name != "new-default" {
		t.Fatalf("Resolve(default) = %v, %v; want the live default, skipping the terminating one", got, err)
	}
}

// Recheck reads where it is told to: a change only the API server has seen
// (the informer cache still holds the old class) is caught when Recheck is given
// the uncached reader.
func TestRecheckSeesWhatTheReaderSees(t *testing.T) {
	ctx := context.Background()
	old := baseClass()
	fp, err := Of(old)
	if err != nil {
		t.Fatal(err)
	}
	cache := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(old).Build()
	if err := Recheck(ctx, cache, "standard", fp); err != nil {
		t.Fatalf("Recheck(unchanged) = %v", err)
	}

	for _, tc := range []struct {
		name string
		objs []client.Object
	}{
		{"grant revoked", []client.Object{func() *aeiv1.AgentProviderClass {
			c := baseClass()
			c.Spec.IdentityGrants = nil
			return c
		}()}},
		{"deleted", nil},
		{"recreated", []client.Object{func() *aeiv1.AgentProviderClass { c := baseClass(); c.UID = "uid-2"; return c }()}},
		{"terminating", []client.Object{terminatingClass("standard")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(tc.objs...).Build()
			if err := Recheck(ctx, api, "standard", fp); !errors.Is(err, ErrClassChanged) {
				t.Fatalf("Recheck(api reader) = %v, want ErrClassChanged", err)
			}
		})
	}
}

// closingLauncher counts Close calls.
type closingLauncher struct {
	builtLauncher
	closed atomic.Int32
}

func (c *closingLauncher) Close() error { c.closed.Add(1); return nil }

// A launcher superseded by a class change is retired (closed once); the launcher
// still in use is not.
func TestSupersededLauncherIsRetired(t *testing.T) {
	var built []*closingLauncher
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) {
		l := &closingLauncher{}
		built = append(built, l)
		return l, nil
	})
	if _, _, err := c.Get(context.Background(), baseClass()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Get(context.Background(), baseClass()); err != nil { // unchanged: reused, not retired
		t.Fatal(err)
	}
	c.waitRetired()
	if built[0].closed.Load() != 0 {
		t.Fatal("a launcher still in use was closed")
	}
	edited := baseClass()
	edited.Spec.Parameters["endpoint"] = "https://new.router"
	if _, _, err := c.Get(context.Background(), edited); err != nil {
		t.Fatal(err)
	}
	c.waitRetired()
	if built[0].closed.Load() != 1 || built[1].closed.Load() != 0 {
		t.Fatalf("closes: superseded %d, current %d; want 1 and 0", built[0].closed.Load(), built[1].closed.Load())
	}
}

// A builder that hands back the same launcher for an edited class (a shared or
// singleton launcher) does not get it closed under itself.
func TestSameLauncherIsNotRetired(t *testing.T) {
	shared := &closingLauncher{}
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return shared, nil })
	if _, _, err := c.Get(context.Background(), baseClass()); err != nil {
		t.Fatal(err)
	}
	edited := baseClass()
	edited.Spec.Provider = "agent-sandbox"
	if _, _, err := c.Get(context.Background(), edited); err != nil {
		t.Fatal(err)
	}
	c.waitRetired()
	if shared.closed.Load() != 0 {
		t.Fatal("the launcher handed back again was closed")
	}
}

// A factory that hands one launcher to two classes: switching one class away does
// not close the launcher the other still holds; it is closed once the last class
// lets go.
func TestSharedLauncherClosedOnlyAfterLastHolder(t *testing.T) {
	shared := &closingLauncher{}
	c := New(func(cl *aeiv1.AgentProviderClass) (aei.Launcher, error) {
		if cl.Spec.Provider == "k8s-job" {
			return shared, nil
		}
		return &closingLauncher{}, nil
	})
	a, b := baseClass(), baseClass()
	b.Name, b.UID = "other", "uid-other"
	for _, cl := range []*aeiv1.AgentProviderClass{a, b} {
		if _, _, err := c.Get(context.Background(), cl); err != nil {
			t.Fatal(err)
		}
	}
	a.Spec.Provider = "agent-sandbox"
	if _, _, err := c.Get(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	c.waitRetired()
	if shared.closed.Load() != 0 {
		t.Fatal("closed a launcher another class still holds")
	}
	b.Spec.Provider = "agent-sandbox"
	if _, _, err := c.Get(context.Background(), b); err != nil {
		t.Fatal(err)
	}
	c.waitRetired()
	if shared.closed.Load() != 1 {
		t.Fatalf("shared launcher closed %d times after its last holder let go, want 1", shared.closed.Load())
	}
}

// sliceHolder is a launcher whose type is comparable (a struct with an interface
// field) but whose value is not (the field holds a slice): comparing two of them
// with == would panic.
type sliceHolder struct{ v any }

func (sliceHolder) Launch(context.Context, aei.RunSpec, aei.Credential) (aei.Handle, error) {
	return aei.Handle{}, nil
}

var sliceHolderCloses atomic.Int32

func (sliceHolder) Close() error { sliceHolderCloses.Add(1); return nil }

// Editing a class whose launcher value is not comparable neither panics nor
// closes it (sharing cannot be ruled out for such a value).
func TestUncomparableLauncherValue(t *testing.T) {
	sliceHolderCloses.Store(0)
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return sliceHolder{v: []int{1}}, nil })
	if _, _, err := c.Get(context.Background(), baseClass()); err != nil {
		t.Fatal(err)
	}
	edited := baseClass()
	edited.Spec.Parameters["endpoint"] = "https://new.router"
	if _, _, err := c.Get(context.Background(), edited); err != nil {
		t.Fatal(err)
	}
	c.Evict(edited.UID)
	c.waitRetired()
	if n := sliceHolderCloses.Load(); n != 0 {
		t.Fatalf("an uncomparable launcher was closed %d times", n)
	}
}

// Evict keys on the class incarnation: it retires that incarnation's launcher and
// never a newer class recreated under the same name.
func TestEvictByUID(t *testing.T) {
	var built []*closingLauncher
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) {
		l := &closingLauncher{}
		built = append(built, l)
		return l, nil
	})
	old := baseClass()
	if _, _, err := c.Get(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	recreated := baseClass()
	recreated.UID = "uid-2"
	if _, _, err := c.Get(context.Background(), recreated); err != nil {
		t.Fatal(err)
	}
	c.Evict(old.UID) // a late deletion event for the old incarnation
	c.waitRetired()
	if fp, ok := c.Cached("standard"); !ok || fp.UID != "uid-2" || built[1].closed.Load() != 0 {
		t.Fatalf("late eviction of the old incarnation touched the new one (cached %v %v, closed %d)", fp, ok, built[1].closed.Load())
	}
	c.Evict(recreated.UID)
	c.waitRetired()
	if _, ok := c.Cached("standard"); ok || built[1].closed.Load() != 1 {
		t.Fatalf("eviction of the current incarnation: still cached %v, closed %d; want gone and closed once", ok, built[1].closed.Load())
	}
}

// EvictOnDeletion retires a class's launcher when the class is deleted, or begins
// terminating, even though nothing looks the class up again.
func TestEvictOnDeletion(t *testing.T) {
	ctx := context.Background()
	informers := &informertest.FakeInformers{Scheme: classScheme(t)}
	var built []*closingLauncher
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) {
		l := &closingLauncher{}
		built = append(built, l)
		return l, nil
	})
	if err := EvictOnDeletion(ctx, informers, c); err != nil {
		t.Fatal(err)
	}
	inf, err := informers.FakeInformerFor(ctx, &aeiv1.AgentProviderClass{})
	if err != nil {
		t.Fatal(err)
	}

	deleted, held := baseClass(), baseClass()
	held.Name, held.UID = "held", "uid-held"
	for _, cl := range []*aeiv1.AgentProviderClass{deleted, held} {
		if _, _, err := c.Get(context.Background(), cl); err != nil {
			t.Fatal(err)
		}
	}
	inf.Update(baseClass(), baseClass()) // an ordinary update evicts nothing
	inf.Delete(deleted)
	c.waitRetired()
	if _, ok := c.Cached("standard"); ok || built[0].closed.Load() != 1 {
		t.Fatalf("after delete: cached %v, closed %d; want evicted and closed", ok, built[0].closed.Load())
	}
	gone := terminatingClass("held")
	gone.UID = "uid-held"
	inf.Update(held, gone)
	c.waitRetired()
	if _, ok := c.Cached("held"); ok || built[1].closed.Load() != 1 {
		t.Fatalf("after deletion began: cached %v, closed %d; want evicted and closed", ok, built[1].closed.Load())
	}
}

// A same-name delete and recreate that reaches the informer as a single update
// (old UID to new UID) retires the old incarnation's launcher: no delete event
// for it will follow.
func TestEvictOnDeletionRecreateAsUpdate(t *testing.T) {
	ctx := context.Background()
	informers := &informertest.FakeInformers{Scheme: classScheme(t)}
	var built []*closingLauncher
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) {
		l := &closingLauncher{}
		built = append(built, l)
		return l, nil
	})
	if err := EvictOnDeletion(ctx, informers, c); err != nil {
		t.Fatal(err)
	}
	inf, err := informers.FakeInformerFor(ctx, &aeiv1.AgentProviderClass{})
	if err != nil {
		t.Fatal(err)
	}
	old := baseClass()
	if _, _, err := c.Get(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	recreated := baseClass()
	recreated.UID = "uid-2"
	inf.Update(old, recreated)
	c.waitRetired()
	if _, ok := c.Cached("standard"); ok || built[0].closed.Load() != 1 {
		t.Fatalf("after a recreate seen as an update: cached %v, closed %d; want the old launcher evicted and closed", ok, built[0].closed.Load())
	}

	// And it never evicts the new incarnation's launcher.
	if _, _, err := c.Get(context.Background(), recreated); err != nil {
		t.Fatal(err)
	}
	inf.Update(old, recreated) // a repeat of the same transition
	c.waitRetired()
	if fp, ok := c.Cached("standard"); !ok || fp.UID != "uid-2" || built[1].closed.Load() != 0 {
		t.Fatalf("the update evicted the new incarnation (cached %v %v, closed %d)", fp, ok, built[1].closed.Load())
	}
}

// Cache.Recheck retires the entry built from the fingerprint it rejects. That
// covers a lookup that inserted a launcher for a class whose delete event had
// already been handled: no later event would remove it. A passing check keeps the
// entry, and a failing check of an older fingerprint leaves a newer entry alone.
func TestCacheRecheckRetiresRejectedEntry(t *testing.T) {
	ctx := context.Background()
	var built []*closingLauncher
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) {
		l := &closingLauncher{}
		built = append(built, l)
		return l, nil
	})
	live := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(baseClass()).Build()
	gone := fake.NewClientBuilder().WithScheme(classScheme(t)).Build()

	// The delete event is handled first; the lookup still holding the class
	// inserts its launcher after.
	c.Evict(baseClass().UID)
	_, fp, err := c.Get(context.Background(), baseClass())
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Recheck(ctx, live, "standard", fp); err != nil {
		t.Fatalf("recheck of a live class: %v", err)
	}
	c.waitRetired()
	if _, ok := c.Cached("standard"); !ok || built[0].closed.Load() != 0 {
		t.Fatal("a passing recheck retired the launcher")
	}
	if err := c.Recheck(ctx, gone, "standard", fp); !errors.Is(err, ErrClassChanged) {
		t.Fatalf("recheck of a deleted class = %v, want ErrClassChanged", err)
	}
	c.waitRetired()
	if _, ok := c.Cached("standard"); ok || built[0].closed.Load() != 1 {
		t.Fatalf("after a failed recheck: cached %v, closed %d; want evicted and closed", ok, built[0].closed.Load())
	}

	// A late failing check for an old spec leaves the current entry alone.
	_, oldFP, _ := c.Get(context.Background(), baseClass())
	edited := baseClass()
	edited.Spec.Parameters["endpoint"] = "https://new.router"
	if _, _, err := c.Get(context.Background(), edited); err != nil {
		t.Fatal(err)
	}
	_ = c.Recheck(ctx, gone, "standard", oldFP)
	c.waitRetired()
	if got, ok := c.Cached("standard"); !ok || got.Spec == oldFP.Spec || built[2].closed.Load() != 0 {
		t.Fatalf("a stale recheck retired the current launcher (cached %v, closed %d)", ok, built[2].closed.Load())
	}
}

// slowCloser is a launcher whose Close blocks until release is closed.
type slowCloser struct {
	builtLauncher
	closing, release chan struct{}
	closed           atomic.Int32
}

func (l *slowCloser) Close() error {
	close(l.closing)
	<-l.release
	l.closed.Add(1)
	return nil
}

// While a shared launcher is being closed, a factory handing it to another class
// does not get it cached: the lookup waits for Close to return and builds again.
// Holds for both ways a launcher is retired: eviction and supersession.
func TestRetiringLauncherIsNotHandedOut(t *testing.T) {
	for _, how := range []string{"evicted", "superseded"} {
		t.Run(how, func(t *testing.T) {
			shared := &slowCloser{closing: make(chan struct{}), release: make(chan struct{})}
			fresh := &closingLauncher{}
			c := New(func(cl *aeiv1.AgentProviderClass) (aei.Launcher, error) {
				if cl.Spec.Provider == "agent-sandbox" || shared.closed.Load() > 0 {
					return fresh, nil
				}
				return shared, nil
			})
			a, b := baseClass(), baseClass()
			b.Name, b.UID = "other", "uid-other"
			if _, _, err := c.Get(context.Background(), a); err != nil {
				t.Fatal(err)
			}
			retired := make(chan struct{})
			go func() {
				defer close(retired)
				if how == "evicted" {
					c.Evict(a.UID)
					return
				}
				edited := baseClass()
				edited.Spec.Provider = "agent-sandbox"
				_, _, _ = c.Get(context.Background(), edited)
			}()
			<-shared.closing

			got := make(chan aei.Launcher, 1)
			go func() {
				l, _, err := c.Get(context.Background(), b)
				if err != nil {
					t.Error(err)
				}
				got <- l
			}()
			select {
			case l := <-got:
				t.Fatalf("lookup returned %T while the launcher it built was being closed", l)
			case <-time.After(100 * time.Millisecond):
			}
			close(shared.release)
			<-retired
			if l := <-got; l != aei.Launcher(fresh) {
				t.Fatalf("class B got %T, want the launcher built after the close finished", l)
			}
			c.waitRetired()
			if n := shared.closed.Load(); n != 1 {
				t.Fatalf("shared launcher closed %d times, want 1", n)
			}
		})
	}
}

// ResolveConfirmed confirms a failed cached lookup against the API server: a
// class just recreated (the cache still has the old one terminating) resolves.
func TestResolveConfirmed(t *testing.T) {
	ctx := context.Background()
	cache := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(terminatingClass("standard")).Build()
	recreated := baseClass()
	recreated.UID = "uid-2"
	api := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(recreated).Build()

	if _, err := Resolve(ctx, cache, "standard"); err == nil {
		t.Fatal("the cache alone resolved a terminating class")
	}
	got, err := ResolveConfirmed(ctx, cache, api, "standard")
	if err != nil || got.UID != "uid-2" {
		t.Fatalf("ResolveConfirmed = %v, %v; want the recreated class from the API server", got, err)
	}
	empty := fake.NewClientBuilder().WithScheme(classScheme(t)).Build()
	if _, err := ResolveConfirmed(ctx, cache, empty, "standard"); err == nil {
		t.Fatal("ResolveConfirmed resolved a class neither reader has")
	}
}

// A lookup waiting for a launcher to finish closing gives up when its context
// ends, returning the context's error and caching nothing.
func TestGetWaitIsCancelable(t *testing.T) {
	shared := &slowCloser{closing: make(chan struct{}), release: make(chan struct{})}
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return shared, nil })
	a, b := baseClass(), baseClass()
	b.Name, b.UID = "other", "uid-other"
	if _, _, err := c.Get(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	retired := make(chan struct{})
	go func() { defer close(retired); c.Evict(a.UID) }()
	<-shared.closing
	defer func() { close(shared.release); <-retired }()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if l, _, err := c.Get(ctx, b); !errors.Is(err, context.DeadlineExceeded) || l != nil {
		t.Fatalf("Get while the launcher closes = %v, %v; want the context's error", l, err)
	}
	if _, ok := c.Cached(b.Name); ok {
		t.Fatal("a canceled lookup cached the closing launcher")
	}
}

// nanLauncher is comparable but, holding a NaN, not equal to itself, so it could
// never be found again as a map key.
type nanLauncher struct{ ratio float64 }

func (nanLauncher) Launch(context.Context, aei.RunSpec, aei.Credential) (aei.Handle, error) {
	return aei.Handle{}, nil
}

var nanLauncherCloses atomic.Int32

func (nanLauncher) Close() error { nanLauncherCloses.Add(1); return nil }

// A launcher that does not equal itself is treated like one that cannot be
// compared: editing or evicting its class neither panics nor closes it, and no
// lookup ever waits on it.
func TestSelfUnequalLauncherValue(t *testing.T) {
	nanLauncherCloses.Store(0)
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return nanLauncher{ratio: math.NaN()}, nil })
	if _, _, err := c.Get(context.Background(), baseClass()); err != nil {
		t.Fatal(err)
	}
	edited := baseClass()
	edited.Spec.Parameters["endpoint"] = "https://new.router"
	if _, _, err := c.Get(context.Background(), edited); err != nil {
		t.Fatal(err)
	}
	c.Evict(edited.UID)
	c.waitRetired()
	if n := nanLauncherCloses.Load(); n != 0 {
		t.Fatalf("a launcher that does not equal itself was closed %d times", n)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.retiring) != 0 {
		t.Fatalf("%d launchers left marked as retiring", len(c.retiring))
	}
}

// A failed Cache.Recheck rejects its request, but retires the launcher only when
// the API server confirms that launcher's own class is stale. When the class is
// unchanged (the API server could not be read, or the request named the default
// and the default moved to another class), runs already holding the launcher are
// still valid, so it stays cached and open.
func TestCacheRecheckRetiresOnlyConfirmedStale(t *testing.T) {
	ctx := context.Background()
	asDefault := func(cl *aeiv1.AgentProviderClass) *aeiv1.AgentProviderClass {
		cl.Annotations = map[string]string{aeiv1.IsDefaultClassAnnotation: "true"}
		return cl
	}
	notDefault := baseClass()
	newDefault := asDefault(baseClass())
	newDefault.Name, newDefault.UID = "new-default", "uid-new-default"
	edited := asDefault(baseClass())
	edited.Spec.Parameters["endpoint"] = "https://new.router"
	recreated := asDefault(baseClass())
	recreated.UID = "uid-2"
	gone := asDefault(terminatingClass("standard"))
	gone.UID = "uid-1"
	unreadable := interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return apierrors.NewServiceUnavailable("overloaded")
		},
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return apierrors.NewServiceUnavailable("overloaded")
		},
	}
	for _, tc := range []struct {
		name    string
		objects []client.Object
		funcs   interceptor.Funcs
		retired bool
	}{
		{"api unreadable", []client.Object{asDefault(baseClass())}, unreadable, false},
		{"default moved to another class", []client.Object{notDefault, newDefault}, interceptor.Funcs{}, false},
		{"edited", []client.Object{edited}, interceptor.Funcs{}, true},
		{"recreated", []client.Object{recreated}, interceptor.Funcs{}, true},
		{"terminating", []client.Object{gone}, interceptor.Funcs{}, true},
		{"deleted", nil, interceptor.Funcs{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := &closingLauncher{}
			c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return l, nil })
			_, fp, err := c.Get(ctx, asDefault(baseClass()))
			if err != nil {
				t.Fatal(err)
			}
			api := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(tc.objects...).WithInterceptorFuncs(tc.funcs).Build()
			if err := c.Recheck(ctx, api, "", fp); !errors.Is(err, ErrClassChanged) {
				t.Fatalf("recheck = %v, want the request rejected with ErrClassChanged", err)
			}
			c.waitRetired()
			_, cached := c.Cached("standard")
			if retired := !cached && l.closed.Load() == 1; retired != tc.retired || (cached && l.closed.Load() != 0) {
				t.Fatalf("cached %v, closed %d; want retired %v", cached, l.closed.Load(), tc.retired)
			}
		})
	}
}

// Whatever retires a launcher does not wait for its Close: the lookup that
// replaces it returns the new launcher, and an eviction returns, while the old
// launcher's Close is still running.
func TestRetirementDoesNotWaitForClose(t *testing.T) {
	for _, how := range []string{"superseded", "evicted"} {
		t.Run(how, func(t *testing.T) {
			old := &slowCloser{closing: make(chan struct{}), release: make(chan struct{})}
			next := &closingLauncher{}
			c := New(func(cl *aeiv1.AgentProviderClass) (aei.Launcher, error) {
				if cl.Spec.Provider == "agent-sandbox" {
					return next, nil
				}
				return old, nil
			})
			if _, _, err := c.Get(context.Background(), baseClass()); err != nil {
				t.Fatal(err)
			}
			returned := make(chan aei.Launcher, 1)
			go func() {
				if how == "evicted" {
					c.Evict(baseClass().UID)
					returned <- nil
					return
				}
				edited := baseClass()
				edited.Spec.Provider = "agent-sandbox"
				l, _, _ := c.Get(context.Background(), edited)
				returned <- l
			}()
			<-old.closing
			select {
			case l := <-returned:
				if how == "superseded" && l != aei.Launcher(next) {
					t.Fatalf("replacing lookup returned %T, want the new launcher", l)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("%s: the caller waited for the old launcher's Close", how)
			}
			close(old.release)
			c.waitRetired()
			if n := old.closed.Load(); n != 1 {
				t.Fatalf("old launcher closed %d times, want 1", n)
			}
		})
	}
}
