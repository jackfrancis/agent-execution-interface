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
	"github.com/jackfrancis/agent-execution-interface/controller/internal/admission"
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
			// Once a check confirms the edit, the old launcher is retired: a lookup
			// with the old copy of the class builds afresh.
			confirm(t, c, edited)
			if back, _, _ := c.Get(context.Background(), baseClass()); back == old {
				t.Fatal("superseded launcher was handed out again")
			}
		})
	}
}

// A build error is not cached: the next lookup builds again. The launcher of the
// class as it was stays until a check confirms the class changed.
func TestBuildErrorIsNotCached(t *testing.T) {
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
	got, fp, err := c.Get(context.Background(), edited)
	if err != nil || builds.Load() != 2 || !fp.Matches(edited) {
		t.Fatalf("Get(edited) after the failure = %v (builds %d); want a fresh build", err, builds.Load())
	}
	confirm(t, c, edited)
	if again, _, _ := c.Get(context.Background(), baseClass()); again == old || again == got {
		t.Fatal("the launcher of the class as it was outlived a check confirming the edit")
	}
}

// confirmErr runs Cache.Recheck for class against an API server that has it, as
// a dispatch does right before using its launcher: a passing check retires every
// other launcher of the class name.
func confirmErr(c *Cache, class *aeiv1.AgentProviderClass) error {
	_, fp, err := c.Get(context.Background(), class)
	if err != nil {
		return err
	}
	s := runtime.NewScheme()
	if err := aeiv1.AddToScheme(s); err != nil {
		return err
	}
	api := fake.NewClientBuilder().WithScheme(s).WithObjects(class.DeepCopy()).Build()
	return c.Recheck(context.Background(), api, class.Name, fp)
}

func confirm(t *testing.T, c *Cache, class *aeiv1.AgentProviderClass) {
	t.Helper()
	if err := confirmErr(c, class); err != nil {
		t.Fatalf("check of the current class: %v", err)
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

// A launcher superseded by a class change is retired (closed once) when a check
// confirms the change, not on the lookup alone; the current launcher is not.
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
	if built[0].closed.Load() != 0 {
		t.Fatal("a lookup alone retired another launcher")
	}
	confirm(t, c, edited)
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
	confirm(t, c, edited)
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
	confirm(t, c, a)
	c.waitRetired()
	if shared.closed.Load() != 0 {
		t.Fatal("closed a launcher another class still holds")
	}
	b.Spec.Provider = "agent-sandbox"
	if _, _, err := c.Get(context.Background(), b); err != nil {
		t.Fatal(err)
	}
	confirm(t, c, b)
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
				if err := confirmErr(c, edited); err != nil {
					t.Error(err)
				}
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

// Whatever retires a launcher does not wait for its Close: the check that
// confirms its replacement returns, and so does an eviction, while the old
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
				if err := confirmErr(c, edited); err != nil {
					t.Error(err)
				}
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

// Requests can finish out of order. One still holding the class as it was before
// an edit gets a launcher of its own and is rejected at its check, but never
// retires the launcher a newer request has already been admitted with.
func TestOlderSnapshotDoesNotRetireCurrentLauncher(t *testing.T) {
	ctx := context.Background()
	var built []*closingLauncher
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) {
		l := &closingLauncher{}
		built = append(built, l)
		return l, nil
	})
	latest := baseClass()
	latest.Spec.Parameters["namespace"] = "latest"
	current, latestFP, err := c.Get(ctx, latest)
	if err != nil {
		t.Fatal(err)
	}
	confirm(t, c, latest)
	api := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(latest.DeepCopy()).Build()

	// The older request resumes now, with its copy from before the edit.
	older, olderFP, err := c.Get(ctx, baseClass())
	if err != nil {
		t.Fatal(err)
	}
	if older == current {
		t.Fatal("the older copy of the class was handed the current launcher")
	}
	if err := c.Recheck(ctx, api, "standard", olderFP); !errors.Is(err, ErrClassChanged) {
		t.Fatalf("check of the older copy = %v, want ErrClassChanged", err)
	}
	c.waitRetired()
	if built[0].closed.Load() != 0 {
		t.Fatal("the older request closed the current launcher")
	}
	if built[1].closed.Load() != 1 {
		t.Fatalf("the older request's own launcher closed %d times, want 1", built[1].closed.Load())
	}
	if err := c.Recheck(ctx, api, "standard", latestFP); err != nil {
		t.Fatalf("check of a run admitted on the current class: %v", err)
	}
	if fp, ok := c.Cached("standard"); !ok || fp != latestFP {
		t.Fatalf("cached %v %v, want the current launcher", fp, ok)
	}
}

// A check on a launcher that has been retired fails, even if the class has
// since gone back to exactly that spec, so a run admitted through it never starts
// on a closed launcher. A new lookup builds a fresh one that passes.
func TestRecheckOfRetiredLauncherFails(t *testing.T) {
	ctx := context.Background()
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return &closingLauncher{}, nil })
	_, fp, err := c.Get(ctx, baseClass())
	if err != nil {
		t.Fatal(err)
	}
	edited := baseClass()
	edited.Spec.Parameters["endpoint"] = "https://new.router"
	if _, _, err := c.Get(ctx, edited); err != nil {
		t.Fatal(err)
	}
	confirm(t, c, edited) // retires the launcher built from fp
	reverted := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(baseClass()).Build()
	if err := c.Recheck(ctx, reverted, "standard", fp); !errors.Is(err, ErrClassChanged) {
		t.Fatalf("check on a retired launcher = %v, want ErrClassChanged", err)
	}
	if _, fresh, err := c.Get(ctx, baseClass()); err != nil || c.Recheck(ctx, reverted, "standard", fresh) != nil {
		t.Fatalf("a fresh lookup of the reverted class did not pass its check (%v)", err)
	}
}

// A named check that already found the class gone retires the launcher on that
// read's word: no second read, which could fail and leave a launcher for a
// deleted class cached with no later event to remove it.
func TestNamedCheckRetiresOnItsOwnNotFound(t *testing.T) {
	ctx := context.Background()
	l := &closingLauncher{}
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return l, nil })
	c.Evict(baseClass().UID) // the delete event was handled first
	_, fp, err := c.Get(ctx, baseClass())
	if err != nil {
		t.Fatal(err)
	}
	var reads atomic.Int32
	api := fake.NewClientBuilder().WithScheme(classScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if reads.Add(1) == 1 {
				return cl.Get(ctx, key, obj, opts...) // not found
			}
			return apierrors.NewServiceUnavailable("overloaded")
		},
	}).Build()
	if err := c.Recheck(ctx, api, "standard", fp); !errors.Is(err, ErrClassChanged) {
		t.Fatalf("check of a deleted class = %v, want ErrClassChanged", err)
	}
	c.waitRetired()
	if _, ok := c.Cached("standard"); ok || l.closed.Load() != 1 || reads.Load() != 1 {
		t.Fatalf("cached %v, closed %d, reads %d; want retired on the one read", ok, l.closed.Load(), reads.Load())
	}
}

// panicCloser is a launcher whose Close panics.
type panicCloser struct{ builtLauncher }

func (*panicCloser) Close() error { panic("provider bug") }

// A Close that panics is contained: the manager keeps running, the launcher is no
// longer marked as retiring, and a lookup handed it afterwards is not stuck.
func TestPanickingCloseIsContained(t *testing.T) {
	bad := &panicCloser{}
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return bad, nil })
	if _, _, err := c.Get(context.Background(), baseClass()); err != nil {
		t.Fatal(err)
	}
	c.Evict(baseClass().UID)
	c.waitRetired()
	c.mu.Lock()
	left := len(c.retiring)
	c.mu.Unlock()
	if left != 0 {
		t.Fatalf("%d launchers still marked as retiring after a panicking Close", left)
	}
	other := baseClass()
	other.Name, other.UID = "other", "uid-other"
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, _, err := c.Get(ctx, other); err != nil {
		t.Fatalf("lookup after a panicking Close: %v", err)
	}
}

// A check accepts only the exact launcher its run holds. After A → B → A, the
// launcher rebuilt for A shares the first one's UID and spec, but a run still
// holding the first (retired, closed) launcher fails its check.
func TestCheckValidatesTheHeldInstance(t *testing.T) {
	ctx := context.Background()
	var built []*closingLauncher
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) {
		l := &closingLauncher{}
		built = append(built, l)
		return l, nil
	})
	_, first, err := c.Get(ctx, baseClass())
	if err != nil {
		t.Fatal(err)
	}
	edited := baseClass()
	edited.Spec.Parameters["endpoint"] = "https://new.router"
	confirm(t, c, edited)      // retires the first A launcher
	confirm(t, c, baseClass()) // back to A: a rebuilt launcher, B retired
	c.waitRetired()
	_, rebuilt, err := c.Get(ctx, baseClass())
	if err != nil || rebuilt == first || built[0].closed.Load() != 1 || len(built) != 3 {
		t.Fatalf("fixture: rebuilt %v (same entry %v), first closed %d, built %d", err, rebuilt == first, built[0].closed.Load(), len(built))
	}
	api := fake.NewClientBuilder().WithScheme(classScheme(t)).WithObjects(baseClass()).Build()
	if err := c.Recheck(ctx, api, "standard", first); !errors.Is(err, ErrClassChanged) {
		t.Fatalf("check of the retired first launcher = %v, want ErrClassChanged", err)
	}
	if err := c.Recheck(ctx, api, "standard", rebuilt); err != nil || built[2].closed.Load() != 0 {
		t.Fatalf("check of the rebuilt launcher = %v (closed %d), want it passing and open", err, built[2].closed.Load())
	}
}

// heldReader serves what reply has, but holds the reply until resume closes, so a
// test can deliver a check's API response late.
type heldReader struct {
	reply          client.Reader
	copied, resume chan struct{}
}

func (h *heldReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := h.reply.Get(ctx, key, obj, opts...)
	close(h.copied)
	<-h.resume
	return err
}

func (h *heldReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return h.reply.List(ctx, list, opts...)
}

// A check's API reply that arrives late never retires a launcher built after its
// read began. Covered both ways a check retires: a late passing reply (the class
// as it was, while a launcher for the edit is in use) and a late failing reply
// (an intermediate version, while a launcher rebuilt for the current one is in
// use).
func TestLateReplyDoesNotRetireNewerLauncher(t *testing.T) {
	ctx := context.Background()
	scheme := classScheme(t)
	edited := baseClass()
	edited.Spec.Parameters["namespace"] = "latest"

	t.Run("late passing reply", func(t *testing.T) {
		c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return &closingLauncher{}, nil })
		_, old, err := c.Get(ctx, baseClass())
		if err != nil {
			t.Fatal(err)
		}
		held := &heldReader{reply: fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseClass()).Build(),
			copied: make(chan struct{}), resume: make(chan struct{})}
		late := make(chan error, 1)
		go func() { late <- c.Recheck(ctx, held, "standard", old) }()
		<-held.copied
		// The class is edited, and a newer request gets a launcher for the edit.
		current, fp, err := c.Get(ctx, edited)
		if err != nil {
			t.Fatal(err)
		}
		close(held.resume)
		if err := <-late; err != nil {
			t.Fatalf("late reply for the class as it was: %v", err)
		}
		api := fake.NewClientBuilder().WithScheme(scheme).WithObjects(edited.DeepCopy()).Build()
		if err := c.Recheck(ctx, api, "standard", fp); err != nil {
			t.Fatalf("check of the newer request after the late reply: %v", err)
		}
		c.waitRetired()
		if current.(*closingLauncher).closed.Load() != 0 {
			t.Fatal("the late reply closed the newer launcher")
		}
	})

	t.Run("late failing reply", func(t *testing.T) {
		c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return &closingLauncher{}, nil })
		_, first, err := c.Get(ctx, baseClass())
		if err != nil {
			t.Fatal(err)
		}
		// This check's read sees the intermediate edit, but its reply is held.
		held := &heldReader{reply: fake.NewClientBuilder().WithScheme(scheme).WithObjects(edited.DeepCopy()).Build(),
			copied: make(chan struct{}), resume: make(chan struct{})}
		late := make(chan error, 1)
		go func() { late <- c.Recheck(ctx, held, "standard", first) }()
		<-held.copied
		confirm(t, c, edited)      // the edit lands and is used
		confirm(t, c, baseClass()) // then is reverted: a launcher rebuilt for A
		_, rebuilt, err := c.Get(ctx, baseClass())
		if err != nil {
			t.Fatal(err)
		}
		close(held.resume)
		if err := <-late; !errors.Is(err, ErrClassChanged) {
			t.Fatalf("late reply showing the intermediate edit = %v, want ErrClassChanged", err)
		}
		if fp, ok := c.Cached("standard"); !ok || fp != rebuilt {
			t.Fatalf("cached %v %v after the late reply; want the rebuilt launcher kept", fp, ok)
		}
	})
}

// A failed check never retires an entry that a check begun after its read has
// confirmed. The class is edited and rolled back while an older check's read is
// in flight; a newer request confirms the still-cached launcher for the restored
// class; the older reply, which saw the edit, then rejects only its own request.
func TestFailedCheckSparesEntryConfirmedSince(t *testing.T) {
	ctx := context.Background()
	scheme := classScheme(t)
	edited := baseClass()
	edited.Spec.Parameters["namespace"] = "brief-edit"
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return &closingLauncher{}, nil })
	l, fp, err := c.Get(ctx, baseClass())
	if err != nil {
		t.Fatal(err)
	}
	api := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseClass()).Build()
	if err := c.Recheck(ctx, api, "standard", fp); err != nil {
		t.Fatal(err)
	}
	// The older check reads the brief edit; its reply is held.
	held := &heldReader{reply: fake.NewClientBuilder().WithScheme(scheme).WithObjects(edited.DeepCopy()).Build(),
		copied: make(chan struct{}), resume: make(chan struct{})}
	late := make(chan error, 1)
	go func() { late <- c.Recheck(ctx, held, "standard", fp) }()
	<-held.copied
	// The edit is rolled back. A newer request gets the same cached launcher and
	// its check confirms it.
	l2, fp2, err := c.Get(ctx, baseClass())
	if err != nil || l2 != l || fp2 != fp {
		t.Fatalf("lookup after the rollback = %v, %v; want the cached launcher", fp2, err)
	}
	if err := c.Recheck(ctx, api, "standard", fp2); err != nil {
		t.Fatal(err)
	}
	close(held.resume)
	if err := <-late; !errors.Is(err, ErrClassChanged) {
		t.Fatalf("older check that saw the edit = %v, want ErrClassChanged", err)
	}
	c.waitRetired()
	if err := c.Recheck(ctx, api, "standard", fp2); err != nil || l.(*closingLauncher).closed.Load() != 0 {
		t.Fatalf("newer request's start check = %v, close calls %d; want it to pass on an open launcher", err, l.(*closingLauncher).closed.Load())
	}

	// Without a newer confirmation, the same late reply does retire the entry.
	c2 := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return &closingLauncher{}, nil })
	stale, sfp, err := c2.Get(ctx, baseClass())
	if err != nil {
		t.Fatal(err)
	}
	editedAPI := fake.NewClientBuilder().WithScheme(scheme).WithObjects(edited.DeepCopy()).Build()
	if err := c2.Recheck(ctx, editedAPI, "standard", sfp); !errors.Is(err, ErrClassChanged) {
		t.Fatalf("check against the edit = %v, want ErrClassChanged", err)
	}
	c2.waitRetired()
	if _, ok := c2.Cached("standard"); ok || stale.(*closingLauncher).closed.Load() != 1 {
		t.Fatal("an unconfirmed entry the API server shows stale was not retired")
	}
}

// A lease holds a launcher open: retiring it (a check that confirms an edit, or
// the class's deletion) drops the entry at once, but the launcher is closed only
// when its last lease is released, and never while an entry still holds it.
func TestLeaseDefersClose(t *testing.T) {
	ctx := context.Background()
	scheme := classScheme(t)
	edited := baseClass()
	edited.Spec.Parameters["namespace"] = "edited"
	newCache := func() *Cache {
		return New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return &closingLauncher{}, nil })
	}
	api := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseClass()).Build()
	lease := func(t *testing.T, c *Cache) (*closingLauncher, Fingerprint, func()) {
		t.Helper()
		l, fp, err := c.Get(ctx, baseClass())
		if err != nil {
			t.Fatal(err)
		}
		release, err := c.Lease(ctx, api, "standard", fp)
		if err != nil || release == nil {
			t.Fatalf("Lease = %v (release %v)", err, release != nil)
		}
		return l.(*closingLauncher), fp, release
	}
	closes := func(c *Cache, l *closingLauncher) int32 { c.waitRetired(); return l.closed.Load() }

	t.Run("retired by an edit", func(t *testing.T) {
		c := newCache()
		l, fp, release := lease(t, c)
		confirm(t, c, edited)
		if n := closes(c, l); n != 0 {
			t.Fatalf("leased launcher closed %d times when retired", n)
		}
		if err := c.Recheck(ctx, api, "standard", fp); !errors.Is(err, ErrClassChanged) {
			t.Fatalf("check of the retired entry = %v; a lease must not keep it cached", err)
		}
		release()
		release()
		if n := closes(c, l); n != 1 {
			t.Fatalf("close calls after release = %d, want 1", n)
		}
	})
	t.Run("evicted", func(t *testing.T) {
		c := newCache()
		l, _, release := lease(t, c)
		c.Evict(baseClass().UID)
		if n := closes(c, l); n != 0 {
			t.Fatalf("leased launcher closed %d times on eviction", n)
		}
		release()
		if n := closes(c, l); n != 1 {
			t.Fatalf("close calls after release = %d, want 1", n)
		}
	})
	t.Run("two leases", func(t *testing.T) {
		c := newCache()
		l, fp, first := lease(t, c)
		second, err := c.Lease(ctx, api, "standard", fp)
		if err != nil {
			t.Fatal(err)
		}
		confirm(t, c, edited)
		first()
		if n := closes(c, l); n != 0 {
			t.Fatalf("closed %d times with a lease still held", n)
		}
		second()
		if n := closes(c, l); n != 1 {
			t.Fatalf("close calls after the last release = %d, want 1", n)
		}
	})
	t.Run("still cached", func(t *testing.T) {
		c := newCache()
		l, fp, release := lease(t, c)
		release()
		if n := closes(c, l); n != 0 {
			t.Fatalf("a cached launcher was closed %d times when its lease was released", n)
		}
		if got, ok := c.Cached("standard"); !ok || got != fp {
			t.Fatal("releasing a lease dropped the entry")
		}
	})
	t.Run("failed lease holds nothing", func(t *testing.T) {
		c := newCache()
		got, fp, err := c.Get(ctx, baseClass())
		if err != nil {
			t.Fatal(err)
		}
		editedAPI := fake.NewClientBuilder().WithScheme(scheme).WithObjects(edited.DeepCopy()).Build()
		release, err := c.Lease(ctx, editedAPI, "standard", fp)
		if !errors.Is(err, ErrClassChanged) || release != nil {
			t.Fatalf("Lease against an edit = %v (release %v), want ErrClassChanged and none", err, release != nil)
		}
		if n := closes(c, got.(*closingLauncher)); n != 1 {
			t.Fatalf("close calls = %d; a failed lease must not hold the stale launcher open", n)
		}
	})
}

// gatedReader pauses each Get before it reads, until resume closes, so the read
// sees whatever the API server holds by then.
type gatedReader struct {
	reply           client.Reader
	reached, resume chan struct{}
}

func (g *gatedReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	close(g.reached)
	<-g.resume
	return g.reply.Get(ctx, key, obj, opts...)
}

func (g *gatedReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return g.reply.List(ctx, list, opts...)
}

// A passing reply never retires a launcher that a check begun after its read
// has confirmed. During an A → B → A rollback, a check whose reply read B
// arrives after another check confirmed the restored A: the B reply conflicts
// with that newer confirmation, so it fails its own request and retires nothing.
// The A launcher stays open for the run admitted on it, and the next check of A
// retires the B launcher.
func TestLatePassSparesEntryConfirmedSince(t *testing.T) {
	ctx := context.Background()
	scheme := classScheme(t)
	api := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseClass()).Build()
	roll := func(ns string) *aeiv1.AgentProviderClass {
		t.Helper()
		cl, err := Resolve(ctx, api, "standard")
		if err != nil {
			t.Fatal(err)
		}
		cl.Spec.Parameters["namespace"] = ns
		if err := api.Update(ctx, cl); err != nil {
			t.Fatal(err)
		}
		return cl
	}
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return &closingLauncher{}, nil })
	la, fpA, err := c.Get(ctx, baseClass())
	if err != nil {
		t.Fatal(err)
	}
	// A's check begins; its read reaches the API server only after the rollback.
	slowA := &gatedReader{reply: api, reached: make(chan struct{}), resume: make(chan struct{})}
	aDone := make(chan error, 1)
	go func() { aDone <- c.Recheck(ctx, slowA, "standard", fpA) }()
	<-slowA.reached
	// The class is edited to B; a B request's check reads B, and its reply is held.
	lb, fpB, err := c.Get(ctx, roll("intermediate"))
	if err != nil {
		t.Fatal(err)
	}
	heldB := &heldReader{reply: api, copied: make(chan struct{}), resume: make(chan struct{})}
	bDone := make(chan error, 1)
	go func() { bDone <- c.Recheck(ctx, heldB, "standard", fpB) }()
	<-heldB.copied
	// Rolled back to A: A's check reads the restored class and admits its run.
	roll(baseClass().Spec.Parameters["namespace"])
	close(slowA.resume)
	if err := <-aDone; err != nil {
		t.Fatalf("restored A: %v", err)
	}
	close(heldB.resume)
	if err := <-bDone; !errors.Is(err, ErrClassChanged) {
		t.Fatalf("late B reply after A was confirmed = %v, want ErrClassChanged", err)
	}
	c.waitRetired()
	if la.(*closingLauncher).closed.Load() != 0 {
		t.Fatal("the late B reply closed the confirmed A launcher")
	}
	release, err := c.Lease(ctx, api, "standard", fpA)
	if err != nil {
		t.Fatalf("start check of the admitted A run: %v", err)
	}
	release()
	c.waitRetired()
	if la.(*closingLauncher).closed.Load() != 0 || lb.(*closingLauncher).closed.Load() != 1 {
		t.Fatalf("after A's start check: A closed %d, B closed %d; want 0 and 1",
			la.(*closingLauncher).closed.Load(), lb.(*closingLauncher).closed.Load())
	}
}

// TestLookupKeepsLifecycleWithItsLauncher: the lifecycle Declaration Lookup returns
// is the cached launcher's own. An unchanged class gets the same one back, so an
// answer the provider gave is kept; an edited, recreated or rebuilt class gets a
// fresh one with its new launcher.
func TestLookupKeepsLifecycleWithItsLauncher(t *testing.T) {
	var builds atomic.Int64
	c := New(recordingBuilder(&builds))
	first, err := c.Lookup(context.Background(), baseClass())
	if err != nil {
		t.Fatal(err)
	}
	if first.Lifecycle == nil {
		t.Fatal("Lookup returned no lifecycle declaration")
	}
	again, err := c.Lookup(context.Background(), baseClass())
	if err != nil {
		t.Fatal(err)
	}
	if again.Launcher != first.Launcher || again.Lifecycle != first.Lifecycle {
		t.Fatal("unchanged class: want the same launcher and the same declaration")
	}

	rebound := baseClass()
	rebound.Spec.Provider = "agent-substrate"
	recreated := baseClass()
	recreated.UID = "uid-2"
	seen := map[any]bool{first.Lifecycle: true}
	for _, cl := range []*aeiv1.AgentProviderClass{rebound, recreated} {
		b, err := c.Lookup(context.Background(), cl)
		if err != nil {
			t.Fatal(err)
		}
		if b.Launcher == first.Launcher || seen[b.Lifecycle] {
			t.Fatalf("class %s on %s: reused a launcher or declaration built for another revision", cl.UID, cl.Spec.Provider)
		}
		seen[b.Lifecycle] = true
	}

	// An entry dropped (here, evicted) and built again for the same revision gets a
	// new launcher, and with it a new declaration.
	before, _ := c.Lookup(context.Background(), recreated)
	c.Evict(recreated.UID)
	after, err := c.Lookup(context.Background(), recreated)
	if err != nil {
		t.Fatal(err)
	}
	if after.Launcher == before.Launcher || after.Lifecycle == before.Lifecycle {
		t.Fatal("rebuilt launcher kept the old launcher's declaration")
	}
}

// lookupLauncher is a closable launcher whose Lifecycle blocks until gate is
// closed. It records whether it was closed while Lifecycle was still running.
type lookupLauncher struct {
	closingLauncher
	gate       chan struct{}
	inLookup   atomic.Bool
	lookups    atomic.Int32
	closedMid  atomic.Bool
	lookupDone chan struct{}
}

func (l *lookupLauncher) Lifecycle() aei.Lifecycle {
	l.lookups.Add(1)
	l.inLookup.Store(true)
	<-l.gate
	l.inLookup.Store(false)
	close(l.lookupDone)
	return aei.Lifecycle{}
}

func (l *lookupLauncher) Close() error {
	if l.inLookup.Load() {
		l.closedMid.Store(true)
	}
	return l.closingLauncher.Close()
}

var perRunRequirement = aeiv1.Requirements{RuntimeLifecycle: aeiv1.RuntimeLifecyclePerRun}

// TestLifecycleLookupHoldsLauncher: a launcher retired while its Lifecycle call
// is running is not closed until the call returns, even though every admission
// waiting on it has given up; it is closed once the call returns.
func TestLifecycleLookupHoldsLauncher(t *testing.T) {
	old := admission.LookupTimeout
	admission.LookupTimeout = 20 * time.Millisecond
	defer func() { admission.LookupTimeout = old }()

	l := &lookupLauncher{gate: make(chan struct{}), lookupDone: make(chan struct{})}
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return l, nil })
	b, err := c.Lookup(context.Background(), baseClass())
	if err != nil {
		t.Fatal(err)
	}
	if err := admission.CheckLifecycle(context.Background(), baseClass(), b.Lifecycle, perRunRequirement); err == nil {
		t.Fatal("admitted before the provider answered")
	}
	c.Evict(baseClass().UID) // retired mid-call; the waiting admission is gone
	c.waitRetired()
	if l.closed.Load() != 0 {
		t.Fatal("launcher closed while its Lifecycle call was running")
	}
	close(l.gate)
	<-l.lookupDone
	deadline := time.Now().Add(5 * time.Second)
	for l.closed.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("launcher never closed after its Lifecycle call returned")
		}
		time.Sleep(time.Millisecond)
	}
	if l.closedMid.Load() {
		t.Fatal("Close ran before Lifecycle returned")
	}
}

// TestLifecycleLookupSkipsClosedLauncher: a launcher retired and closed before
// any admission asked for its lifecycle is never called; the admission is told
// to retry.
func TestLifecycleLookupSkipsClosedLauncher(t *testing.T) {
	l := &lookupLauncher{gate: make(chan struct{}), lookupDone: make(chan struct{})}
	close(l.gate)
	c := New(func(*aeiv1.AgentProviderClass) (aei.Launcher, error) { return l, nil })
	b, err := c.Lookup(context.Background(), baseClass())
	if err != nil {
		t.Fatal(err)
	}
	c.Evict(baseClass().UID)
	c.waitRetired()
	err = admission.CheckLifecycle(context.Background(), baseClass(), b.Lifecycle, perRunRequirement)
	var ae *admission.Error
	if !errors.As(err, &ae) || !ae.Temporary {
		t.Fatalf("CheckLifecycle on a closed launcher = %v, want a temporary error", err)
	}
	if got := l.lookups.Load(); got != 0 {
		t.Fatalf("Lifecycle called %d times on a closed launcher", got)
	}
}
