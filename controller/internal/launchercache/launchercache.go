// Package launchercache holds the provider launchers the controller builds from
// AgentProviderClasses. Building a launcher can be costly (in-cluster clients, a
// registry resolver, an ate-api connection), so the controller reuses one per
// class, but a launcher is only ever reused for the exact class object and spec it
// was built from: an edit to the class (its provider, parameters, identity grants,
// isolation, …) or a delete-and-recreate under the same name builds a fresh
// launcher on the next lookup, without a manager restart.
//
// The dispatch handler, the AgentRun reconciler and the AgentApp warmer all use
// it, so the three paths that turn a class into a launcher agree on when a cached
// launcher is still valid, which class is available (Resolve), and how a class is
// confirmed unchanged right before it is used (Recheck).
package launchercache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	crcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/admission"
)

// ErrClassChanged reports that a provider class was deleted, recreated, edited or
// began terminating between the lookup a dispatch was admitted against and the
// dispatch itself. Nothing was started; the caller can resolve the class again
// and retry.
var ErrClassChanged = errors.New("provider class changed during dispatch; nothing was started, retry")

// ErrClassTerminating reports that the named provider class is being deleted. A
// class held by a finalizer stays readable, with its UID and spec, until the
// finalizer is removed; it is unavailable for new runs from the moment deletion
// begins.
var ErrClassTerminating = errors.New("provider class is being deleted")

// ErrNoDefaultClass reports that a run names no provider class and no live class
// is annotated as the cluster default.
var ErrNoDefaultClass = errors.New("no providerClassName and no default AgentProviderClass")

// Unavailable reports whether err, from Resolve or ResolveConfirmed, says the class
// is absent (not found, or no default) or being deleted, as opposed to unreadable
// (the API server unreachable or overloaded, a canceled context). Only the former
// is grounds to fail a run for good; the latter is worth retrying.
func Unavailable(err error) bool {
	return apierrors.IsNotFound(err) || errors.Is(err, ErrClassTerminating) || errors.Is(err, ErrNoDefaultClass)
}

// Fingerprint identifies one incarnation of a provider class (its UID) and the
// exact spec content a launcher was built from (a SHA-256 of the spec).
//
// The spec hash is used rather than metadata.generation so the key depends only on
// what the class says, not on the API server populating generation (clients that
// do not, such as test fakes, would otherwise always reuse), and so every spec
// field the admin can edit is covered whether or not the launcher reads it today.
// Metadata (labels, annotations) is deliberately excluded: no launcher is built
// from it, and the default-class annotation only decides which class a request
// resolves to, which Resolve and Recheck decide afresh.
//
// A fingerprint returned by Cache.Get also names the cache entry, so the exact
// launcher instance, it came from: Cache.Recheck accepts only that entry, not a
// later launcher rebuilt for the same UID and spec after the first was retired.
type Fingerprint struct {
	UID  types.UID
	Spec string

	entry uint64 // the Cache entry it came from; 0 for one made by Of
}

// key is fp without its entry: what identifies the class incarnation and spec.
func (fp Fingerprint) key() Fingerprint { return Fingerprint{UID: fp.UID, Spec: fp.Spec} }

// Of returns the fingerprint of class.
func Of(class *aeiv1.AgentProviderClass) (Fingerprint, error) {
	b, err := json.Marshal(class.Spec) // map keys are sorted, so this is deterministic
	if err != nil {
		return Fingerprint{}, err
	}
	sum := sha256.Sum256(b)
	return Fingerprint{UID: class.UID, Spec: hex.EncodeToString(sum[:])}, nil
}

// Matches reports whether class is the same incarnation, with the same spec, as
// the one fp was taken from, and is not being deleted. A nil class (deleted)
// never matches.
func (fp Fingerprint) Matches(class *aeiv1.AgentProviderClass) bool {
	if class == nil || terminating(class) {
		return false
	}
	got, err := Of(class)
	return err == nil && got == fp.key()
}

func terminating(class *aeiv1.AgentProviderClass) bool {
	return class.DeletionTimestamp != nil
}

// Resolve returns the named provider class from r, or the cluster default (the
// class annotated agents.x-k8s.io/is-default-class=true) when name is empty. A
// class whose deletion is in progress is unavailable: the named lookup returns
// ErrClassTerminating, and a terminating default is skipped.
func Resolve(ctx context.Context, r client.Reader, name string) (*aeiv1.AgentProviderClass, error) {
	if name != "" {
		var c aeiv1.AgentProviderClass
		if err := r.Get(ctx, types.NamespacedName{Name: name}, &c); err != nil {
			return nil, err
		}
		if terminating(&c) {
			return nil, ErrClassTerminating
		}
		return &c, nil
	}
	var list aeiv1.AgentProviderClassList
	if err := r.List(ctx, &list); err != nil {
		return nil, err
	}
	for i := range list.Items {
		if list.Items[i].Annotations[aeiv1.IsDefaultClassAnnotation] == "true" && !terminating(&list.Items[i]) {
			return &list.Items[i], nil
		}
	}
	return nil, ErrNoDefaultClass
}

// ResolveConfirmed is Resolve from cache, where a failed lookup is confirmed
// against api before it is returned: just after a class is recreated under the
// same name, the API server can already serve the new class while the informer
// cache still holds the deleted (or terminating) one, and a run must not be
// rejected for what only the cache says. A successful cached lookup is returned
// as is; the final Recheck against api catches one that is out of date. A nil api
// (or api == cache) skips the confirmation.
func ResolveConfirmed(ctx context.Context, cache, api client.Reader, name string) (*aeiv1.AgentProviderClass, error) {
	c, err := Resolve(ctx, cache, name)
	if err == nil || api == nil || sameValue(api, cache) || ctx.Err() != nil {
		return c, err
	}
	return Resolve(ctx, api, name)
}

// sameValue reports whether a and b are the same value, without panicking on a
// value that is not comparable (an interface field holding a slice, say): such a
// value is never reported the same as anything.
func sameValue(a, b any) bool {
	return reflect.ValueOf(a).Comparable() && a == b
}

// Recheck resolves the class again from r, exactly as the run named it (name, or
// the default when empty), and returns ErrClassChanged unless it is the same live
// incarnation with the same spec that fp was taken from. Pass the manager's
// uncached API reader, so a change the API server has already committed is seen
// even while the informer cache still holds the old object.
func Recheck(ctx context.Context, r client.Reader, name string, fp Fingerprint) error {
	fresh, err := Resolve(ctx, r, name)
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		return fmt.Errorf("%w: %v", ErrClassChanged, err)
	}
	if !fp.Matches(fresh) {
		return ErrClassChanged
	}
	return nil
}

// Builder builds the launcher for a class.
type Builder func(*aeiv1.AgentProviderClass) (aei.Launcher, error)

// DefaultBuild builds a class's launcher from the provider registry.
func DefaultBuild(class *aeiv1.AgentProviderClass) (aei.Launcher, error) {
	return aei.Build(class.Spec.Provider, aei.Config{Params: class.Spec.Parameters})
}

// Cache holds the launchers built from provider classes, one per class
// incarnation and spec (Fingerprint). It is safe for concurrent use. One Cache is
// meant to be shared by every path in a manager that builds launchers from
// classes (the dispatch handler and both reconcilers), so one class has one
// launcher and EvictOnDeletion keeps one cache clean.
//
// A lookup (Get) never displaces another entry: requests can finish out of order,
// and one still holding an older copy of a class must not retire the launcher a
// newer request has already dispatched runs through. An entry is retired only
// when the API server confirms the class it was built from is stale (gone,
// recreated, edited or terminating): when a check (Recheck) reads the class and
// finds a different incarnation or spec, or none, and when the class is deleted
// (Evict). Retiring drops the entry and, if the launcher implements io.Closer
// and no other entry holds the same launcher, closes it on a goroutine of its
// own, so whatever retired it does not wait for Close; a panicking Close is
// recovered and logged. A factory may hand the same launcher to several classes;
// it is closed only once the last class holding it lets go, and while it is
// being closed no class is given it: a lookup that builds it again waits for
// Close to return (or its context to end) and builds again. A launcher whose
// value cannot be compared, or does not equal itself (so sharing cannot be ruled
// out), is never closed. A check on a launcher that has been retired fails, even
// if a launcher has since been rebuilt for the same UID and spec, so a run
// admitted through it never starts on it. A check retires only entries that
// existed before its read began, so a reply that arrives late can never retire a
// launcher built since, and a failed check never retires an entry that a check
// begun after its read has since confirmed.
//
// A run takes a lease (Lease) when its final check passes, and the launcher is
// not closed, even once retired, until every lease on it is released: the plane
// releases a run's lease after its last call to the provider, so no call it
// makes is cut off by Close. Runs that hold no lease (a launcher used outside the
// plane) keep their reference too, so Close should still let calls in flight
// finish: a provider that holds a resource (the agent-substrate provider's
// ate-api connection) keeps serving them and releases it once the last of them
// finishes. aei.Launcher itself has no close hook; a launcher without Close is
// left to the garbage collector once its last run ends.
type Cache struct {
	build Builder

	mu      sync.Mutex
	entries map[Fingerprint]entry
	// seq orders entries and checks: each entry, and each check's read, takes the
	// next value, so a check can tell the entries it may judge (older than its
	// read) from those built since.
	seq uint64
	// retiring holds the launchers being closed, each with a channel closed once
	// Close has returned. Only keyable launchers are ever retired, so only they
	// are keys.
	retiring map[aei.Launcher]chan struct{}
	// holds counts the unreleased leases on each launcher. A held launcher is
	// never closed; the last release closes it if no entry holds it either. Only
	// keyable launchers are counted (the others are never closed).
	holds   map[aei.Launcher]int
	closers sync.WaitGroup // Close calls in progress
}

type entry struct {
	name      string // the class name
	launcher  aei.Launcher
	lifecycle *admission.Declaration // the launcher's declared lifecycle
	seq       uint64                 // when the entry was cached
	checked   uint64                 // when a check last confirmed it; 0 if none has
}

// Built is a launcher as the cache built it from one class incarnation and spec.
type Built struct {
	Launcher aei.Launcher
	// Fingerprint is what the launcher was built from, naming its entry; pass it
	// to Recheck and Lease.
	Fingerprint Fingerprint
	// Lifecycle is the launcher's declared runtime lifecycle, which admission
	// checks a run's requirements against. It belongs to this launcher alone: it
	// is read once and kept while the launcher is cached, and a rebuilt launcher
	// gets a fresh one.
	Lifecycle *admission.Declaration
}

// settledBefore reports whether nothing about e is newer than a check begun at
// began: it was cached before that check's read, and no check has confirmed it
// since. Only such an entry may be retired on that check's word.
func (e entry) settledBefore(began uint64) bool {
	return e.seq < began && e.checked < began
}

// New returns an empty cache that builds launchers with build (nil: DefaultBuild).
func New(build Builder) *Cache {
	if build == nil {
		build = DefaultBuild
	}
	return &Cache{build: build, entries: map[Fingerprint]entry{}, retiring: map[aei.Launcher]chan struct{}{}, holds: map[aei.Launcher]int{}}
}

// Get returns the launcher for class, building it when the cache holds none for
// this class's UID and spec, and the fingerprint the launcher was built from.
// Pass that fingerprint to Recheck immediately before dispatching, so a class
// edited or deleted since it was resolved is not used. Get retires nothing. A
// build error is returned and nothing is cached, so the next call tries again.
// Get waits only if the builder hands back a launcher that is being closed; it
// gives up when ctx is done, returning ctx's error.
func (c *Cache) Get(ctx context.Context, class *aeiv1.AgentProviderClass) (aei.Launcher, Fingerprint, error) {
	b, err := c.Lookup(ctx, class)
	return b.Launcher, b.Fingerprint, err
}

// Lookup is Get, returning the cached launcher together with its Lifecycle.
func (c *Cache) Lookup(ctx context.Context, class *aeiv1.AgentProviderClass) (Built, error) {
	fp, err := Of(class)
	if err != nil {
		return Built{}, err
	}
	for {
		b, closing, err := c.get(class, fp)
		if closing == nil {
			return b, err
		}
		// The builder handed back a launcher that is being closed (a singleton
		// another class just let go): wait for that to finish, then build again.
		select {
		case <-closing:
		case <-ctx.Done():
			return Built{}, context.Cause(ctx)
		}
	}
}

// get is one attempt of Lookup. It returns the launcher, its fingerprint naming
// its entry, and its lifecycle. It returns a non-nil closing channel, and caches
// nothing, when the launcher it built is being retired.
func (c *Cache) get(class *aeiv1.AgentProviderClass, fp Fingerprint) (_ Built, closing <-chan struct{}, _ error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[fp]; ok {
		fp.entry = e.seq
		return Built{Launcher: e.launcher, Fingerprint: fp, Lifecycle: e.lifecycle}, nil, nil
	}
	l, err := c.build(class)
	if err != nil {
		return Built{}, nil, err
	}
	if done := c.retiringLocked(l); done != nil {
		return Built{}, done, nil
	}
	c.seq++
	fp.entry = c.seq
	e := entry{name: class.Name, launcher: l, lifecycle: admission.NewDeclaration(l, c.holdFor(fp, l)), seq: c.seq}
	c.entries[fp.key()] = e
	return Built{Launcher: l, Fingerprint: fp, Lifecycle: e.lifecycle}, nil, nil
}

// Recheck is the package-level Recheck, which also keeps the cache in step with
// what the API server says. fp must come from Get.
//   - When the check passes, fp is the class as it is now, so every other
//     launcher of that class name is stale and is retired, and fp's entry is
//     recorded as confirmed by this check. A check whose own
//     entry has been retired fails with ErrClassChanged instead, and retires
//     nothing: so a run never starts on a closed launcher, even one whose UID and
//     spec a rebuilt launcher shares.
//   - When the check fails, the request is rejected. The launcher built from fp
//     is retired too, but only if the API server confirms that launcher's own
//     class is stale. For a named check the read the check already made decides:
//     the class is not found, terminating, or a different incarnation or spec.
//     For a check of the default class that resolved another class (the default
//     moved) or none, the class is read again by its own name.
//
// Either way a check retires only entries that existed before its read began,
// and only ones that no check begun since has confirmed. A passing reply that
// finds another launcher of the class confirmed by a check begun after its own
// read conflicts with that newer confirmation, which may have read a newer
// version: it retires nothing and fails its own request with ErrClassChanged
// (the class changed while it was checked; the caller retries). A reply
// that arrives late (after a newer check, or after a launcher was built for a
// newer version of the class) says nothing about what was built or confirmed
// since, and must not retire it: the class can be edited and rolled back while an
// older read is in flight, and the rolled-back launcher a newer check confirmed
// is current.
//
// A check can fail while the launcher's class is unchanged (the API server could
// not be read, or the default moved to another class). Then only the request is
// rejected; runs already holding the launcher are still valid, and it stays. A
// failed check also removes an entry a lookup inserted after EvictOnDeletion had
// already handled its class's deletion, which no later event would remove.
func (c *Cache) Recheck(ctx context.Context, r client.Reader, name string, fp Fingerprint) error {
	_, err := c.check(ctx, r, name, fp, false)
	return err
}

// Lease is Recheck for the check made right before a run starts: when the check
// passes it also holds fp's launcher open, so it is not closed, even if it is
// retired meanwhile, until release is called. Call release once the run has made
// its last call to the provider (control.WithStartLease does). release is safe to
// call more than once; it is nil when the check fails.
func (c *Cache) Lease(ctx context.Context, r client.Reader, name string, fp Fingerprint) (release func(), err error) {
	return c.check(ctx, r, name, fp, true)
}

// check is Recheck, taking a lease when hold is set and the check passes.
func (c *Cache) check(ctx context.Context, r client.Reader, name string, fp Fingerprint, hold bool) (func(), error) {
	began := c.next()
	fresh, err := Resolve(ctx, r, name)
	if err == nil && fp.Matches(fresh) {
		release, res := c.pass(fresh.Name, fp, began, hold)
		switch res {
		case ownRetired:
			return nil, fmt.Errorf("%w: its launcher was retired", ErrClassChanged)
		case conflicted:
			return nil, fmt.Errorf("%w: it changed while it was checked", ErrClassChanged)
		}
		return release, nil
	}
	if c.staleAfter(ctx, r, name, fp, fresh, err) {
		c.remove(func(k Fingerprint, e entry) bool { return k == fp.key() && e.settledBefore(began) })
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %v", ErrClassChanged, err)
	}
	return nil, ErrClassChanged
}

// passResult is what pass made of a passing reply.
type passResult int

const (
	passed     passResult = iota
	ownRetired            // fp's own entry is no longer cached
	conflicted            // another entry was confirmed by a newer check
)

// next takes the next value of the cache's sequence.
func (c *Cache) next() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	return c.seq
}

// pass records a check, begun at began, that found fp current. It changes
// nothing if fp's own entry is no longer cached (ownRetired), or if another entry
// for the class name was confirmed by a check begun after this one's read
// (conflicted): that check may have read a newer version. Otherwise it marks
// fp's entry confirmed, retires every other entry for the class name that is
// settled before the check's read, and, when hold is set, takes a lease on fp's
// launcher and returns its release.
func (c *Cache) pass(name string, fp Fingerprint, began uint64, hold bool) (func(), passResult) {
	c.mu.Lock()
	own, ok := c.entries[fp.key()]
	if !ok || own.seq != fp.entry {
		c.mu.Unlock()
		return nil, ownRetired
	}
	for k, e := range c.entries {
		if e.name == name && k != fp.key() && e.checked >= began {
			c.mu.Unlock()
			return nil, conflicted
		}
	}
	c.seq++
	own.checked = c.seq
	c.entries[fp.key()] = own
	var release func()
	if hold {
		release = c.holdLocked(own.launcher)
	}
	var removed []aei.Launcher
	for k, e := range c.entries {
		if e.name == name && k != fp.key() && e.settledBefore(began) {
			delete(c.entries, k)
			removed = append(removed, e.launcher)
		}
	}
	retiring := c.beginRetireLocked(removed...)
	c.mu.Unlock()
	c.finishRetire(retiring)
	return release, passed
}

// holdLocked takes a lease on l and returns its release. A launcher that is not
// keyable is never closed, so its lease holds nothing. c.mu must be held.
func (c *Cache) holdLocked(l aei.Launcher) func() {
	if !keyable(l) {
		return func() {}
	}
	c.holds[l]++
	return sync.OnceFunc(func() {
		c.mu.Lock()
		if c.holds[l]--; c.holds[l] <= 0 {
			delete(c.holds, l)
		}
		retiring := c.beginRetireLocked(l) // closes it only if it was retired and this was its last lease
		c.mu.Unlock()
		c.finishRetire(retiring)
	})
}

// holdFor returns the hold the lifecycle Declaration of fp's entry, built with
// launcher l, takes around its provider call: a lease like a run's, so l is not
// closed while Lifecycle runs, even if the entry is retired meanwhile. It is
// refused once l is retired and nothing holds it (it is being closed, or has
// been). A launcher that is not keyable is never closed, so it is always granted
// and holds nothing.
func (c *Cache) holdFor(fp Fingerprint, l aei.Launcher) admission.Hold {
	return func() (func(), bool) {
		if !keyable(l) {
			return func() {}, true
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if e, ok := c.entries[fp.key()]; (ok && e.seq == fp.entry) || c.holds[l] > 0 {
			return c.holdLocked(l), true
		}
		return nil, false
	}
}

// staleAfter reports whether a failed check (its resolved class fresh, or its
// error err) confirms that the class the entry for fp was built from is stale.
// A read that fails confirms nothing.
func (c *Cache) staleAfter(ctx context.Context, r client.Reader, name string, fp Fingerprint, fresh *aeiv1.AgentProviderClass, err error) bool {
	c.mu.Lock()
	e, ok := c.entries[fp.key()]
	c.mu.Unlock()
	if !ok {
		return false
	}
	switch {
	case err == nil && fresh.Name == e.name:
		return true // the same class, but not fp (Matches failed)
	case name != "" && (apierrors.IsNotFound(err) || errors.Is(err, ErrClassTerminating)):
		return true // the named read already found the class gone or terminating
	case name != "":
		return false // the named read failed: unconfirmed
	}
	// The default resolved to another class, or to none: read this one.
	var cl aeiv1.AgentProviderClass
	gerr := r.Get(ctx, types.NamespacedName{Name: e.name}, &cl)
	if apierrors.IsNotFound(gerr) {
		return true
	}
	return gerr == nil && !fp.Matches(&cl)
}

// Evict retires every launcher built from the class incarnation uid. It keys on
// the UID, not the name, so a late deletion of an old incarnation never evicts the
// launcher of a class recreated under its name.
func (c *Cache) Evict(uid types.UID) {
	if uid == "" {
		return
	}
	c.remove(func(fp Fingerprint, _ entry) bool { return fp.UID == uid })
}

// remove retires every entry match selects.
func (c *Cache) remove(match func(Fingerprint, entry) bool) {
	var removed []aei.Launcher
	c.mu.Lock()
	for fp, e := range c.entries {
		if match(fp, e) {
			delete(c.entries, fp)
			removed = append(removed, e.launcher)
		}
	}
	retiring := c.beginRetireLocked(removed...)
	c.mu.Unlock()
	c.finishRetire(retiring)
}

// Cached reports the fingerprint of the newest launcher cached for the class
// name.
func (c *Cache) Cached(name string) (Fingerprint, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var (
		newest Fingerprint
		seq    uint64
	)
	for fp, e := range c.entries {
		if e.name == name && e.seq > seq {
			newest, seq = fp, e.seq
		}
	}
	newest.entry = seq
	return newest, seq > 0
}

// beginRetireLocked marks each launcher in ls that may be closed (see
// unheldLocked), and is not already being closed, as retiring, and returns them.
// Until finishRetire closes them, Get gives none of them to a class. c.mu must be
// held.
func (c *Cache) beginRetireLocked(ls ...aei.Launcher) []aei.Launcher {
	var out []aei.Launcher
	for _, l := range ls {
		u := c.unheldLocked(l)
		if u == nil {
			continue
		}
		if _, ok := c.retiring[u]; ok {
			continue
		}
		c.retiring[u] = make(chan struct{})
		out = append(out, u)
	}
	return out
}

// finishRetire closes the launchers beginRetireLocked returned on a goroutine of
// its own, then lets lookups waiting on them go on. Whatever retired them does
// not wait, so a slow Close never holds a request, a reconcile or the informer.
// c.mu must not be held.
func (c *Cache) finishRetire(ls []aei.Launcher) {
	if len(ls) == 0 {
		return
	}
	c.closers.Add(1)
	go func() {
		defer c.closers.Done()
		for _, l := range ls {
			retire(l)
			c.mu.Lock()
			done := c.retiring[l]
			delete(c.retiring, l)
			c.mu.Unlock()
			close(done)
		}
	}()
}

// waitRetired waits until every Close started so far has returned (for tests).
func (c *Cache) waitRetired() { c.closers.Wait() }

// retiringLocked returns the channel closed when l has finished closing, or nil
// if l is not being closed. c.mu must be held.
func (c *Cache) retiringLocked(l aei.Launcher) <-chan struct{} {
	if !keyable(l) {
		return nil // never retired, so never a key (and indexing could panic)
	}
	if done, ok := c.retiring[l]; ok {
		return done
	}
	return nil
}

// unheldLocked returns l if it may be closed: no entry and no lease still holds
// it, and l is keyable, so that could be checked. c.mu must be held.
func (c *Cache) unheldLocked(l aei.Launcher) aei.Launcher {
	if !keyable(l) || c.holds[l] > 0 {
		return nil
	}
	for _, e := range c.entries {
		if e.launcher == l { // safe: l is comparable, so == cannot panic
			return nil
		}
	}
	return l
}

// keyable reports whether l can be compared and used as a map key reliably: its
// value (including what its interface fields hold, not just its type) is
// comparable, so == cannot panic, and it equals itself, which a value holding a
// NaN does not, so a map entry under it could never be found again. The same
// guard as control's providerKey.
func keyable(l aei.Launcher) bool {
	if l == nil {
		return false
	}
	v := reflect.ValueOf(l)
	return v.Comparable() && v.Equal(v)
}

// retire closes a launcher that supports it (see Cache). Close is provider code
// running on the cache's own goroutine, so a panic in it is recovered and
// logged rather than taking the manager down, and the caller goes on to release
// lookups waiting on the launcher either way.
func retire(l aei.Launcher) {
	c, ok := l.(io.Closer)
	if !ok {
		return
	}
	logger := log.Log.WithName("launchercache")
	defer func() {
		if p := recover(); p != nil {
			logger.Error(fmt.Errorf("panic: %v", p), "provider launcher Close panicked", "launcher", fmt.Sprintf("%T", l))
		}
	}()
	if err := c.Close(); err != nil {
		logger.Error(err, "provider launcher Close failed", "launcher", fmt.Sprintf("%T", l))
	}
}

// EvictOnDeletion evicts c's launchers as their classes are deleted, or begin
// terminating, using the AgentProviderClass informer from informers (the
// manager's cache). Without it, a class deleted for good is never looked up again,
// so its launcher, and any connection the launcher holds, would stay until the
// manager restarts. A same-name recreate that arrives as a single update evicts
// the old incarnation's launcher too. Call it once, during setup.
func EvictOnDeletion(ctx context.Context, informers crcache.Informers, c *Cache) error {
	inf, err := informers.GetInformer(ctx, &aeiv1.AgentProviderClass{})
	if err != nil {
		return err
	}
	_, err = inf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		UpdateFunc: func(oldObj, obj any) {
			cl, ok := obj.(*aeiv1.AgentProviderClass)
			if !ok {
				return
			}
			// A same-name delete and recreate can reach the informer as one
			// update from the old incarnation to the new one (after a missed
			// watch event, say): retire the old one's launcher, since no delete
			// event for it will follow.
			if old, ok := oldObj.(*aeiv1.AgentProviderClass); ok && old.UID != cl.UID {
				c.Evict(old.UID)
			}
			if terminating(cl) {
				c.Evict(cl.UID)
			}
		},
		DeleteFunc: func(obj any) {
			if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
				obj = tomb.Obj
			}
			if cl, ok := obj.(*aeiv1.AgentProviderClass); ok {
				c.Evict(cl.UID)
			}
		},
	})
	return err
}
