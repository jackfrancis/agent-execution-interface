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

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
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
type Fingerprint struct {
	UID  types.UID
	Spec string
}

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
	return err == nil && got == fp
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

// Cache maps a class name to the launcher built from that class's current
// incarnation and spec. It is safe for concurrent use. It holds at most one entry
// per class name. One Cache is meant to be shared by every path in a manager that
// builds launchers from classes (the dispatch handler and both reconcilers), so
// one class has one launcher and EvictOnDeletion keeps one cache clean.
//
// A launcher is retired when its entry goes: superseded by an edit or recreate
// (Get), its class deleted (Evict), or its class found changed when it was about
// to be used (Recheck). Retiring drops it from the cache and, if it implements
// io.Closer and no other entry holds the same launcher, closes it, on a goroutine
// of its own, so whatever retired it does not wait for Close. A factory may
// hand the same launcher to several classes; it is closed only once the last
// class holding it lets go, and while it is being closed no class is given it: a
// lookup that builds it again waits for Close to return (or its context to end)
// and builds again. A launcher whose value cannot be compared, or does not equal
// itself (so sharing cannot be ruled out), is never closed. Runs already dispatched through a retired launcher keep their
// reference, so Close must not cut them off: a provider that holds a resource
// (the agent-substrate provider's ate-api connection) keeps serving the calls in
// flight and releases it once the last of them finishes. aei.Launcher itself has
// no close hook; a launcher without Close is left to the garbage collector once
// its last run ends.
type Cache struct {
	build Builder

	mu      sync.Mutex
	entries map[string]entry
	// retiring holds the launchers being closed, each with a channel closed once
	// Close has returned. Only comparable launchers are ever retired, so only they
	// are keys.
	retiring map[aei.Launcher]chan struct{}
	closers  sync.WaitGroup // Close calls in progress
}

type entry struct {
	fp       Fingerprint
	launcher aei.Launcher
}

// New returns an empty cache that builds launchers with build (nil: DefaultBuild).
func New(build Builder) *Cache {
	if build == nil {
		build = DefaultBuild
	}
	return &Cache{build: build, entries: map[string]entry{}, retiring: map[aei.Launcher]chan struct{}{}}
}

// Get returns the launcher for class, building it when the cache holds none for
// this class's UID and spec, and the fingerprint the launcher was built from.
// Pass that fingerprint to Recheck immediately before dispatching, so a class
// edited or deleted since it was resolved is not used. A build error is returned
// and nothing is cached, so the next call tries again. Get waits only if the
// builder hands back a launcher that is being closed; it gives up when ctx is
// done, returning ctx's error.
func (c *Cache) Get(ctx context.Context, class *aeiv1.AgentProviderClass) (aei.Launcher, Fingerprint, error) {
	fp, err := Of(class)
	if err != nil {
		return nil, Fingerprint{}, err
	}
	for {
		l, closing, err := c.get(class, fp)
		if closing == nil {
			return l, fp, err
		}
		// The builder handed back a launcher that is being closed (a singleton
		// another class just let go): wait for that to finish, then build again.
		select {
		case <-closing:
		case <-ctx.Done():
			return nil, Fingerprint{}, context.Cause(ctx)
		}
	}
}

// get is one attempt of Get. It returns a non-nil closing channel, and caches
// nothing, when the launcher it built is being retired.
func (c *Cache) get(class *aeiv1.AgentProviderClass, fp Fingerprint) (_ aei.Launcher, closing <-chan struct{}, _ error) {
	var superseded aei.Launcher
	c.mu.Lock()
	defer func() {
		// Decided once the cache holds its new state, so a launcher the builder
		// handed back again, or one another class still holds, is not closed.
		retiring := c.beginRetireLocked(superseded)
		c.mu.Unlock()
		c.finishRetire(retiring)
	}()
	if e, ok := c.entries[class.Name]; ok {
		if e.fp == fp {
			return e.launcher, nil, nil
		}
		// Superseded: drop it now, so a failed rebuild cannot leave it reachable.
		delete(c.entries, class.Name)
		superseded = e.launcher
	}
	l, err := c.build(class)
	if err != nil {
		return nil, nil, err
	}
	if done := c.retiringLocked(l); done != nil {
		return nil, done, nil
	}
	c.entries[class.Name] = entry{fp: fp, launcher: l}
	return l, nil, nil
}

// Recheck is the package-level Recheck. When the check fails, it also retires
// the launcher built from fp, but only if the API server confirms that the class
// that launcher was built from is itself stale: deleted, recreated, edited or
// terminating. That removes an entry a lookup inserted after EvictOnDeletion had
// already handled its class's deletion, which no later event would remove.
//
// A check can fail while the launcher's class is unchanged: the API server could
// not be read, or the request named the default class and the default moved to
// another class. The request is still rejected, but the launcher stays, because
// runs already holding it (queued runs that name the class) are still valid.
func (c *Cache) Recheck(ctx context.Context, r client.Reader, name string, fp Fingerprint) error {
	err := Recheck(ctx, r, name, fp)
	if err != nil && c.confirmedStale(ctx, r, fp) {
		c.remove(func(e entry) bool { return e.fp == fp })
	}
	return err
}

// confirmedStale reports whether r confirms that the class the entry built from
// fp came from is no longer that incarnation with that spec, or is terminating.
// The class is read by the entry's own name, whatever name the failed check
// resolved. A read that fails confirms nothing.
func (c *Cache) confirmedStale(ctx context.Context, r client.Reader, fp Fingerprint) bool {
	c.mu.Lock()
	var name string
	for n, e := range c.entries {
		if e.fp == fp { // fp includes the UID, so at most one entry matches
			name = n
		}
	}
	c.mu.Unlock()
	if name == "" {
		return false
	}
	var cl aeiv1.AgentProviderClass
	err := r.Get(ctx, types.NamespacedName{Name: name}, &cl)
	if apierrors.IsNotFound(err) {
		return true
	}
	return err == nil && !fp.Matches(&cl)
}

// Evict retires the launcher built from the class incarnation uid, if the cache
// holds one. It keys on the UID, not the name, so a late deletion of an old
// incarnation never evicts the launcher of a class recreated under its name.
func (c *Cache) Evict(uid types.UID) {
	if uid == "" {
		return
	}
	c.remove(func(e entry) bool { return e.fp.UID == uid })
}

// remove retires every entry match selects.
func (c *Cache) remove(match func(entry) bool) {
	var removed []aei.Launcher
	c.mu.Lock()
	for name, e := range c.entries {
		if match(e) {
			delete(c.entries, name)
			removed = append(removed, e.launcher)
		}
	}
	retiring := c.beginRetireLocked(removed...)
	c.mu.Unlock()
	c.finishRetire(retiring)
}

// Cached reports the fingerprint of the launcher cached for the class name.
func (c *Cache) Cached(name string) (Fingerprint, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[name]
	return e.fp, ok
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
// its own, then lets lookups waiting on them go on. The lookup, eviction or check
// that retired them does not wait, so a slow Close never holds a request, a
// reconcile or the informer. c.mu must not be held.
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

// unheldLocked returns l if it may be closed: no entry still holds it, and l is
// keyable, so that could be checked. c.mu must be held.
func (c *Cache) unheldLocked(l aei.Launcher) aei.Launcher {
	if !keyable(l) {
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

// retire closes a launcher that supports it (see Cache).
func retire(l aei.Launcher) {
	if c, ok := l.(io.Closer); ok {
		_ = c.Close()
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
