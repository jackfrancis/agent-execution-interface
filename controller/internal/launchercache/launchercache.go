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

	"k8s.io/apimachinery/pkg/types"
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
	return nil, errors.New("no providerClassName and no default AgentProviderClass")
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
// per class name.
//
// A launcher superseded by an edit is retired: dropped from the cache and, if it
// implements io.Closer, closed. Runs already dispatched through it keep their
// reference, so Close must not cut them off: a provider that holds a resource
// (the agent-substrate provider's ate-api connection) keeps serving the calls in
// flight and releases it once the last of them finishes. aei.Launcher itself has
// no close hook; a launcher without Close is left to the garbage collector once
// its last run ends.
type Cache struct {
	build Builder

	mu      sync.Mutex
	entries map[string]entry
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
	return &Cache{build: build, entries: map[string]entry{}}
}

// Get returns the launcher for class, building it when the cache holds none for
// this class's UID and spec, and the fingerprint the launcher was built from.
// Pass that fingerprint to Recheck immediately before dispatching, so a class
// edited or deleted since it was resolved is not used. A build error is returned
// and nothing is cached, so the next call tries again.
func (c *Cache) Get(class *aeiv1.AgentProviderClass) (aei.Launcher, Fingerprint, error) {
	fp, err := Of(class)
	if err != nil {
		return nil, Fingerprint{}, err
	}
	var retired aei.Launcher
	defer func() { retire(retired) }() // after the lock is released
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[class.Name]; ok {
		if e.fp == fp {
			return e.launcher, fp, nil
		}
		// Superseded: drop it now, so a failed rebuild cannot leave it reachable.
		delete(c.entries, class.Name)
		retired = e.launcher
	}
	l, err := c.build(class)
	if err != nil {
		return nil, Fingerprint{}, err
	}
	if retired != nil && reflect.TypeOf(retired).Comparable() && retired == l {
		retired = nil // the builder handed back the same launcher; it is still in use
	}
	c.entries[class.Name] = entry{fp: fp, launcher: l}
	return l, fp, nil
}

// retire closes a superseded launcher that supports it (see Cache).
func retire(l aei.Launcher) {
	if c, ok := l.(io.Closer); ok {
		_ = c.Close()
	}
}
