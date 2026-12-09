// Package launchercache holds the provider launchers the controller builds from
// AgentProviderClasses. Building a launcher can be costly (in-cluster clients, a
// registry resolver), so the controller reuses one per class, but a launcher is
// only ever reused for the exact class object and spec it was built from: an edit
// to the class (its provider, parameters, identity grants, isolation, …) or a
// delete-and-recreate under the same name builds a fresh launcher on the next
// lookup, without a manager restart.
//
// The dispatch handler, the AgentRun reconciler and the AgentApp warmer all use
// it, so the three paths that turn a class into a launcher agree on when a cached
// launcher is still valid.
package launchercache

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"

	"k8s.io/apimachinery/pkg/types"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

// ErrClassChanged reports that a provider class was deleted, recreated or edited
// between the lookup a dispatch was admitted against and the dispatch itself.
// Nothing was started; the caller can resolve the class again and retry.
var ErrClassChanged = errors.New("provider class changed during dispatch; nothing was started, retry")

// Fingerprint identifies one incarnation of a provider class (its UID) and the
// exact spec content a launcher was built from (a SHA-256 of the spec).
//
// The spec hash is used rather than metadata.generation so the key depends only on
// what the class says, not on the API server populating generation (clients that
// do not, such as test fakes, would otherwise always reuse), and so every spec
// field the admin can edit is covered whether or not the launcher reads it today.
// Metadata (labels, annotations) is deliberately excluded: no launcher is built
// from it, and the default-class annotation only decides which class a request
// resolves to, which every dispatch decides afresh.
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
// the one fp was taken from. A nil class (deleted) never matches.
func (fp Fingerprint) Matches(class *aeiv1.AgentProviderClass) bool {
	if class == nil {
		return false
	}
	got, err := Of(class)
	return err == nil && got == fp
}

// Builder builds the launcher for a class.
type Builder func(*aeiv1.AgentProviderClass) (aei.Launcher, error)

// DefaultBuild builds a class's launcher from the provider registry.
func DefaultBuild(class *aeiv1.AgentProviderClass) (aei.Launcher, error) {
	return aei.Build(class.Spec.Provider, aei.Config{Params: class.Spec.Parameters})
}

// Cache maps a class name to the launcher built from that class's current
// incarnation and spec. It is safe for concurrent use. It holds at most one entry
// per class name: a launcher superseded by an edit is dropped from the cache, and
// runs already dispatched through it keep their reference until they finish.
//
// aei.Launcher has no close hook, so a superseded launcher is not explicitly
// released; the reference providers hold only API clients and an HTTP client (no
// background goroutines outside a run), which the garbage collector reclaims once
// the last run using it ends.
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
// Pass that fingerprint to Matches on a freshly resolved class immediately before
// dispatching, so a class edited or deleted since it was resolved is not used.
// A build error is returned and nothing is cached, so the next call tries again.
func (c *Cache) Get(class *aeiv1.AgentProviderClass) (aei.Launcher, Fingerprint, error) {
	fp, err := Of(class)
	if err != nil {
		return nil, Fingerprint{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[class.Name]; ok {
		if e.fp == fp {
			return e.launcher, fp, nil
		}
		// Superseded: drop it now, so a failed rebuild cannot leave it reachable.
		delete(c.entries, class.Name)
	}
	l, err := c.build(class)
	if err != nil {
		return nil, Fingerprint{}, err
	}
	c.entries[class.Name] = entry{fp: fp, launcher: l}
	return l, fp, nil
}
