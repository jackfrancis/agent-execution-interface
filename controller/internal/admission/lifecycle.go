// Package admission matches the runtime semantics a run requires against what the
// provider bound to its class delivers. Both dispatch ingresses — the AgentRun
// reconciler and the data-plane handler — call it before anything is dispatched,
// so a requirement holds no matter how a run is submitted.
package admission

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

// Condition reasons a rejected run is failed with.
const (
	ReasonInvalidRequirements          = "InvalidRequirements"
	ReasonRuntimeLifecycleNotSatisfied = "RuntimeLifecycleNotSatisfied"
	ReasonStatePersistenceNotSatisfied = "StatePersistenceNotSatisfied"
)

// Class capabilities that describe a provider's lifecycle (docs/design.md, the
// capability model). They can only add to what the provider declares: a class
// that advertises one of them is treated as having that property even when its
// provider says otherwise, and never the reverse.
const (
	CapabilityDurable     = "DURABLE"
	CapabilityMultiplexed = "MULTIPLEXED"
	CapabilitySnapshot    = "SNAPSHOT"
)

// LookupTimeout bounds how long a provider's Lifecycle may take. The call runs on
// the reconcile worker or the dispatch request, ahead of the control plane's own
// bounds, so a provider that blocks there must not hold either for long. A lookup
// that does not finish in time leaves the lifecycle unknown for now: admission
// reports that as temporary, so the run is neither dispatched nor failed.
var LookupTimeout = 2 * time.Second

// lookupKey identifies the launcher a lookup asks: the provider class it was built
// from, at one revision. A class that is recreated (new UID) or edited (new
// generation) gets fresh lookup state, so a call stuck on the launcher it replaced
// cannot hold up the new one.
type lookupKey struct {
	name, uid  string
	generation int64
}

// lookup is one in-flight Lifecycle call. Every admission that asks the same
// launcher while it runs waits for it rather than starting another call, and none
// waits past its deadline: so a stuck provider costs one goroutine per class
// revision, and callers at most LookupTimeout from when the call began.
type lookup struct {
	done     chan struct{}
	deadline time.Time
	lc       aei.Lifecycle
	err      error // set when the call panicked
}

var (
	lookupMu sync.Mutex
	lookups  = map[lookupKey]*lookup{}
)

// declaredLifecycle returns d.Lifecycle, joining the call already in flight for
// key or starting one on its own goroutine. temporary reports a lookup that did
// not finish in time (or that ctx ended): the provider may yet answer. A panic in
// the provider is returned as a permanent error.
func declaredLifecycle(ctx context.Context, key lookupKey, d aei.LifecycleDeclarer) (lc aei.Lifecycle, temporary bool, err error) {
	lookupMu.Lock()
	l, ok := lookups[key]
	if !ok {
		l = &lookup{done: make(chan struct{}), deadline: time.Now().Add(LookupTimeout)}
		lookups[key] = l
		go func() {
			defer func() {
				if v := recover(); v != nil {
					l.err = fmt.Errorf("lifecycle lookup panicked: %v", v)
				}
				lookupMu.Lock()
				if lookups[key] == l {
					delete(lookups, key)
				}
				lookupMu.Unlock()
				close(l.done)
			}()
			l.lc = d.Lifecycle()
		}()
	}
	lookupMu.Unlock()

	result := func() (aei.Lifecycle, bool, error) { return l.lc, false, l.err }
	select {
	case <-l.done:
		return result()
	default:
	}
	timer := time.NewTimer(time.Until(l.deadline))
	defer timer.Stop()
	select {
	case <-l.done:
		return result()
	case <-timer.C:
		select {
		case <-l.done:
			return result()
		default:
		}
		return aei.Lifecycle{}, true, fmt.Errorf("lifecycle lookup did not finish within %s", LookupTimeout)
	case <-ctx.Done():
		return aei.Lifecycle{}, true, fmt.Errorf("lifecycle lookup: %w", ctx.Err())
	}
}

// Error is a requirement admission could not grant. Reason is the condition
// reason to record when the run is failed. Temporary marks a requirement that
// could not be checked yet, because the provider's lifecycle lookup did not finish
// in time: the run must not be dispatched, but it should be retried rather than
// failed.
type Error struct {
	Reason    string
	Temporary bool
	msg       string
}

func (e *Error) Error() string { return e.msg }

// EffectiveLifecycle returns the lifecycle runs of class get on launcher, the
// provider built from that class: what the provider declares, with any lifecycle
// capability the class advertises added. known is false when the provider
// declares no lifecycle, or when the lookup fails (err says why, and temporary
// whether it may yet succeed); the lifecycle is then unknown, whatever the class
// advertises.
func EffectiveLifecycle(ctx context.Context, class *aeiv1.AgentProviderClass, launcher aei.Launcher) (lc aei.Lifecycle, known, temporary bool, err error) {
	d, ok := launcher.(aei.LifecycleDeclarer)
	if !ok {
		return aei.Lifecycle{}, false, false, nil
	}
	var key lookupKey
	if class != nil {
		key = lookupKey{name: class.Name, uid: string(class.UID), generation: class.Generation}
	}
	if lc, temporary, err = declaredLifecycle(ctx, key, d); err != nil {
		return aei.Lifecycle{}, false, temporary, err
	}
	if class != nil {
		for _, c := range class.Spec.Capabilities {
			switch c {
			case CapabilityDurable:
				lc.Durable = true
			case CapabilityMultiplexed:
				lc.Multiplexed = true
			case CapabilitySnapshot:
				lc.PersistsState = true
			}
		}
	}
	return lc, true, false, nil
}

// CheckLifecycle admits or rejects a run's runtimeLifecycle and statePersistence
// requirements against the provider bound to its class. An empty value states no
// requirement; a value the API does not define is rejected, never ignored. A
// provider whose lifecycle is unknown — it declares none, or its lookup panics —
// cannot satisfy perRun or none, because nothing says it delivers them. A lookup
// that does not finish in time returns a Temporary Error: the run is not
// dispatched, and the caller retries. The provider is consulted only when a
// requirement needs it.
// Requirements.Isolation is not read here: it is admitted by
// AgentProviderClass.CheckIsolation.
func CheckLifecycle(ctx context.Context, class *aeiv1.AgentProviderClass, launcher aei.Launcher, req aeiv1.Requirements) error {
	switch req.RuntimeLifecycle {
	case "", aeiv1.RuntimeLifecycleAny, aeiv1.RuntimeLifecyclePerRun:
	default:
		return &Error{Reason: ReasonInvalidRequirements, msg: fmt.Sprintf("unknown requirements.runtimeLifecycle %q (want %q or %q)",
			req.RuntimeLifecycle, aeiv1.RuntimeLifecyclePerRun, aeiv1.RuntimeLifecycleAny)}
	}
	switch req.StatePersistence {
	case "", aeiv1.StatePersistenceNone:
	default:
		return &Error{Reason: ReasonInvalidRequirements, msg: fmt.Sprintf("unknown requirements.statePersistence %q (want %q)",
			req.StatePersistence, aeiv1.StatePersistenceNone)}
	}
	wantPerRun := req.RuntimeLifecycle == aeiv1.RuntimeLifecyclePerRun
	wantNoState := req.StatePersistence == aeiv1.StatePersistenceNone
	if !wantPerRun && !wantNoState {
		return nil
	}

	name, provider := "", ""
	if class != nil {
		name, provider = class.Name, class.Spec.Provider
	}
	lc, known, temporary, lookupErr := EffectiveLifecycle(ctx, class, launcher)
	if temporary {
		return &Error{Temporary: true, msg: fmt.Sprintf(
			"run requirements cannot be checked yet: the runtime lifecycle of provider %q of class %q is not known: %v", provider, name, lookupErr)}
	}
	unknown := fmt.Sprintf("provider %q of class %q does not declare its runtime lifecycle", provider, name)
	if lookupErr != nil {
		unknown = fmt.Sprintf("the runtime lifecycle of provider %q of class %q is unknown: %v", provider, name, lookupErr)
	}
	if wantPerRun {
		switch {
		case !known:
			return &Error{Reason: ReasonRuntimeLifecycleNotSatisfied, msg: "run requires a per-run runtime, but " + unknown}
		case !lc.PerRun():
			return &Error{Reason: ReasonRuntimeLifecycleNotSatisfied, msg: fmt.Sprintf(
				"run requires a per-run runtime, but provider class %q dispatches to a %s runtime", name, describe(lc))}
		}
	}
	if wantNoState {
		switch {
		case !known:
			return &Error{Reason: ReasonStatePersistenceNotSatisfied, msg: "run requires no state persistence, but " + unknown}
		case lc.PersistsState:
			return &Error{Reason: ReasonStatePersistenceNotSatisfied, msg: fmt.Sprintf(
				"run requires no state persistence, but provider class %q snapshots runtime state or carries it beyond the run", name)}
		}
	}
	return nil
}

func describe(lc aei.Lifecycle) string {
	switch {
	case lc.Durable && lc.Multiplexed:
		return "durable, shared"
	case lc.Durable:
		return "durable"
	default:
		return "shared"
	}
}
