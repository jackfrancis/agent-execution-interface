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

// LookupTimeout bounds how long admission waits for a provider's Lifecycle. The
// call runs on the reconcile worker or the dispatch request, ahead of the control
// plane's own bounds, so a provider that blocks there must not hold either for
// long. A lookup that does not finish in time leaves the lifecycle unknown.
var LookupTimeout = 2 * time.Second

// lookupsPerClass caps the Lifecycle calls outstanding for one provider class. A
// call that never returns keeps its permit, so a stuck provider ties up only its
// own class's permits; once they are all held, further lookups for that class
// fail at once instead of starting more calls.
const lookupsPerClass = 2

var (
	lookupMu      sync.Mutex
	lookupPermits = map[string]chan struct{}{}
)

func permitsFor(class string) chan struct{} {
	lookupMu.Lock()
	defer lookupMu.Unlock()
	p, ok := lookupPermits[class]
	if !ok {
		p = make(chan struct{}, lookupsPerClass)
		lookupPermits[class] = p
	}
	return p
}

// declaredLifecycle calls d.Lifecycle on its own goroutine, holding one of the
// class's permits until it returns, and waits for it only until LookupTimeout or
// ctx ends. A panic in the provider is returned as an error.
func declaredLifecycle(ctx context.Context, class string, d aei.LifecycleDeclarer) (aei.Lifecycle, error) {
	permits := permitsFor(class)
	select {
	case permits <- struct{}{}:
	default:
		return aei.Lifecycle{}, fmt.Errorf("earlier lifecycle lookups for the provider have not returned")
	}
	type result struct {
		lc  aei.Lifecycle
		err error
	}
	done := make(chan result, 1)
	go func() {
		defer func() { <-permits }()
		defer func() {
			if v := recover(); v != nil {
				done <- result{err: fmt.Errorf("lifecycle lookup panicked: %v", v)}
			}
		}()
		done <- result{lc: d.Lifecycle()}
	}()
	timer := time.NewTimer(LookupTimeout)
	defer timer.Stop()
	select {
	case r := <-done:
		return r.lc, r.err
	case <-timer.C:
		return aei.Lifecycle{}, fmt.Errorf("lifecycle lookup did not finish within %s", LookupTimeout)
	case <-ctx.Done():
		return aei.Lifecycle{}, fmt.Errorf("lifecycle lookup: %w", ctx.Err())
	}
}

// Error is a rejected requirement. Reason is the condition reason to record.
type Error struct {
	Reason string
	msg    string
}

func (e *Error) Error() string { return e.msg }

// EffectiveLifecycle returns the lifecycle runs of class get on launcher, the
// provider built from that class: what the provider declares, with any lifecycle
// capability the class advertises added. known is false when the provider
// declares no lifecycle, or when the lookup fails (err says why); the lifecycle is
// then unknown, whatever the class advertises.
func EffectiveLifecycle(ctx context.Context, class *aeiv1.AgentProviderClass, launcher aei.Launcher) (lc aei.Lifecycle, known bool, err error) {
	d, ok := launcher.(aei.LifecycleDeclarer)
	if !ok {
		return aei.Lifecycle{}, false, nil
	}
	name := ""
	if class != nil {
		name = class.Name
	}
	if lc, err = declaredLifecycle(ctx, name, d); err != nil {
		return aei.Lifecycle{}, false, err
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
	return lc, true, nil
}

// CheckLifecycle admits or rejects a run's runtimeLifecycle and statePersistence
// requirements against the provider bound to its class. An empty value states no
// requirement; a value the API does not define is rejected, never ignored. A
// provider whose lifecycle is unknown — it declares none, or the lookup fails —
// cannot satisfy perRun or none, because nothing says it delivers them. The
// provider is consulted only when a requirement needs it.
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
	lc, known, lookupErr := EffectiveLifecycle(ctx, class, launcher)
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
