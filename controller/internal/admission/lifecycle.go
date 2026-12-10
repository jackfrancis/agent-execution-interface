// Package admission matches the runtime semantics a run requires against what the
// provider bound to its class delivers. Both dispatch ingresses — the AgentRun
// reconciler and the data-plane handler — call it before anything is dispatched,
// so a requirement holds no matter how a run is submitted.
package admission

import (
	"context"
	"errors"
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

// LookupTimeout bounds how long admissions wait for a provider's Lifecycle,
// counted from when the call starts. The wait runs on the reconcile worker or the
// dispatch request, ahead of the control plane's own bounds, so a provider that
// blocks there must not hold either for long. Until the provider answers, the
// lifecycle is unknown: admission reports that as temporary, so the run is neither
// dispatched nor failed, and the call keeps running for a retry to use.
var LookupTimeout = 2 * time.Second

// Declaration is the declared lifecycle of one built launcher. It calls the
// launcher's Lifecycle at most once, on its own goroutine, the first time an
// admission needs it, and keeps the answer for as long as the Declaration lives:
// the launcher cache keeps one with each launcher it builds and drops it with that
// launcher, so a class that is edited, recreated or rebound gets a fresh
// Declaration for its new launcher, and an answer is only ever applied to the
// launcher that gave it. Admissions that need the answer while the call runs wait
// for it, but only until LookupTimeout after the call started: past that cutoff
// they return at once, so a provider that never answers holds no worker beyond
// its first LookupTimeout and costs one goroutine, and one that answers late is
// admitted on the first retry after it does.
//
// The call can outlive every admission waiting on it, so it holds the launcher
// open itself: it takes a hold before calling Lifecycle and releases it once
// Lifecycle returns (or panics), and a launcher already being closed is not
// called at all.
type Declaration struct {
	launcher aei.Launcher
	hold     Hold

	mu     sync.Mutex
	done   chan struct{} // nil until the call starts; closed once lc and err are set
	cutoff time.Time     // when admissions stop waiting for the call
	lc     aei.Lifecycle
	err    error // set when the call panicked
}

// Hold keeps a launcher from being closed until release is called. ok is false
// when the launcher is already retired and unheld (being closed, or closed), so
// it must not be called.
type Hold func() (release func(), ok bool)

// NewDeclaration returns the Declaration of launcher, which takes hold (nil:
// nothing to hold) around its Lifecycle call. Nothing is called until an
// admission needs it.
func NewDeclaration(launcher aei.Launcher, hold Hold) *Declaration {
	return &Declaration{launcher: launcher, hold: hold}
}

// get returns the launcher's declared lifecycle. declared is false when the
// launcher declares none (a nil Declaration declares none). temporary reports
// that the provider has not answered by the call's cutoff, or before ctx ended: it
// may yet answer. A panic in the provider is returned as a permanent error.
func (d *Declaration) get(ctx context.Context) (lc aei.Lifecycle, declared, temporary bool, err error) {
	if d == nil {
		return aei.Lifecycle{}, false, false, nil
	}
	ld, ok := d.launcher.(aei.LifecycleDeclarer)
	if !ok {
		return aei.Lifecycle{}, false, false, nil
	}
	d.mu.Lock()
	if d.done == nil {
		release := func() {}
		if d.hold != nil {
			var ok bool
			if release, ok = d.hold(); !ok {
				d.mu.Unlock()
				// Retired: the caller's own recheck of this launcher fails too, and
				// its retry is admitted against the launcher that replaced it.
				return aei.Lifecycle{}, true, true, errors.New("lifecycle lookup: the launcher has been retired")
			}
		}
		done := make(chan struct{})
		d.done, d.cutoff = done, time.Now().Add(LookupTimeout)
		go func() {
			defer func() {
				if v := recover(); v != nil {
					d.err = fmt.Errorf("lifecycle lookup panicked: %v", v)
				}
				release()
				close(done) // publishes lc and err to every reader of done
			}()
			d.lc = ld.Lifecycle()
		}()
	}
	done, cutoff := d.done, d.cutoff
	d.mu.Unlock()

	select {
	case <-done:
		return d.lc, true, false, d.err
	default:
	}
	notYet := errors.New("lifecycle lookup has not finished in time")
	wait := time.Until(cutoff)
	if wait <= 0 {
		return aei.Lifecycle{}, true, true, notYet
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-done:
		return d.lc, true, false, d.err
	case <-timer.C:
		select {
		case <-done:
			return d.lc, true, false, d.err
		default:
		}
		return aei.Lifecycle{}, true, true, notYet
	case <-ctx.Done():
		return aei.Lifecycle{}, true, true, fmt.Errorf("lifecycle lookup: %w", ctx.Err())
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

// Advertised returns the lifecycle properties class advertises through its
// capabilities. They only ever add to what the provider declares.
func Advertised(class *aeiv1.AgentProviderClass) aei.Lifecycle {
	var lc aei.Lifecycle
	if class == nil {
		return lc
	}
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
	return lc
}

// EffectiveLifecycle returns the lifecycle runs of class get on the launcher built
// from it, whose Declaration is decl: what the provider declares, with any
// lifecycle capability the class advertises added. known is false when the
// provider declares no lifecycle, or when the lookup fails (err says why, and
// temporary whether it may yet succeed); the lifecycle is then unknown, whatever
// the class advertises.
func EffectiveLifecycle(ctx context.Context, class *aeiv1.AgentProviderClass, decl *Declaration) (lc aei.Lifecycle, known, temporary bool, err error) {
	lc, declared, temporary, err := decl.get(ctx)
	if !declared || err != nil {
		return aei.Lifecycle{}, false, temporary, err
	}
	adv := Advertised(class)
	lc.Durable = lc.Durable || adv.Durable
	lc.Multiplexed = lc.Multiplexed || adv.Multiplexed
	lc.PersistsState = lc.PersistsState || adv.PersistsState
	return lc, true, false, nil
}

// ValidateRequirements rejects a runtimeLifecycle or statePersistence value the
// API does not define (an empty value states no requirement), with an Error of
// reason InvalidRequirements. It depends on nothing but req, so a caller can run
// it before resolving the class or building its launcher; CheckLifecycle runs it
// too.
func ValidateRequirements(req aeiv1.Requirements) error {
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
	return nil
}

// Constrained reports whether req states a lifecycle requirement that may consult
// the provider: perRun, or statePersistence none.
func Constrained(req aeiv1.Requirements) bool {
	return req.RuntimeLifecycle == aeiv1.RuntimeLifecyclePerRun || req.StatePersistence == aeiv1.StatePersistenceNone
}

// CheckLifecycle admits or rejects a run's runtimeLifecycle and statePersistence
// requirements against the launcher built from its class, whose Declaration is
// decl. An empty value states no requirement; a value the API does not define is
// rejected, never ignored. A requirement the class's own capabilities rule out is
// rejected without consulting the provider. A provider whose lifecycle is unknown
// — it declares none, or its lookup panics — cannot satisfy perRun or none,
// because nothing says it delivers them. A lookup that has not answered in time
// returns a Temporary Error: the run is not dispatched, and the caller retries.
// The provider is consulted only when a requirement needs it.
// Requirements.Isolation is not read here: it is admitted by
// AgentProviderClass.CheckIsolation.
func CheckLifecycle(ctx context.Context, class *aeiv1.AgentProviderClass, decl *Declaration, req aeiv1.Requirements) error {
	if err := ValidateRequirements(req); err != nil {
		return err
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
	notPerRun := func(lc aei.Lifecycle) error {
		return &Error{Reason: ReasonRuntimeLifecycleNotSatisfied, msg: fmt.Sprintf(
			"run requires a per-run runtime, but provider class %q dispatches to a %s runtime", name, describe(lc))}
	}
	persists := &Error{Reason: ReasonStatePersistenceNotSatisfied, msg: fmt.Sprintf(
		"run requires no state persistence, but provider class %q snapshots runtime state or carries it beyond the run", name)}

	// What the class advertises holds whatever the provider says, so a requirement
	// it rules out fails now, even while the provider's answer is pending: a retry
	// could not change it.
	if adv := Advertised(class); wantPerRun && !adv.PerRun() {
		return notPerRun(adv)
	} else if wantNoState && adv.PersistsState {
		return persists
	}

	lc, known, temporary, lookupErr := EffectiveLifecycle(ctx, class, decl)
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
			return notPerRun(lc)
		}
	}
	if wantNoState {
		switch {
		case !known:
			return &Error{Reason: ReasonStatePersistenceNotSatisfied, msg: "run requires no state persistence, but " + unknown}
		case lc.PersistsState:
			return persists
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
