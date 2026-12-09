// Package admission matches the runtime semantics a run requires against what the
// provider bound to its class delivers. Both dispatch ingresses — the AgentRun
// reconciler and the data-plane handler — call it before anything is dispatched,
// so a requirement holds no matter how a run is submitted.
package admission

import (
	"fmt"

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

// Error is a rejected requirement. Reason is the condition reason to record.
type Error struct {
	Reason string
	msg    string
}

func (e *Error) Error() string { return e.msg }

// EffectiveLifecycle returns the lifecycle runs of class get on launcher, the
// provider built from that class: what the provider declares, with any lifecycle
// capability the class advertises added. ok is false when the provider declares
// no lifecycle; the lifecycle is then unknown, whatever the class advertises.
func EffectiveLifecycle(class *aeiv1.AgentProviderClass, launcher aei.Launcher) (lc aei.Lifecycle, ok bool) {
	d, ok := launcher.(aei.LifecycleDeclarer)
	if !ok {
		return aei.Lifecycle{}, false
	}
	lc = d.Lifecycle()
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
	return lc, true
}

// CheckLifecycle admits or rejects a run's runtimeLifecycle and statePersistence
// requirements against the provider bound to its class. An empty value states no
// requirement; a value the API does not define is rejected, never ignored. A
// provider that declares no lifecycle cannot satisfy perRun or none, because
// nothing says it delivers them. Requirements.Isolation is not read here: it is
// admitted by AgentProviderClass.CheckIsolation.
func CheckLifecycle(class *aeiv1.AgentProviderClass, launcher aei.Launcher, req aeiv1.Requirements) error {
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
	lc, known := EffectiveLifecycle(class, launcher)
	if wantPerRun {
		switch {
		case !known:
			return &Error{Reason: ReasonRuntimeLifecycleNotSatisfied, msg: fmt.Sprintf(
				"run requires a per-run runtime, but provider %q of class %q does not declare its runtime lifecycle", provider, name)}
		case !lc.PerRun():
			return &Error{Reason: ReasonRuntimeLifecycleNotSatisfied, msg: fmt.Sprintf(
				"run requires a per-run runtime, but provider class %q dispatches to a %s runtime", name, describe(lc))}
		}
	}
	if wantNoState {
		switch {
		case !known:
			return &Error{Reason: ReasonStatePersistenceNotSatisfied, msg: fmt.Sprintf(
				"run requires no state persistence, but provider %q of class %q does not declare its runtime lifecycle", provider, name)}
		case lc.PersistsState:
			return &Error{Reason: ReasonStatePersistenceNotSatisfied, msg: fmt.Sprintf(
				"run requires no state persistence, but provider class %q snapshots or persists runtime state", name)}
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
