package admission

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

// undeclared is a provider that makes no lifecycle claim.
type undeclared struct{}

func (undeclared) Launch(context.Context, aei.RunSpec, aei.Credential) (aei.Handle, error) {
	return aei.Handle{}, nil
}

// declared is a provider that declares lc.
type declared struct {
	undeclared
	lc aei.Lifecycle
}

func (d declared) Lifecycle() aei.Lifecycle { return d.lc }

var (
	perRun       = declared{}                                                                         // k8s-job, agent-sandbox
	durable      = declared{lc: aei.Lifecycle{Durable: true, Multiplexed: true, PersistsState: true}} // agent-substrate
	standing     = declared{lc: aei.Lifecycle{Durable: true}}
	shared       = declared{lc: aei.Lifecycle{Multiplexed: true}}
	snapshotOnly = declared{lc: aei.Lifecycle{PersistsState: true}}
)

func class(caps ...string) *aeiv1.AgentProviderClass {
	return &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "c"},
		Spec:       aeiv1.AgentProviderClassSpec{Provider: "p", Capabilities: caps},
	}
}

func TestCheckLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name       string
		class      *aeiv1.AgentProviderClass
		launcher   aei.Launcher
		req        aeiv1.Requirements
		wantReason string // "" admits
	}{
		// No requirement keeps today's behavior on every provider.
		{"empty on durable", class(), durable, aeiv1.Requirements{}, ""},
		{"empty on undeclared", class(), undeclared{}, aeiv1.Requirements{}, ""},
		{"any on durable", class(), durable, aeiv1.Requirements{RuntimeLifecycle: "any"}, ""},
		{"isolation only is not read here", class(), undeclared{}, aeiv1.Requirements{Isolation: "required"}, ""},

		// perRun.
		{"perRun on per-run", class(), perRun, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, ""},
		{"perRun on durable", class(), durable, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, ReasonRuntimeLifecycleNotSatisfied},
		{"perRun on standing", class(), standing, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, ReasonRuntimeLifecycleNotSatisfied},
		{"perRun on shared", class(), shared, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, ReasonRuntimeLifecycleNotSatisfied},
		{"perRun on undeclared", class(), undeclared{}, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, ReasonRuntimeLifecycleNotSatisfied},
		{"perRun on snapshotting per-run", class(), snapshotOnly, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, ""},

		// statePersistence.
		{"none on per-run", class(), perRun, aeiv1.Requirements{StatePersistence: "none"}, ""},
		{"none on durable", class(), durable, aeiv1.Requirements{StatePersistence: "none"}, ReasonStatePersistenceNotSatisfied},
		{"none on snapshotting per-run", class(), snapshotOnly, aeiv1.Requirements{StatePersistence: "none"}, ReasonStatePersistenceNotSatisfied},
		{"none on standing unpersisted", class(), standing, aeiv1.Requirements{StatePersistence: "none"}, ""},
		{"none on undeclared", class(), undeclared{}, aeiv1.Requirements{StatePersistence: "none"}, ReasonStatePersistenceNotSatisfied},
		{"both on per-run", class(), perRun, aeiv1.Requirements{RuntimeLifecycle: "perRun", StatePersistence: "none"}, ""},
		{"both on durable", class(), durable, aeiv1.Requirements{RuntimeLifecycle: "perRun", StatePersistence: "none"}, ReasonRuntimeLifecycleNotSatisfied},

		// Class capabilities only tighten what the provider declares.
		{"DURABLE label on per-run", class("DURABLE"), perRun, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, ReasonRuntimeLifecycleNotSatisfied},
		{"MULTIPLEXED label on per-run", class("MULTIPLEXED"), perRun, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, ReasonRuntimeLifecycleNotSatisfied},
		{"SNAPSHOT label on per-run", class("SNAPSHOT"), perRun, aeiv1.Requirements{StatePersistence: "none"}, ReasonStatePersistenceNotSatisfied},
		{"no label rescues durable", class("ASYNC"), durable, aeiv1.Requirements{RuntimeLifecycle: "perRun"}, ReasonRuntimeLifecycleNotSatisfied},
		{"label does not vouch for undeclared", class("ASYNC"), undeclared{}, aeiv1.Requirements{StatePersistence: "none"}, ReasonStatePersistenceNotSatisfied},

		// Unknown values are rejected, not ignored.
		{"durable is not a value", class(), perRun, aeiv1.Requirements{RuntimeLifecycle: "durable"}, ReasonInvalidRequirements},
		{"wrong case", class(), perRun, aeiv1.Requirements{RuntimeLifecycle: "PerRun"}, ReasonInvalidRequirements},
		{"unknown persistence", class(), perRun, aeiv1.Requirements{StatePersistence: "snapshot"}, ReasonInvalidRequirements},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckLifecycle(context.Background(), tc.class, tc.launcher, tc.req)
			if tc.wantReason == "" {
				if err != nil {
					t.Fatalf("CheckLifecycle = %v, want admitted", err)
				}
				return
			}
			var ae *Error
			if !errors.As(err, &ae) || ae.Reason != tc.wantReason {
				t.Fatalf("CheckLifecycle = %v, want reason %s", err, tc.wantReason)
			}
		})
	}
}

func TestCheckLifecycleNilClass(t *testing.T) {
	if err := CheckLifecycle(context.Background(), nil, durable, aeiv1.Requirements{RuntimeLifecycle: "perRun"}); err == nil {
		t.Fatal("perRun admitted on a durable provider with no class")
	}
	if err := CheckLifecycle(context.Background(), nil, perRun, aeiv1.Requirements{RuntimeLifecycle: "perRun"}); err != nil {
		t.Fatalf("perRun on a per-run provider with no class: %v", err)
	}
}

// blocking is a provider whose Lifecycle never returns until release is closed.
type blocking struct {
	undeclared
	release chan struct{}
}

func (b blocking) Lifecycle() aei.Lifecycle { <-b.release; return aei.Lifecycle{} }

// panicking is a provider whose Lifecycle panics.
type panicking struct{ undeclared }

func (panicking) Lifecycle() aei.Lifecycle { panic("boom") }

func namedClass(name string) *aeiv1.AgentProviderClass {
	c := class()
	c.Name = name
	return c
}

// counting is a healthy provider whose Lifecycle waits for gate, counting calls.
type counting struct {
	undeclared
	gate  chan struct{}
	calls *atomic.Int32
}

func (c counting) Lifecycle() aei.Lifecycle { c.calls.Add(1); <-c.gate; return aei.Lifecycle{} }

func temporary(err error) bool {
	var ae *Error
	return errors.As(err, &ae) && ae.Temporary
}

// TestOverlappingLookupsShareOneCall: concurrent admissions for one healthy class
// all succeed, sharing a single Lifecycle call rather than racing for slots.
func TestOverlappingLookupsShareOneCall(t *testing.T) {
	defer func(d time.Duration) { LookupTimeout = d }(LookupTimeout)
	LookupTimeout = 5 * time.Second

	p := counting{gate: make(chan struct{}), calls: new(atomic.Int32)}
	const n = 5
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			errs <- CheckLifecycle(context.Background(), namedClass("overlap-class"), p, aeiv1.Requirements{RuntimeLifecycle: "perRun"})
		}()
	}
	time.Sleep(100 * time.Millisecond) // let every admission join the call in flight
	close(p.gate)
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("overlapping admission %d rejected on a healthy provider: %v", i, err)
		}
	}
	if got := p.calls.Load(); got != 1 {
		t.Fatalf("Lifecycle called %d times for %d overlapping admissions, want 1", got, n)
	}
}

// TestStuckLookupIsTemporaryAndBounded: a provider whose Lifecycle blocks makes the
// requirement temporarily uncheckable, never satisfied. Later admissions wait
// only until the stuck call's own deadline, which has passed, and start no new
// call; other classes are unaffected.
func TestStuckLookupIsTemporaryAndBounded(t *testing.T) {
	defer func(d time.Duration) { LookupTimeout = d }(LookupTimeout)
	LookupTimeout = 50 * time.Millisecond

	stuck := counting{gate: make(chan struct{}), calls: new(atomic.Int32)}
	defer close(stuck.gate)
	req := aeiv1.Requirements{RuntimeLifecycle: "perRun"}
	if err := CheckLifecycle(context.Background(), namedClass("stuck-class"), stuck, req); !temporary(err) {
		t.Fatalf("first lookup: CheckLifecycle = %v, want a temporary error", err)
	}
	for i := 0; i < 3; i++ {
		start := time.Now()
		if err := CheckLifecycle(context.Background(), namedClass("stuck-class"), stuck, req); !temporary(err) {
			t.Fatalf("lookup %d: CheckLifecycle = %v, want a temporary error", i, err)
		}
		if took := time.Since(start); took >= LookupTimeout {
			t.Fatalf("lookup %d waited %s on a call already past its deadline", i, took)
		}
	}
	if got := stuck.calls.Load(); got != 1 {
		t.Fatalf("Lifecycle called %d times on a stuck provider, want 1", got)
	}
	if err := CheckLifecycle(context.Background(), namedClass("healthy-class"), perRun, req); err != nil {
		t.Fatalf("a stuck provider in another class blocked this one: %v", err)
	}
	// No requirement never consults the provider.
	if err := CheckLifecycle(context.Background(), namedClass("stuck-class"), stuck, aeiv1.Requirements{RuntimeLifecycle: "any"}); err != nil {
		t.Fatalf("no requirement on a stuck provider: %v", err)
	}
}

// TestReplacedClassGetsFreshLookup: a class recreated (new UID) or edited (new
// generation) under the same name is not held up by a call stuck on the launcher
// built from its previous revision.
func TestReplacedClassGetsFreshLookup(t *testing.T) {
	defer func(d time.Duration) { LookupTimeout = d }(LookupTimeout)
	LookupTimeout = 50 * time.Millisecond

	stuck := counting{gate: make(chan struct{}), calls: new(atomic.Int32)}
	defer close(stuck.gate)
	req := aeiv1.Requirements{RuntimeLifecycle: "perRun"}
	old := namedClass("replaced-class")
	old.UID, old.Generation = "uid-1", 1
	if err := CheckLifecycle(context.Background(), old, stuck, req); !temporary(err) {
		t.Fatalf("stuck revision: CheckLifecycle = %v, want a temporary error", err)
	}
	edited := old.DeepCopy()
	edited.Generation = 2
	recreated := old.DeepCopy()
	recreated.UID = "uid-2"
	for _, c := range []*aeiv1.AgentProviderClass{edited, recreated} {
		if err := CheckLifecycle(context.Background(), c, perRun, req); err != nil {
			t.Fatalf("class %s generation %d: %v, want admitted by its own launcher", c.UID, c.Generation, err)
		}
	}
}

// TestLifecycleLookupHonorsContext: a caller whose context ends stops waiting.
func TestLifecycleLookupHonorsContext(t *testing.T) {
	stuck := blocking{release: make(chan struct{})}
	defer close(stuck.release)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := CheckLifecycle(ctx, namedClass("cancelled-class"), stuck, aeiv1.Requirements{StatePersistence: "none"}); !temporary(err) {
		t.Fatalf("CheckLifecycle = %v, want a temporary error", err)
	}
}

// TestLifecycleLookupContainsPanic: a provider that panics in Lifecycle fails the
// requirement closed, as a mismatch rather than a temporary error, instead of
// crashing the caller.
func TestLifecycleLookupContainsPanic(t *testing.T) {
	err := CheckLifecycle(context.Background(), namedClass("panic-class"), panicking{}, aeiv1.Requirements{RuntimeLifecycle: "perRun"})
	var ae *Error
	if !errors.As(err, &ae) || ae.Reason != ReasonRuntimeLifecycleNotSatisfied || ae.Temporary {
		t.Fatalf("CheckLifecycle = %v, want a permanent RuntimeLifecycleNotSatisfied", err)
	}
}
