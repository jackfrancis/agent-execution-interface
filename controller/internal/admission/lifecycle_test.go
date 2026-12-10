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
			err := CheckLifecycle(context.Background(), tc.class, NewDeclaration(tc.launcher, nil), tc.req)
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
	if err := CheckLifecycle(context.Background(), nil, NewDeclaration(durable, nil), aeiv1.Requirements{RuntimeLifecycle: "perRun"}); err == nil {
		t.Fatal("perRun admitted on a durable provider with no class")
	}
	if err := CheckLifecycle(context.Background(), nil, NewDeclaration(perRun, nil), aeiv1.Requirements{RuntimeLifecycle: "perRun"}); err != nil {
		t.Fatalf("perRun on a per-run provider with no class: %v", err)
	}
	if err := CheckLifecycle(context.Background(), nil, nil, aeiv1.Requirements{RuntimeLifecycle: "perRun"}); err == nil {
		t.Fatal("perRun admitted with no declaration")
	}
}

// panicking is a provider whose Lifecycle panics, counting calls.
type panicking struct {
	undeclared
	calls *atomic.Int32
}

func (p panicking) Lifecycle() aei.Lifecycle { p.calls.Add(1); panic("boom") }

// gated is a healthy provider that declares lc once gate is closed, counting
// calls. A gate never closed is a provider that never answers.
type gated struct {
	undeclared
	lc    aei.Lifecycle
	gate  chan struct{}
	calls *atomic.Int32
}

func newGated(lc aei.Lifecycle) gated {
	return gated{lc: lc, gate: make(chan struct{}), calls: new(atomic.Int32)}
}

func (g gated) Lifecycle() aei.Lifecycle { g.calls.Add(1); <-g.gate; return g.lc }

func temporary(err error) bool {
	var ae *Error
	return errors.As(err, &ae) && ae.Temporary
}

func rejected(err error, reason string) bool {
	var ae *Error
	return errors.As(err, &ae) && !ae.Temporary && ae.Reason == reason
}

func shortLookups(t *testing.T, d time.Duration) {
	t.Helper()
	old := LookupTimeout
	LookupTimeout = d
	t.Cleanup(func() { LookupTimeout = old })
}

var wantPerRun = aeiv1.Requirements{RuntimeLifecycle: "perRun"}

// TestOverlappingLookupsShareOneCall: concurrent admissions against one built
// launcher all succeed, sharing a single Lifecycle call.
func TestOverlappingLookupsShareOneCall(t *testing.T) {
	shortLookups(t, 5*time.Second)
	p := newGated(aei.Lifecycle{})
	d := NewDeclaration(p, nil)
	const n = 5
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() { errs <- CheckLifecycle(context.Background(), class(), d, wantPerRun) }()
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

// TestDeclarationBelongsToItsLauncher: two launchers built from the same class
// revision (same name, UID and generation; a rebind seen by two ingresses, say)
// never share an answer, even while their lookups overlap. The durable one is
// rejected and the per-run one admitted, whichever answers first.
func TestDeclarationBelongsToItsLauncher(t *testing.T) {
	shortLookups(t, 5*time.Second)
	c := class()
	c.UID, c.Generation = "uid-1", 3
	slowDurable := newGated(durable.lc)
	perRunDecl, durableDecl := NewDeclaration(perRun, nil), NewDeclaration(slowDurable, nil)

	durableErr := make(chan error, 1)
	go func() { durableErr <- CheckLifecycle(context.Background(), c, durableDecl, wantPerRun) }()
	for slowDurable.calls.Load() == 0 {
		time.Sleep(time.Millisecond) // the durable lookup is in flight
	}
	if err := CheckLifecycle(context.Background(), c, perRunDecl, wantPerRun); err != nil {
		t.Fatalf("per-run launcher rejected while the durable launcher's lookup was in flight: %v", err)
	}
	close(slowDurable.gate)
	if err := <-durableErr; !rejected(err, ReasonRuntimeLifecycleNotSatisfied) {
		t.Fatalf("durable launcher: CheckLifecycle = %v, want RuntimeLifecycleNotSatisfied", err)
	}
	// And in the other order: a cached per-run answer does not admit the durable launcher.
	if err := CheckLifecycle(context.Background(), c, NewDeclaration(durable, nil), wantPerRun); !rejected(err, ReasonRuntimeLifecycleNotSatisfied) {
		t.Fatalf("second durable launcher: CheckLifecycle = %v, want RuntimeLifecycleNotSatisfied", err)
	}
}

// TestStuckLookupIsTemporaryAndBounded: a provider whose Lifecycle never returns
// makes the requirement temporarily uncheckable, never satisfied. The first
// admission waits LookupTimeout; later ones, past the call's cutoff, return at
// once rather than waiting again. No admission starts another call, and other
// launchers are unaffected.
func TestStuckLookupIsTemporaryAndBounded(t *testing.T) {
	shortLookups(t, 50*time.Millisecond)
	stuck := newGated(aei.Lifecycle{})
	defer close(stuck.gate)
	d := NewDeclaration(stuck, nil)
	start := time.Now()
	if err := CheckLifecycle(context.Background(), class(), d, wantPerRun); !temporary(err) {
		t.Fatalf("first lookup: CheckLifecycle = %v, want a temporary error", err)
	}
	if took := time.Since(start); took < LookupTimeout || took > LookupTimeout+time.Second {
		t.Fatalf("first lookup waited %s, want about %s", took, LookupTimeout)
	}
	shortLookups(t, time.Minute) // a later admission must not wait anew, whatever the timeout
	for i := 0; i < 3; i++ {
		start := time.Now()
		if err := CheckLifecycle(context.Background(), class(), d, wantPerRun); !temporary(err) {
			t.Fatalf("lookup %d: CheckLifecycle = %v, want a temporary error", i, err)
		}
		if took := time.Since(start); took > 100*time.Millisecond {
			t.Fatalf("lookup %d waited %s on a call already past its cutoff", i, took)
		}
	}
	if got := stuck.calls.Load(); got != 1 {
		t.Fatalf("Lifecycle called %d times on a stuck provider, want 1", got)
	}
	if err := CheckLifecycle(context.Background(), class(), NewDeclaration(perRun, nil), wantPerRun); err != nil {
		t.Fatalf("a stuck provider blocked another launcher: %v", err)
	}
	// No requirement never consults the provider.
	if err := CheckLifecycle(context.Background(), class(), d, aeiv1.Requirements{RuntimeLifecycle: "any"}); err != nil {
		t.Fatalf("no requirement on a stuck provider: %v", err)
	}
}

// TestLateDeclarationIsKept: a provider that answers only after admissions have
// stopped waiting is not asked again; its answer admits the retry.
func TestLateDeclarationIsKept(t *testing.T) {
	shortLookups(t, 50*time.Millisecond)
	slow := newGated(aei.Lifecycle{})
	d := NewDeclaration(slow, nil)
	if err := CheckLifecycle(context.Background(), class(), d, wantPerRun); !temporary(err) {
		t.Fatalf("before the provider answers: CheckLifecycle = %v, want a temporary error", err)
	}
	close(slow.gate) // the provider answers, after the admission gave up
	deadline := time.Now().Add(5 * time.Second)
	for {
		err := CheckLifecycle(context.Background(), class(), d, wantPerRun)
		if err == nil {
			break
		}
		if !temporary(err) || time.Now().After(deadline) {
			t.Fatalf("retry after the provider answered: CheckLifecycle = %v, want admitted", err)
		}
	}
	if got := slow.calls.Load(); got != 1 {
		t.Fatalf("Lifecycle called %d times, want 1: the late answer must be kept", got)
	}
}

// TestAdvertisedMismatchSkipsProvider: a requirement the class's own capabilities
// rule out is rejected for good without consulting the provider, so a stuck
// provider does not turn it into a retry that cannot succeed. A requirement the
// class does not rule out still waits for the provider.
func TestAdvertisedMismatchSkipsProvider(t *testing.T) {
	shortLookups(t, 50*time.Millisecond)
	for _, tc := range []struct {
		name string
		caps []string
		req  aeiv1.Requirements
		want string // "" means temporary
	}{
		{"DURABLE rules out perRun", []string{"DURABLE"}, wantPerRun, ReasonRuntimeLifecycleNotSatisfied},
		{"MULTIPLEXED rules out perRun", []string{"MULTIPLEXED"}, wantPerRun, ReasonRuntimeLifecycleNotSatisfied},
		{"SNAPSHOT rules out none", []string{"SNAPSHOT"}, aeiv1.Requirements{StatePersistence: "none"}, ReasonStatePersistenceNotSatisfied},
		{"SNAPSHOT rules out none alongside perRun", []string{"SNAPSHOT"}, aeiv1.Requirements{RuntimeLifecycle: "perRun", StatePersistence: "none"}, ReasonStatePersistenceNotSatisfied},
		{"DURABLE leaves none to the provider", []string{"DURABLE"}, aeiv1.Requirements{StatePersistence: "none"}, ""},
		{"SNAPSHOT leaves perRun to the provider", []string{"SNAPSHOT"}, wantPerRun, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stuck := newGated(aei.Lifecycle{})
			defer close(stuck.gate)
			err := CheckLifecycle(context.Background(), class(tc.caps...), NewDeclaration(stuck, nil), tc.req)
			if tc.want == "" {
				if !temporary(err) {
					t.Fatalf("CheckLifecycle = %v, want a temporary error", err)
				}
				return
			}
			if !rejected(err, tc.want) {
				t.Fatalf("CheckLifecycle = %v, want a permanent %s", err, tc.want)
			}
			if got := stuck.calls.Load(); got != 0 {
				t.Fatalf("provider consulted %d times for a requirement its class rules out", got)
			}
		})
	}
}

// TestLifecycleLookupHonorsContext: a caller whose context ends stops waiting.
func TestLifecycleLookupHonorsContext(t *testing.T) {
	stuck := newGated(aei.Lifecycle{})
	defer close(stuck.gate)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := CheckLifecycle(ctx, class(), NewDeclaration(stuck, nil), aeiv1.Requirements{StatePersistence: "none"}); !temporary(err) {
		t.Fatalf("CheckLifecycle = %v, want a temporary error", err)
	}
}

// TestLifecycleLookupContainsPanic: a provider that panics in Lifecycle fails the
// requirement closed, as a mismatch rather than a temporary error, instead of
// crashing the caller; the outcome is kept for that launcher.
func TestLifecycleLookupContainsPanic(t *testing.T) {
	p := panicking{calls: new(atomic.Int32)}
	d := NewDeclaration(p, nil)
	for i := 0; i < 2; i++ {
		if err := CheckLifecycle(context.Background(), class(), d, wantPerRun); !rejected(err, ReasonRuntimeLifecycleNotSatisfied) {
			t.Fatalf("CheckLifecycle %d = %v, want a permanent RuntimeLifecycleNotSatisfied", i, err)
		}
	}
	if got := p.calls.Load(); got != 1 {
		t.Fatalf("Lifecycle called %d times, want 1", got)
	}
}
