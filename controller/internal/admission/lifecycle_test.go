package admission

import (
	"context"
	"errors"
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

// TestLifecycleLookupIsBounded: a provider whose Lifecycle blocks makes its
// lifecycle unknown after LookupTimeout, so a requirement fails closed instead of
// holding the caller; once its class's permits are held by stuck calls, further
// lookups for it fail at once; and other classes are unaffected.
func TestLifecycleLookupIsBounded(t *testing.T) {
	defer func(d time.Duration) { LookupTimeout = d }(LookupTimeout)
	LookupTimeout = 50 * time.Millisecond

	stuck := blocking{release: make(chan struct{})}
	defer close(stuck.release)
	req := aeiv1.Requirements{RuntimeLifecycle: "perRun"}
	for i := 0; i < lookupsPerClass+2; i++ {
		start := time.Now()
		err := CheckLifecycle(context.Background(), namedClass("stuck-class"), stuck, req)
		var ae *Error
		if !errors.As(err, &ae) || ae.Reason != ReasonRuntimeLifecycleNotSatisfied {
			t.Fatalf("lookup %d: CheckLifecycle = %v, want RuntimeLifecycleNotSatisfied", i, err)
		}
		if took := time.Since(start); took > LookupTimeout+time.Second {
			t.Fatalf("lookup %d held the caller for %s", i, took)
		}
	}
	if err := CheckLifecycle(context.Background(), namedClass("healthy-class"), perRun, req); err != nil {
		t.Fatalf("a stuck provider in another class blocked this one: %v", err)
	}
	// No requirement never consults the provider, so it is not held either.
	if err := CheckLifecycle(context.Background(), namedClass("stuck-class"), stuck, aeiv1.Requirements{RuntimeLifecycle: "any"}); err != nil {
		t.Fatalf("no requirement on a stuck provider: %v", err)
	}
}

// TestLifecycleLookupHonorsContext: a caller whose context ends stops waiting.
func TestLifecycleLookupHonorsContext(t *testing.T) {
	stuck := blocking{release: make(chan struct{})}
	defer close(stuck.release)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := CheckLifecycle(ctx, namedClass("cancelled-class"), stuck, aeiv1.Requirements{StatePersistence: "none"}); err == nil {
		t.Fatal("admitted with a cancelled lookup")
	}
}

// TestLifecycleLookupContainsPanic: a provider that panics in Lifecycle fails the
// requirement closed rather than crashing the caller.
func TestLifecycleLookupContainsPanic(t *testing.T) {
	err := CheckLifecycle(context.Background(), namedClass("panic-class"), panicking{}, aeiv1.Requirements{RuntimeLifecycle: "perRun"})
	var ae *Error
	if !errors.As(err, &ae) || ae.Reason != ReasonRuntimeLifecycleNotSatisfied {
		t.Fatalf("CheckLifecycle = %v, want RuntimeLifecycleNotSatisfied", err)
	}
}
