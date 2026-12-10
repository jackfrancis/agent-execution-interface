package control

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

var errChanged = errors.New("what the run was admitted against changed")

// A failing start check fails the run without starting it: no credential is
// minted and the provider is never called.
func TestStartCheckFailureStartsNothing(t *testing.T) {
	auth := &stubAuthority{}
	p := New(Config{Authority: auth, Logger: quietLog})
	l := &countingLauncher{}
	id, err := p.Submit(context.Background(), l, aei.RunSpec{ID: "run-check"},
		WithStartCheck(func(context.Context) error { return errChanged }))
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	st := waitFailed(t, p, id)
	if !strings.Contains(st.Err, errChanged.Error()) || !strings.Contains(st.Err, "not started") {
		t.Errorf("status error %q, want the start check's error", st.Err)
	}
	if l.launched != 0 || auth.minted != 0 {
		t.Errorf("launched %d, minted %d; a run failing its start check must do neither", l.launched, auth.minted)
	}

	res, err := p.RunWithOptions(context.Background(), l, aei.RunSpec{ID: "run-check-crd"},
		WithStartCheck(func(context.Context) error { return errChanged }))
	if !errors.Is(err, errChanged) || !errors.Is(res.Err, errChanged) {
		t.Fatalf("RunWithOptions = %v, %v; want the start check's error", res.Err, err)
	}
	if l.launched != 0 || auth.minted != 0 {
		t.Errorf("launched %d, minted %d after RunWithOptions; want neither", l.launched, auth.minted)
	}
}

// The start check runs when the run leaves the queue, not when it is accepted: a
// change made while the run waits for a create slot stops it.
func TestStartCheckRunsAfterQueueWait(t *testing.T) {
	g := &gated{gate: make(chan struct{}), entered: make(chan string, 4)}
	p := New(Config{Secret: []byte("k"), Logger: quietLog, MaxConcurrentCreates: 1})
	if _, err := p.Submit(context.Background(), g, aei.RunSpec{ID: "blocker", Deadline: 10 * time.Second}); err != nil {
		t.Fatal(err)
	}
	<-g.entered

	var changed, checks atomic.Bool
	check := WithStartCheck(func(context.Context) error {
		checks.Store(true)
		if changed.Load() {
			return errChanged
		}
		return nil
	})
	if _, err := p.Submit(context.Background(), g, aei.RunSpec{ID: "queued", Deadline: 10 * time.Second}, check); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if checks.Load() {
		t.Fatal("start check ran while the run was still queued")
	}
	changed.Store(true) // the change lands while the run waits
	close(g.gate)

	st := waitFailed(t, p, "queued")
	if !strings.Contains(st.Err, errChanged.Error()) {
		t.Errorf("queued run error %q, want the start check's error", st.Err)
	}
	g.mu.Lock()
	_, dispatched := g.creds["queued"]
	g.mu.Unlock()
	if dispatched {
		t.Error("the queued run was dispatched after its start check failed")
	}
}

// A passing start check is invisible: the run starts and completes as usual.
func TestStartCheckPassStartsRun(t *testing.T) {
	p := New(Config{Secret: []byte("k"), Logger: quietLog})
	l := &countingLauncher{}
	var calls atomic.Int32
	res, err := p.RunWithOptions(context.Background(), l, aei.RunSpec{ID: "run-ok"},
		WithStartCheck(func(context.Context) error { calls.Add(1); return nil }))
	if err != nil || res.Err != nil {
		t.Fatalf("RunWithOptions = %v, %v; want success", res.Err, err)
	}
	if calls.Load() != 1 || l.launched != 1 {
		t.Fatalf("start check calls %d, launches %d; want 1 and 1", calls.Load(), l.launched)
	}
}

// A start check that hangs (and ignores its context) costs its run the create
// slot only until the create timeout: the run fails, the slot goes to another
// provider's run, and at most twice MaxConcurrentCreates hung checks per provider
// are outstanding. A late result is dropped.
func TestStartCheckIsBoundedByCreateTimeout(t *testing.T) {
	p := New(Config{Secret: []byte("k"), Logger: quietLog, MaxConcurrentCreates: 1, MaxQueued: 16, CreateTimeout: 50 * time.Millisecond})
	hang := make(chan struct{})
	t.Cleanup(func() { close(hang) })
	var entered, outstanding, peak atomic.Int32
	stuck := WithStartCheck(func(context.Context) error {
		entered.Add(1)
		n := outstanding.Add(1)
		defer outstanding.Add(-1)
		for {
			old := peak.Load()
			if n <= old || peak.CompareAndSwap(old, n) {
				break
			}
		}
		<-hang     // ignores ctx
		return nil // a late "pass" that must not start the run
	})

	stuckLauncher := &countingLauncher{}
	var ids []string
	for i := range 5 {
		id, err := p.Submit(context.Background(), stuckLauncher, aei.RunSpec{ID: fmt.Sprintf("stuck-%d", i), Deadline: 10 * time.Second},
			WithProviderClass("hung-class"), stuck)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for _, id := range ids {
		st := waitFailedWithin(t, p, id, 5*time.Second)
		if !strings.Contains(st.Err, "start check") {
			t.Errorf("run %s error %q, want the start check named", id, st.Err)
		}
	}
	if stuckLauncher.launched != 0 {
		t.Fatalf("a run whose start check never returned was launched %d times", stuckLauncher.launched)
	}
	if got := peak.Load(); got > 2 {
		t.Fatalf("%d hung start checks outstanding for one provider, want at most 2 (2*MaxConcurrentCreates)", got)
	}
	if entered.Load() == 0 {
		t.Fatal("start check never ran")
	}

	// The single create slot is free again: another provider's run starts.
	other := &countingLauncher{}
	res, err := p.RunWithOptions(context.Background(), other, aei.RunSpec{ID: "other", Deadline: 5 * time.Second}, WithProviderClass("healthy-class"))
	if err != nil || res.Err != nil || other.launched != 1 {
		t.Fatalf("other provider's run = %v, %v (launched %d); want it to start", res.Err, err, other.launched)
	}
}

// leaseProbe is a start lease that records when the plane releases it.
type leaseProbe struct {
	released chan struct{}
	calls    atomic.Int32
}

func newLeaseProbe() *leaseProbe { return &leaseProbe{released: make(chan struct{})} }

func (l *leaseProbe) release() {
	if l.calls.Add(1) == 1 {
		close(l.released)
	}
}

func (l *leaseProbe) isReleased() bool {
	select {
	case <-l.released:
		return true
	default:
		return false
	}
}

func (l *leaseProbe) waitReleased(t *testing.T) {
	t.Helper()
	select {
	case <-l.released:
	case <-time.After(5 * time.Second):
		t.Fatal("the plane never released the start lease")
	}
}

// heldLaunch is a plain provider whose Launch returns when gate closes.
type heldLaunch struct{ entered, gate chan struct{} }

func (h *heldLaunch) Launch(_ context.Context, s aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	close(h.entered)
	<-h.gate
	return aei.Handle{Provider: "held", Ref: s.ID}, nil
}

// heldAwait is an async provider whose Await returns when gate closes.
type heldAwait struct{ entered, gate chan struct{} }

func (h *heldAwait) Launch(context.Context, aei.RunSpec, aei.Credential) (aei.Handle, error) {
	return aei.Handle{}, errors.New("not used")
}
func (h *heldAwait) Dispatch(_ context.Context, s aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	return aei.Handle{Provider: "held", Ref: s.ID}, nil
}
func (h *heldAwait) Await(context.Context, aei.Handle) (aei.Result, error) {
	close(h.entered)
	<-h.gate
	return aei.Result{}, nil
}

// A start lease is held until the plane's last provider call for the run has
// returned: a plain provider's Launch, or an async provider's Await. What the
// lease protects (the cached launcher) is therefore never closed under a call.
func TestStartLeaseHeldUntilLastProviderCall(t *testing.T) {
	for _, tc := range []struct {
		name string
		make func(entered, gate chan struct{}) aei.Launcher
	}{
		{"launch", func(e, g chan struct{}) aei.Launcher { return &heldLaunch{e, g} }},
		{"await", func(e, g chan struct{}) aei.Launcher { return &heldAwait{e, g} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered, gate := make(chan struct{}), make(chan struct{})
			p := New(Config{Secret: []byte("k"), Logger: quietLog})
			lease := newLeaseProbe()
			id, err := p.Submit(context.Background(), tc.make(entered, gate), aei.RunSpec{ID: "run-" + tc.name, Deadline: 10 * time.Second},
				WithStartLease(func(context.Context) (func(), error) { return lease.release, nil }))
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the provider was never called")
			}
			// The run's outcome can be decided elsewhere (the runtime's callback)
			// while the provider call is still in progress; the lease must outlast
			// the call, not the outcome.
			p.fire(id, aei.Result{})
			time.Sleep(50 * time.Millisecond)
			if lease.isReleased() {
				t.Fatal("start lease released while the provider call was still in progress")
			}
			close(gate)
			lease.waitReleased(t)
			time.Sleep(20 * time.Millisecond)
			if n := lease.calls.Load(); n != 1 {
				t.Fatalf("start lease released %d times, want once", n)
			}
		})
	}
}

type refusingAuthority struct{}

func (refusingAuthority) Mint(Claims) (string, error)  { return "", errors.New("issuer down") }
func (refusingAuthority) Verify(string) (Claims, bool) { return Claims{}, false }

// A run that fails after its start lease was taken, before reaching the
// provider, releases the lease at once; so does a check that fails but returns a
// release anyway.
func TestStartLeaseReleasedWhenRunNeverReachesProvider(t *testing.T) {
	t.Run("mint fails", func(t *testing.T) {
		p := New(Config{Authority: refusingAuthority{}, Logger: quietLog})
		l := &countingLauncher{}
		lease := newLeaseProbe()
		res, _ := p.RunWithOptions(context.Background(), l, aei.RunSpec{ID: "run-mint"},
			WithStartLease(func(context.Context) (func(), error) { return lease.release, nil }))
		if res.Err == nil || l.launched != 0 {
			t.Fatalf("run = %v, launched %d; want a failed run that never launched", res.Err, l.launched)
		}
		lease.waitReleased(t)
	})
	t.Run("check fails", func(t *testing.T) {
		p := New(Config{Secret: []byte("k"), Logger: quietLog})
		l := &countingLauncher{}
		lease := newLeaseProbe()
		res, _ := p.RunWithOptions(context.Background(), l, aei.RunSpec{ID: "run-check"},
			WithStartLease(func(context.Context) (func(), error) { return lease.release, errChanged }))
		if !errors.Is(res.Err, errChanged) || l.launched != 0 {
			t.Fatalf("run = %v, launched %d; want the check's error and no launch", res.Err, l.launched)
		}
		lease.waitReleased(t)
	})
}

// A start lease that arrives after the create budget ended is released at once:
// the run has already failed and will make no provider call.
func TestLateStartLeaseIsReleased(t *testing.T) {
	p := New(Config{Secret: []byte("k"), Logger: quietLog, CreateTimeout: 50 * time.Millisecond})
	l := &countingLauncher{}
	lease := newLeaseProbe()
	slow := make(chan struct{})
	id, err := p.Submit(context.Background(), l, aei.RunSpec{ID: "run-late", Deadline: 10 * time.Second},
		WithStartLease(func(context.Context) (func(), error) {
			<-slow // ignores ctx
			return lease.release, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	waitFailed(t, p, id)
	close(slow)
	lease.waitReleased(t)
	if l.launched != 0 {
		t.Fatalf("launched %d after a late start lease; want 0", l.launched)
	}
}

// slowCapability is a provider whose PullsCredential, which takes no context,
// returns when gate closes.
type slowCapability struct {
	countingLauncher
	entered, gate    chan struct{}
	released         func() bool // whether the run's lease was released
	hostCalled       atomic.Bool
	hostAfterRelease atomic.Bool
}

func (s *slowCapability) PullsCredential() bool { close(s.entered); <-s.gate; return true }
func (s *slowCapability) TicketActorHost(aei.RunSpec) string {
	s.hostCalled.Store(true)
	s.hostAfterRelease.Store(s.released())
	return "actor"
}

// A credential capability call that outlives the create timeout keeps the run's
// start lease until it returns: the run fails at the timeout and gives back its
// create slot, but the lease (the launcher) is released only after the provider
// call, and the calls it makes after, have returned.
func TestStartLeaseOutlivesCapabilityCall(t *testing.T) {
	p := New(Config{Secret: []byte("k"), Logger: quietLog, MaxConcurrentCreates: 1, CreateTimeout: 50 * time.Millisecond})
	lease := newLeaseProbe()
	l := &slowCapability{entered: make(chan struct{}), gate: make(chan struct{}), released: lease.isReleased}
	id, err := p.Submit(context.Background(), l, aei.RunSpec{ID: "run-capability", Deadline: 10 * time.Second},
		WithStartLease(func(context.Context) (func(), error) { return lease.release, nil }))
	if err != nil {
		t.Fatal(err)
	}
	<-l.entered
	waitFailed(t, p, id)
	// The create slot is free for another run while the capability call goes on.
	other := &countingLauncher{}
	if res, err := p.RunWithOptions(context.Background(), other, aei.RunSpec{ID: "other", Deadline: 5 * time.Second}, WithProviderClass("other")); err != nil || res.Err != nil {
		t.Fatalf("another run with the slot freed = %v, %v", res.Err, err)
	}
	time.Sleep(50 * time.Millisecond)
	if lease.isReleased() {
		t.Fatal("start lease released while PullsCredential was still running")
	}
	close(l.gate)
	lease.waitReleased(t)
	if !l.hostCalled.Load() || l.hostAfterRelease.Load() {
		t.Fatalf("TicketActorHost called=%v, after the lease was released=%v; want called, before", l.hostCalled.Load(), l.hostAfterRelease.Load())
	}
	if l.launched != 0 {
		t.Fatalf("a run that timed out was launched %d times", l.launched)
	}
}

// A start lease release that panics is contained wherever the last reference is
// given back, including on a credential capability worker that outlived the run.
func TestPanickingStartLeaseReleaseIsContained(t *testing.T) {
	p := New(Config{Secret: []byte("k"), Logger: quietLog, CreateTimeout: 50 * time.Millisecond})
	attempted := make(chan struct{})
	l := &slowCapability{entered: make(chan struct{}), gate: make(chan struct{}), released: func() bool { return false }}
	id, err := p.Submit(context.Background(), l, aei.RunSpec{ID: "run-panicking-release", Deadline: 10 * time.Second},
		WithStartLease(func(context.Context) (func(), error) {
			return func() { close(attempted); panic("caller cleanup bug") }, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	<-l.entered
	waitFailed(t, p, id) // the run has let go; the capability worker holds the last reference
	close(l.gate)
	select {
	case <-attempted:
	case <-time.After(5 * time.Second):
		t.Fatal("the lease was never released")
	}
	time.Sleep(50 * time.Millisecond) // an unrecovered panic would end the test binary here
	// The plane still serves runs.
	if res, err := p.RunWithOptions(context.Background(), &countingLauncher{}, aei.RunSpec{ID: "after", Deadline: 5 * time.Second}); err != nil || res.Err != nil {
		t.Fatalf("run after the panicking release = %v, %v", res.Err, err)
	}
}
