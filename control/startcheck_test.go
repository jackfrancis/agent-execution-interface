package control

import (
	"context"
	"errors"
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
