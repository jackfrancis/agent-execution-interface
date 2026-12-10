package aeiruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mustLoad(t *testing.T, md map[string]string) *Runtime {
	t.Helper()
	rt, err := Load(context.Background(), func(string) string { return "" }, md)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return rt
}

// sessionBroker is a fake trusted broker whose /redeem attests, per ticket, the
// run's session and its owner-bound scope (control's /redeem answer).
type sessionBroker struct {
	srv      *httptest.Server
	mu       sync.Mutex
	att      map[string]map[string]any // ticket -> /redeem body
	requests atomic.Int32              // every request received
}

func newSessionBroker(t *testing.T) *sessionBroker {
	t.Helper()
	b := &sessionBroker{att: map[string]map[string]any{}}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.requests.Add(1)
		var body struct {
			Ticket string `json:"ticket"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		b.mu.Lock()
		out, ok := b.att[body.Ticket]
		delete(b.att, body.Ticket) // single-use
		b.mu.Unlock()
		if r.URL.Path != "/redeem" || !ok {
			http.Error(w, "invalid ticket", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(b.srv.Close)
	return b
}

// owner is a test stand-in for a verified (namespace, app, subject) origin.
type owner struct{ ns, app, sub string }

// scope mimics the platform's opaque owner-bound scope (aei.SessionScope); the
// runtime treats it as opaque, so any injective encoding works here.
func (o owner) scope(session string) string {
	return fmt.Sprintf("v1:%q/%q/%q/%q", o.ns, o.app, o.sub, session)
}

// load redeems a ticket the broker attests for o's session, carrying metadata
// session mdSession (normally the same session).
func (b *sessionBroker) load(t *testing.T, runID string, o owner, session, mdSession string) *Runtime {
	t.Helper()
	att := map[string]any{"credential": "tok-" + runID, "expires_in": 600, "run_id": runID}
	if session != "" {
		att["session"], att["session_scope"] = session, o.scope(session)
	}
	return b.loadWith(t, runID, mdSession, att)
}

// loadWith redeems at b, the broker the trusted process environment names.
func (b *sessionBroker) loadWith(t *testing.T, runID, mdSession string, att map[string]any) *Runtime {
	t.Helper()
	return b.loadVia(t, map[string]string{EnvControlURL: b.srv.URL}, nil, runID, mdSession, att)
}

// loadVia registers att for a fresh ticket and loads the run with the given
// trusted environment and extra task metadata (which may name a broker).
func (b *sessionBroker) loadVia(t *testing.T, env, extraMD map[string]string, runID, mdSession string, att map[string]any) *Runtime {
	t.Helper()
	rt, err := b.tryLoadVia(env, extraMD, runID, mdSession, att)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return rt
}

func (b *sessionBroker) tryLoadVia(env, extraMD map[string]string, runID, mdSession string, att map[string]any) (*Runtime, error) {
	ticket := fmt.Sprintf("tkt-%s-%d", runID, seq.Add(1))
	b.mu.Lock()
	b.att[ticket] = att
	b.mu.Unlock()
	md := map[string]string{EnvRunID: runID, EnvTicket: ticket}
	if mdSession != "" {
		md[EnvSession] = mdSession
	}
	for k, v := range extraMD {
		md[k] = v
	}
	return Load(context.Background(), func(k string) string { return env[k] }, md)
}

// seq makes session keys and tickets unique per test invocation, so a repeated
// run (-count=N) never finds the warm entries of an earlier one in the
// process-global cache.
var seq atomic.Uint64

// uniq returns base made unique to this invocation.
func uniq(base string) string { return fmt.Sprintf("%s-%d", base, seq.Add(1)) }

var (
	alice     = owner{"team-a", "gofer", "alice"}
	bob       = owner{"team-a", "gofer", "bob"}
	otherApp  = owner{"team-a", "scout", "alice"}
	otherNS   = owner{"team-b", "gofer", "alice"}
	appNoUser = owner{"team-a", "gofer", ""}
)

// TestWorkingWarmAcrossTurns: a session's working set is built once and reused on the
// next turn of the same owner in the same process (the durable-serve-loop case), and
// reports warm.
func TestWorkingWarmAcrossTurns(t *testing.T) {
	b := newSessionBroker(t)
	builds := 0
	build := func(context.Context) (int, error) { builds++; return 42, nil }

	session := uniq("warm-A")
	rt1 := b.load(t, "warm-r1", alice, session, session)
	if v, err := Working(context.Background(), rt1.Session(), build); err != nil || v != 42 {
		t.Fatalf("turn 1 = %v, %v", v, err)
	}

	rt2 := b.load(t, "warm-r2", alice, session, session)
	s2 := rt2.Session()
	if v, err := Working(context.Background(), s2, build); err != nil || v != 42 {
		t.Fatalf("turn 2 = %v, %v", v, err)
	}
	if builds != 1 {
		t.Fatalf("builds = %d, want 1 (turn 2 reuses the warm working set)", builds)
	}
	if !s2.Warm() {
		t.Error("turn 2 should report warm")
	}
	if s2.Key() != session {
		t.Errorf("Key = %q, want the app-visible session %q", s2.Key(), session)
	}
}

// TestWorkingSeparatesOwners: the same session key from a different principal (a
// different subject, app or namespace) gets its own working set — it never sees the
// first principal's cached value — while each principal stays warm for itself.
func TestWorkingSeparatesOwners(t *testing.T) {
	b := newSessionBroker(t)
	session := uniq("shared-key")
	builds := map[owner]int{}
	buildFor := func(o owner) func(context.Context) (string, error) {
		return func(context.Context) (string, error) {
			builds[o]++
			return "secret-of-" + o.sub + "@" + o.ns + "/" + o.app, nil
		}
	}
	want := func(o owner) string { return "secret-of-" + o.sub + "@" + o.ns + "/" + o.app }

	owners := []owner{alice, bob, otherApp, otherNS, appNoUser}
	for i, o := range owners {
		rt := b.load(t, fmt.Sprintf("own-%d-a", i), o, session, session)
		s := rt.Session()
		v, err := Working(context.Background(), s, buildFor(o))
		if err != nil || v != want(o) {
			t.Fatalf("%+v first turn = %q, %v; want its own %q", o, v, err, want(o))
		}
		if s.Warm() {
			t.Errorf("%+v first turn reported warm: it attached to another owner's working set", o)
		}
	}
	for i, o := range owners {
		rt := b.load(t, fmt.Sprintf("own-%d-b", i), o, session, session)
		s := rt.Session()
		v, err := Working(context.Background(), s, buildFor(o))
		if err != nil || v != want(o) || !s.Warm() {
			t.Fatalf("%+v second turn = %q, %v, warm=%v; want its own warm %q", o, v, err, s.Warm(), want(o))
		}
		if builds[o] != 1 {
			t.Errorf("%+v builds = %d, want 1", o, builds[o])
		}
	}
}

// TestWorkingUnattestedOwnerNeverSharesAcrossRuns: a run whose session owner the
// broker did not attest (a pushed credential, metadata only) never reuses another
// run's working set, though it may reuse its own within the run.
func TestWorkingUnattestedOwnerNeverSharesAcrossRuns(t *testing.T) {
	builds := 0
	build := func(context.Context) (int, error) { builds++; return builds, nil }

	us := uniq("unattested-A")
	rt1 := mustLoad(t, map[string]string{EnvRunID: "un-r1", EnvControlURL: "http://cp", EnvSession: us})
	if v, _ := Working(context.Background(), rt1.Session(), build); v != 1 {
		t.Fatalf("run 1 = %d", v)
	}
	s1 := rt1.Session()
	if v, _ := Working(context.Background(), s1, build); v != 1 || !s1.Warm() {
		t.Fatalf("run 1 second call = %d warm=%v; want its own warm set", v, s1.Warm())
	}

	rt2 := mustLoad(t, map[string]string{EnvRunID: "un-r2", EnvControlURL: "http://cp", EnvSession: us,
		EnvCredential: "pushed"})
	s2 := rt2.Session()
	if v, _ := Working(context.Background(), s2, build); v != 2 || s2.Warm() {
		t.Fatalf("run 2 = %d warm=%v; an unattested run must rebuild, not reuse run 1's set", v, s2.Warm())
	}
	// Run-private sets live in a store of the run's own, never the global LRU.
	if rt1.sessionStore == sessions || rt2.sessionStore == sessions || rt1.sessionStore == rt2.sessionStore {
		t.Fatal("unattested runs must each get a private store outside the process-global cache")
	}
}

// TestWorkingOnlyTrustedBrokerShares: an attested scope keys the shared cache only
// when the ticket was redeemed at the broker the trusted environment names, and
// the broker is part of the key. Task metadata that redirects away from that
// broker is refused before the ticket is sent; with no trusted broker the set is
// run-private; and two trusted brokers attesting the same scope never mix.
func TestWorkingOnlyTrustedBrokerShares(t *testing.T) {
	trusted, rogue := newSessionBroker(t), newSessionBroker(t)
	session := uniq("broker-session")
	att := func(runID string) map[string]any {
		return map[string]any{"credential": "tok", "run_id": runID, "session": session, "session_scope": alice.scope(session)}
	}
	build := func(v string) func(context.Context) (string, error) {
		return func(context.Context) (string, error) { return v, nil }
	}
	first := trusted.loadWith(t, "br-r1", session, att("br-r1"))
	if v, _ := Working(context.Background(), first.Session(), build("trusted-data")); v != "trusted-data" {
		t.Fatalf("trusted build = %q", v)
	}

	// The environment names the trusted broker; task metadata redirects. The
	// load is refused and the conflicting endpoint never sees the ticket.
	for _, md := range []map[string]string{
		{EnvBrokerURL: rogue.srv.URL},
		{EnvControlURL: rogue.srv.URL},
	} {
		if _, err := rogue.tryLoadVia(map[string]string{EnvControlURL: trusted.srv.URL}, md, "br-r2", session, att("br-r2")); err == nil {
			t.Fatalf("metadata %v redirected the broker away from the trusted environment", md)
		}
	}
	if n := rogue.requests.Load(); n != 0 {
		t.Fatalf("the conflicting broker received %d request(s); the ticket must not be sent", n)
	}

	for name, rt := range map[string]*Runtime{
		// No trusted environment at all: metadata alone names the broker.
		"no env broker": rogue.loadVia(t, nil, map[string]string{EnvControlURL: rogue.srv.URL}, "br-r3", session, att("br-r3")),
		// A second, also-trusted broker attesting the identical scope.
		"other trusted broker": rogue.loadWith(t, "br-r4", session, att("br-r4")),
	} {
		s := rt.Session()
		if v, _ := Working(context.Background(), s, build("other")); v != "other" || s.Warm() {
			t.Errorf("%s: got %q warm=%v; must not reach the trusted broker's entry", name, v, s.Warm())
		}
		if name == "no env broker" && rt.sessionStore == sessions {
			t.Errorf("%s: an untrusted broker's scope keyed the shared cache", name)
		}
	}

	again := trusted.loadWith(t, "br-r5", session, att("br-r5"))
	if s := again.Session(); func() bool {
		v, _ := Working(context.Background(), s, build("x"))
		return v != "trusted-data" || !s.Warm()
	}() {
		t.Fatal("the trusted broker's own next turn must stay warm")
	}
}

// TestLoadPinsSplitControlURL: with a separate broker, the trusted environment
// also pins the completion endpoint. Task metadata that varies only the callback
// is refused before the ticket is redeemed, so the run credential never reaches
// it, and so is a ticket or a pushed credential when the environment names no
// control URL at all;
// metadata that repeats the trusted callback loads and completes there.
func TestLoadPinsSplitControlURL(t *testing.T) {
	broker := newSessionBroker(t)
	var trustedHits, rogueHits atomic.Int64
	callback := func(n *atomic.Int64) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n.Add(1)
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(srv.Close)
		return srv
	}
	trustedCB, rogueCB := callback(&trustedHits), callback(&rogueHits)
	env := map[string]string{EnvBrokerURL: broker.srv.URL, EnvControlURL: trustedCB.URL}
	att := func(runID string) map[string]any {
		return map[string]any{"credential": "tok-" + runID, "expires_in": 600, "run_id": runID}
	}

	if _, err := broker.tryLoadVia(env, map[string]string{EnvControlURL: rogueCB.URL}, "cb-r1", "", att("cb-r1")); err == nil {
		t.Fatal("task metadata redirected the completion endpoint away from the trusted environment")
	}
	if n := broker.requests.Load(); n != 0 {
		t.Fatalf("the broker received %d request(s) for a refused load; the ticket must not be redeemed", n)
	}

	// The environment names only the broker: the callback would be chosen by task
	// metadata alone, so the ticket is not redeemed (and so not consumed).
	if _, err := broker.tryLoadVia(map[string]string{EnvBrokerURL: broker.srv.URL}, map[string]string{EnvControlURL: rogueCB.URL}, "cb-r3", "", att("cb-r3")); err == nil {
		t.Fatal("a ticket was redeemed with no trusted completion endpoint")
	}
	if n := broker.requests.Load(); n != 0 {
		t.Fatalf("the broker received %d request(s) with no trusted control URL; the ticket must not be consumed", n)
	}
	// The same environment supplying a pushed credential: Complete would send it
	// to the metadata-chosen callback, so it is refused as well.
	pushedEnv := map[string]string{EnvBrokerURL: broker.srv.URL, EnvCredential: "pushed-bearer"}
	if _, err := Load(context.Background(), func(k string) string { return pushedEnv[k] },
		map[string]string{EnvRunID: "cb-r4", EnvControlURL: rogueCB.URL}); err == nil {
		t.Fatal("a pushed credential was accepted with no trusted completion endpoint")
	}

	rt := broker.loadVia(t, env, map[string]string{EnvControlURL: trustedCB.URL + "/"}, "cb-r2", "", att("cb-r2"))
	if err := rt.Complete(context.Background(), nil, Timing{}, ""); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if trustedHits.Load() != 1 || rogueHits.Load() != 0 {
		t.Fatalf("completion reached trusted=%d rogue=%d; want 1 and 0", trustedHits.Load(), rogueHits.Load())
	}
}

// TestWorkingRejectsUnmatchedAttestation: a cached set is served only when the
// broker attests exactly this run's session. A metadata session that differs from
// the attested one (tampered metadata), or a broker that attests no session scope
// (an older control plane), gets no cross-run reuse.
func TestWorkingRejectsUnmatchedAttestation(t *testing.T) {
	b := newSessionBroker(t)
	build := func(v string) func(context.Context) (string, error) {
		return func(context.Context) (string, error) { return v, nil }
	}
	vs := uniq("victim-session")
	victim := b.load(t, "mm-r1", alice, vs, vs)
	if v, _ := Working(context.Background(), victim.Session(), build("alice-data")); v != "alice-data" {
		t.Fatalf("victim build = %q", v)
	}

	// Bob's ticket attests his own session; the task metadata names alice's.
	tampered := b.load(t, "mm-r2", bob, uniq("bob-session"), vs)
	s := tampered.Session()
	if v, _ := Working(context.Background(), s, build("bob-data")); v != "bob-data" || s.Warm() {
		t.Fatalf("tampered run = %q warm=%v; must not attach to the victim's set", v, s.Warm())
	}

	// A broker that attests no session at all: ownership unknown, no reuse.
	for i, att := range []map[string]any{
		{"credential": "tok", "run_id": "mm-r3"},
		{"credential": "tok", "run_id": "mm-r4", "session": vs},
		{"credential": "tok", "run_id": "mm-r5", "session_scope": alice.scope(vs)},
	} {
		rt := b.loadWith(t, fmt.Sprintf("mm-r%d", i+3), vs, att)
		s := rt.Session()
		if v, _ := Working(context.Background(), s, build("rebuilt")); v != "rebuilt" || s.Warm() {
			t.Fatalf("attestation %v: got %q warm=%v; want a private rebuild", att, v, s.Warm())
		}
	}
}

// TestWorkingOneShotAlwaysRebuilds: with no session (a one-shot run) there is no
// caching — each call rebuilds, and Warm is always false — attested or not.
func TestWorkingOneShotAlwaysRebuilds(t *testing.T) {
	b := newSessionBroker(t)
	for _, rt := range []*Runtime{
		mustLoad(t, map[string]string{EnvRunID: "r", EnvControlURL: "http://cp"}), // no AEI_SESSION
		b.load(t, "os-r1", alice, "", ""),
	} {
		builds := 0
		build := func(context.Context) (int, error) { builds++; return 1, nil }

		_, _ = Working(context.Background(), rt.Session(), build)
		s := rt.Session()
		_, _ = Working(context.Background(), s, build)
		if builds != 2 {
			t.Fatalf("builds = %d, want 2 (no session ⇒ no caching)", builds)
		}
		if s.Warm() {
			t.Error("a one-shot session is never warm")
		}
	}
}

// TestWorkingConcurrentOwnersSingleFlight: concurrent turns of one owner share one
// rebuild, and a concurrent second owner on the same session key gets its own.
func TestWorkingConcurrentOwnersSingleFlight(t *testing.T) {
	b := newSessionBroker(t)
	var aliceBuilds, bobBuilds atomic.Int32
	release := make(chan struct{})
	const n = 8
	cs := uniq("cc-session")
	rts := make([]*Runtime, 0, 2*n)
	for i := 0; i < n; i++ {
		rts = append(rts, b.load(t, fmt.Sprintf("cc-a%d", i), alice, cs, cs))
		rts = append(rts, b.load(t, fmt.Sprintf("cc-b%d", i), bob, cs, cs))
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(rts))
	for i, rt := range rts {
		isAlice := i%2 == 0
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := Working(context.Background(), rt.Session(), func(context.Context) (string, error) {
				<-release
				if isAlice {
					aliceBuilds.Add(1)
					return "alice", nil
				}
				bobBuilds.Add(1)
				return "bob", nil
			})
			if want := map[bool]string{true: "alice", false: "bob"}[isAlice]; err != nil || v != want {
				errs <- fmt.Errorf("got %q, %v; want %q", v, err, want)
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if aliceBuilds.Load() != 1 || bobBuilds.Load() != 1 {
		t.Fatalf("builds alice=%d bob=%d, want one each (single-flight per owner)", aliceBuilds.Load(), bobBuilds.Load())
	}
}

// TestWorkingErrorNotCached: a failed rebuild is not cached, so the next turn retries.
func TestWorkingErrorNotCached(t *testing.T) {
	calls := 0
	build := func(context.Context) (int, error) {
		calls++
		if calls == 1 {
			return 0, fmt.Errorf("transient")
		}
		return 7, nil
	}
	b := newSessionBroker(t)
	es := uniq("err-A")
	rt := b.load(t, "err-r1", alice, es, es)
	if _, err := Working(context.Background(), rt.Session(), build); err == nil {
		t.Fatal("turn 1 should surface the rebuild error")
	}
	v, err := Working(context.Background(), rt.Session(), build)
	if err != nil || v != 7 {
		t.Fatalf("turn 2 = %v, %v — a failed rebuild must not be cached", v, err)
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want 2", calls)
	}
}

// TestSessionStoreSingleFlight: concurrent turns of one session share one rebuild.
func TestSessionStoreSingleFlight(t *testing.T) {
	store := newSessionStore(8)
	var builds int32
	release := make(chan struct{})
	build := func(context.Context) (any, error) {
		atomic.AddInt32(&builds, 1)
		<-release // hold the build open so all callers pile onto it
		return "X", nil
	}

	const n = 10
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, _, _ = store.load(context.Background(), "k", build) }()
	}
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := atomic.LoadInt32(&builds); got != 1 {
		t.Fatalf("builds = %d, want 1 (single-flight)", got)
	}
}

// TestSessionStoreEviction: past the cap, the least-recently-used session is evicted.
func TestSessionStoreEviction(t *testing.T) {
	store := newSessionStore(2)
	build := func(k string) func(context.Context) (any, error) {
		return func(context.Context) (any, error) { return k, nil }
	}
	store.load(context.Background(), "a", build("a"))
	store.load(context.Background(), "b", build("b"))
	store.load(context.Background(), "c", build("c")) // evicts LRU "a"

	if _, ok := store.m["a"]; ok {
		t.Error("a should have been evicted")
	}
	if _, ok := store.m["b"]; !ok {
		t.Error("b should remain")
	}
	if _, ok := store.m["c"]; !ok {
		t.Error("c should remain")
	}
}
