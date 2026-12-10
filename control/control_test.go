package control

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// fakeAsync is an AsyncLauncher whose Await blocks until the deadline, so
// completion must arrive via the /complete callback. It captures the credential
// the plane pushed, so the test can act as the runtime.
type fakeAsync struct{ dispatched chan aei.Credential }

func (f *fakeAsync) Launch(ctx context.Context, spec aei.RunSpec, cred aei.Credential) (aei.Handle, error) {
	h, _ := f.Dispatch(ctx, spec, cred)
	r, _ := f.Await(ctx, h)
	return h, r.Err
}
func (f *fakeAsync) Dispatch(_ context.Context, spec aei.RunSpec, cred aei.Credential) (aei.Handle, error) {
	f.dispatched <- cred
	return aei.Handle{Provider: "fake", Ref: spec.ID}, nil
}
func (f *fakeAsync) Await(ctx context.Context, _ aei.Handle) (aei.Result, error) {
	<-ctx.Done()
	return aei.Result{Err: ctx.Err()}, nil
}

// fakeWatch is an AsyncLauncher whose Await returns a definite result at once, so
// completion arrives via the watch backstop (no callback).
type fakeWatch struct{ result aei.Result }

func (f *fakeWatch) Launch(ctx context.Context, spec aei.RunSpec, cred aei.Credential) (aei.Handle, error) {
	return aei.Handle{Ref: spec.ID}, f.result.Err
}
func (f *fakeWatch) Dispatch(_ context.Context, spec aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	return aei.Handle{Ref: spec.ID}, nil
}
func (f *fakeWatch) Await(context.Context, aei.Handle) (aei.Result, error) { return f.result, nil }

// fakePull adds the pull-credential capability.
type fakePull struct{ fakeWatch }

func (fakePull) PullsCredential() bool { return true }

type boundPullAsync struct {
	*fakeAsync
	target string
}

func (*boundPullAsync) PullsCredential() bool                { return true }
func (b *boundPullAsync) TicketActorHost(aei.RunSpec) string { return b.target }

func post(t *testing.T, url, bearer string, body any) *http.Response {
	t.Helper()
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	return resp
}

func TestTokenRoundTripTamperExpire(t *testing.T) {
	p := New(Config{Secret: []byte("k")})
	tok := mustToken(t, p, Claims{RunID: "r", Exp: p.now().Add(time.Hour).Unix()})
	if c, ok := p.verifyToken(tok); !ok || c.RunID != "r" {
		t.Fatalf("valid token should verify, got ok=%v", ok)
	}
	if _, ok := p.verifyToken(tok + "x"); ok {
		t.Error("tampered signature must fail")
	}
	expired := mustToken(t, p, Claims{RunID: "r", Exp: p.now().Add(-time.Hour).Unix()})
	if _, ok := p.verifyToken(expired); ok {
		t.Error("expired token must fail")
	}
}

func TestRunCredentialCarriesOrigin(t *testing.T) {
	p := New(Config{Secret: []byte("k")})
	for _, tc := range []struct{ app, namespace string }{
		{"pyfer", "team"},
		{"", "team"}, // declarative AgentRun
	} {
		tok, err := p.mintToken(p.claims(aei.RunSpec{
			ID: "run-1", App: tc.app, AppNamespace: tc.namespace,
			Identity: aei.IdentityRequest{Audience: "pyfer-agent"},
		}))
		if err != nil {
			t.Fatal(err)
		}
		claims, ok := p.verifyToken(tok)
		if !ok || claims.Namespace != tc.namespace || claims.App != tc.app {
			t.Fatalf("credential origin = %+v, want namespace=%q app=%q", claims, tc.namespace, tc.app)
		}
	}
}

// The asymmetric authority: the plane mints with the private key, and a
// verify-only tier holding ONLY the public key verifies the same wire format
// (base64url(json).base64url(ed25519-sig)) without the plane and without a shared
// secret. This is the interop an app's verify-only tier relies on (e.g. gofer's
// web tier, ADR 0002).
func TestEd25519AuthorityPublicVerify(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	auth := NewEd25519Authority(priv)

	tok, err := auth.Mint(Claims{RunID: "r", Subject: "u", Scopes: []string{"signals:read"}, Audience: "gofer-agent", Exp: time.Now().Add(time.Hour).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := auth.Verify(tok); !ok || c.RunID != "r" || c.Audience != "gofer-agent" {
		t.Fatalf("valid token should verify, ok=%v claims=%+v", ok, c)
	}
	// A holder of only the public key verifies the signature independently.
	b, sigPart, _ := strings.Cut(tok, ".")
	sig, _ := base64.RawURLEncoding.DecodeString(sigPart)
	if !ed25519.Verify(pub, []byte(b), sig) {
		t.Fatal("public key must verify the signature")
	}
	if _, ok := auth.Verify(tok + "x"); ok {
		t.Error("tampered token must fail")
	}
	expired, _ := auth.Mint(Claims{RunID: "r", Exp: time.Now().Add(-time.Hour).Unix()})
	if _, ok := auth.Verify(expired); ok {
		t.Error("expired token must fail")
	}
}

// TestAuthorityEndpointPublishesPublicKey verifies the control plane serves its
// Ed25519 verification key at GET /aei/v1alpha1/authority so a verify-only app
// discovers it (feeding the platform nothing), and 404s for a symmetric authority.
func TestAuthorityEndpointPublishesPublicKey(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	srv := httptest.NewServer(New(Config{Authority: NewEd25519Authority(priv)}).Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/aei/v1alpha1/authority")
	if err != nil {
		t.Fatalf("GET /authority: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var body struct {
		Alg       string `json:"alg"`
		PublicKey string `json:"public_key"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	got, _ := base64.StdEncoding.DecodeString(body.PublicKey)
	if body.Alg != "Ed25519" || !bytes.Equal(got, pub) {
		t.Errorf("published key = %q (alg %q), want the authority's public key", body.PublicKey, body.Alg)
	}

	// A symmetric (HMAC) authority has no public half to publish.
	hmacSrv := httptest.NewServer(New(Config{Secret: []byte("k")}).Handler())
	defer hmacSrv.Close()
	r2, err := http.Get(hmacSrv.URL + "/aei/v1alpha1/authority")
	if err != nil {
		t.Fatalf("GET /authority (hmac): %v", err)
	}
	r2.Body.Close()
	if r2.StatusCode != http.StatusNotFound {
		t.Errorf("HMAC authority status = %d, want 404", r2.StatusCode)
	}
}

// stubAuthority is a trivial TokenAuthority (token == "stub.<runID>") that counts
// its calls, so a test can prove the plane mints/verifies through the injected
// authority rather than the HMAC default.
type stubAuthority struct{ minted, verified int }

func (s *stubAuthority) Mint(c Claims) (string, error) { s.minted++; return "stub." + c.RunID, nil }
func (s *stubAuthority) Verify(tok string) (Claims, bool) {
	s.verified++
	if id, ok := strings.CutPrefix(tok, "stub."); ok {
		return Claims{RunID: id, Exp: 1 << 62}, true
	}
	return Claims{}, false
}

// A supplied Config.Authority replaces the HMAC default for both mint and verify
// — the pluggable identity seam (an asymmetric, audience-bound authority plugs in
// the same way).
func TestConfigAuthorityOverridesDefault(t *testing.T) {
	sa := &stubAuthority{}
	p := New(Config{Authority: sa})
	tok := mustToken(t, p, Claims{RunID: "r7"})
	if tok != "stub.r7" {
		t.Fatalf("plane should mint via the injected authority, got %q", tok)
	}
	c, ok := p.verifyToken(tok)
	if !ok || c.RunID != "r7" {
		t.Fatalf("plane should verify via the injected authority, got ok=%v claims=%+v", ok, c)
	}
	if sa.minted == 0 || sa.verified == 0 {
		t.Fatal("injected authority was not used")
	}
	// The HMAC default must reject a stub token, confirming the two are distinct.
	if _, ok := New(Config{Secret: []byte("k")}).verifyToken(tok); ok {
		t.Fatal("the HMAC default must not verify a stub-authority token")
	}
}

// TestRunCompletesViaCallback: the runtime's /complete callback finalizes the run
// (the fast path), ahead of the deadline-bound Await.
func TestRunCompletesViaCallback(t *testing.T) {
	fp := &fakeAsync{dispatched: make(chan aei.Credential, 1)}
	p := New(Config{Secret: []byte("k")})
	srv := httptest.NewServer(p.Handler())
	defer srv.Close()

	resCh := make(chan aei.Result, 1)
	go func() {
		r, _ := p.Run(context.Background(), fp, aei.RunSpec{ID: "run-1", Deadline: 2 * time.Second})
		resCh <- r
	}()

	cred := <-fp.dispatched // the pushed run token
	resp := post(t, srv.URL+"/aei/v1alpha1/complete", cred.Value,
		map[string]any{"run_id": "run-1", "result_ref": "res://1"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("complete status = %d, want 202", resp.StatusCode)
	}

	select {
	case r := <-resCh:
		if r.Err != nil {
			t.Errorf("want success, got %v", r.Err)
		}
		if r.ResultRef != "res://1" {
			t.Errorf("resultRef = %q, want res://1", r.ResultRef)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not return after the callback")
	}
}

// TestRunCompletesViaWatch: with no callback, the provider's Await (the backstop)
// finalizes the run.
func TestRunCompletesViaWatch(t *testing.T) {
	fw := &fakeWatch{result: aei.Result{ResultRef: "watched"}}
	p := New(Config{Secret: []byte("k")})
	r, err := p.Run(context.Background(), fw, aei.RunSpec{ID: "run-2", Deadline: time.Second})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if r.ResultRef != "watched" {
		t.Errorf("resultRef = %q, want watched", r.ResultRef)
	}
}

// TestPullProviderIssuesTicketAndRedeems: a pull provider is handed a ticket, and
// redeeming it (single-use) yields a token bound to the same run.
func TestPullProviderIssuesTicketAndRedeems(t *testing.T) {
	p := New(Config{Secret: []byte("k")})
	cred := mustMint(t, p, &fakePull{}, aei.RunSpec{ID: "run-3", Identity: aei.IdentityRequest{Subject: "u1"}})
	if cred.Kind != aei.Ticket {
		t.Fatalf("pull provider must get a ticket, got kind %v", cred.Kind)
	}

	srv := httptest.NewServer(p.Handler())
	defer srv.Close()

	resp := post(t, srv.URL+"/aei/v1alpha1/redeem", "", map[string]string{"ticket": cred.Value})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("redeem status = %d, want 200", resp.StatusCode)
	}
	var out struct {
		Credential string `json:"credential"`
		ExpiresIn  int    `json:"expires_in"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	claims, ok := p.verifyToken(out.Credential)
	if !ok || claims.RunID != "run-3" || claims.Subject != "u1" {
		t.Fatalf("redeemed token claims = %+v ok=%v", claims, ok)
	}

	// Single-use: a second redemption of the same ticket fails.
	resp2 := post(t, srv.URL+"/aei/v1alpha1/redeem", "", map[string]string{"ticket": cred.Value})
	if resp2.StatusCode != http.StatusUnauthorized {
		t.Errorf("second redeem status = %d, want 401 (single-use)", resp2.StatusCode)
	}
}

func TestActorBoundTicketAttestsRunAndActor(t *testing.T) {
	launcher := &boundPullAsync{
		fakeAsync: &fakeAsync{dispatched: make(chan aei.Credential, 1)}, target: "gofer.aei.actors.example",
	}
	p := New(Config{Secret: []byte("k")})
	if _, err := p.Submit(context.Background(), launcher, aei.RunSpec{
		ID: "run-bound", App: "gofer", AppNamespace: "team", Deadline: 2 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}
	var ticket aei.Credential
	select {
	case ticket = <-launcher.dispatched:
	case <-time.After(time.Second):
		t.Fatal("actor-bound ticket was not dispatched")
	}
	if ticket.Kind != aei.Ticket || ticket.Value == "" {
		t.Fatalf("dispatch credential = %+v, want a ticket", ticket)
	}
	srv := httptest.NewServer(p.Handler())
	defer srv.Close()
	resp := post(t, srv.URL+"/aei/v1alpha1/redeem", "", map[string]string{"ticket": ticket.Value})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("redeem status = %d", resp.StatusCode)
	}
	var out struct {
		Credential string `json:"credential"`
		RunID      string `json:"run_id"`
		ActorHost  string `json:"actor_host"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	claims, ok := p.verifyToken(out.Credential)
	if !ok || out.RunID != "run-bound" || out.ActorHost != launcher.target ||
		claims.RunID != out.RunID || claims.ActorHost != out.ActorHost ||
		claims.Namespace != "team" || claims.App != "gofer" {
		t.Fatalf("ticket attestation = %+v, claims = %+v, verified = %v", out, claims, ok)
	}
}

func TestActorBoundTicketNeedsTarget(t *testing.T) {
	p := New(Config{Secret: []byte("k")})
	launcher := &boundPullAsync{fakeAsync: &fakeAsync{dispatched: make(chan aei.Credential, 1)}}
	if _, err := p.mintWithin(context.Background(), launcher, aei.RunSpec{ID: "run-bound"}, "bound", nil); err == nil {
		t.Fatal("actor-bound launcher issued a ticket with no target")
	}
}

// TestCompleteRejectsForeignRun: a runtime cannot complete another run — the body
// run id must match the credential's bound run.
func TestCompleteRejectsForeignRun(t *testing.T) {
	p := New(Config{Secret: []byte("k")})
	cred := mustMint(t, p, &fakeWatch{}, aei.RunSpec{ID: "run-A"})

	srv := httptest.NewServer(p.Handler())
	defer srv.Close()

	done := p.arm("run-A")
	defer p.disarm("run-A")

	resp := post(t, srv.URL+"/aei/v1alpha1/complete", cred.Value, map[string]any{"run_id": "run-B"})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", resp.StatusCode)
	}
	select {
	case <-done:
		t.Fatal("a foreign completion must not fire the run's waiter")
	default:
	}
}

type fakeCreds struct{}

func (fakeCreds) Vend(_ context.Context, _, subject, provider string) (VendedCredential, error) {
	if provider != "github" {
		return VendedCredential{}, ErrNoCredential
	}
	return VendedCredential{Value: "gh-" + subject, ExpiresIn: 300}, nil
}

// TestVendUsesSource: /vend authorizes with the run credential and returns the
// app's downstream credential; an unknown provider is 404.
func TestVendUsesSource(t *testing.T) {
	p := New(Config{Secret: []byte("k"), Credentials: fakeCreds{}})
	cred := mustMint(t, p, &fakeWatch{}, aei.RunSpec{ID: "run-v", Identity: aei.IdentityRequest{Subject: "u1"}})

	srv := httptest.NewServer(p.Handler())
	defer srv.Close()

	resp := post(t, srv.URL+"/aei/v1alpha1/vend", cred.Value, map[string]string{"provider": "github"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("vend status = %d, want 200", resp.StatusCode)
	}
	var out struct {
		Credential string `json:"credential"`
		ExpiresIn  int    `json:"expires_in"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if out.Credential != "gh-u1" || out.ExpiresIn != 300 {
		t.Errorf("vended = %+v, want gh-u1/300", out)
	}

	if resp := post(t, srv.URL+"/aei/v1alpha1/vend", cred.Value, map[string]string{"provider": "gitlab"}); resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown provider status = %d, want 404", resp.StatusCode)
	}
	// Unauthorized without a bearer.
	if resp := post(t, srv.URL+"/aei/v1alpha1/vend", "", map[string]string{"provider": "github"}); resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("no-bearer status = %d, want 401", resp.StatusCode)
	}
}

type claimsAwareSource struct {
	calls, legacyCalls int
	last               Claims
}

func (s *claimsAwareSource) Vend(_ context.Context, _, _, _ string) (VendedCredential, error) {
	s.legacyCalls++
	return VendedCredential{}, nil
}

func (s *claimsAwareSource) VendForClaims(_ context.Context, claims Claims, provider string) (VendedCredential, error) {
	s.calls++
	s.last = claims
	if provider != "github" {
		return VendedCredential{}, ErrNoCredential
	}
	return VendedCredential{Value: "authorized", ExpiresIn: 300}, nil
}

type legacyTrackingSource struct{ calls int }

func (s *legacyTrackingSource) Vend(_ context.Context, _, _, _ string) (VendedCredential, error) {
	s.calls++
	return VendedCredential{Value: "legacy", ExpiresIn: 300}, nil
}

func TestTenantVendRequiresClaimsAwareSource(t *testing.T) {
	source := &claimsAwareSource{}
	p := New(Config{Secret: []byte("k"), Credentials: source})
	srv := httptest.NewServer(p.Handler())
	defer srv.Close()
	vendStatus := func(baseURL, token string) int {
		resp := post(t, baseURL+"/aei/v1alpha1/vend", token, map[string]string{"provider": "github"})
		defer resp.Body.Close()
		return resp.StatusCode
	}

	lifecycle := mustMint(t, p, &fakeWatch{}, aei.RunSpec{ID: "lifecycle", AppNamespace: "team", App: "hello"})
	if status := vendStatus(srv.URL, lifecycle.Value); status != http.StatusForbidden || source.calls != 0 || source.legacyCalls != 0 {
		t.Fatalf("lifecycle token reached vending source: status=%d, calls=%d/%d", status, source.calls, source.legacyCalls)
	}
	completed := post(t, srv.URL+"/aei/v1alpha1/complete", lifecycle.Value, map[string]string{"run_id": "lifecycle"})
	defer completed.Body.Close()
	if completed.StatusCode != http.StatusAccepted || source.calls != 0 || source.legacyCalls != 0 {
		t.Fatalf("lifecycle completion = %d, source calls=%d/%d; want 202 without vending", completed.StatusCode, source.calls, source.legacyCalls)
	}

	spec := aei.RunSpec{
		ID: "workload", AppNamespace: "team", App: "hello",
		Identity: aei.IdentityRequest{Audience: "hello-agent", Scopes: []string{"model:invoke"}},
	}
	workload := mustMint(t, p, &fakeWatch{}, spec)
	if status := vendStatus(srv.URL, workload.Value); status != http.StatusOK {
		t.Fatalf("granted workload vend = %d, want 200", status)
	}
	if source.calls != 1 || source.legacyCalls != 0 || source.last.Namespace != "team" || source.last.App != "hello" ||
		source.last.Audience != "hello-agent" || len(source.last.Scopes) != 1 || source.last.Scopes[0] != "model:invoke" || source.last.Subject != "" {
		t.Fatalf("source did not receive verified workload claims: calls=%d/%d, claims=%+v", source.calls, source.legacyCalls, source.last)
	}

	legacy := &legacyTrackingSource{}
	legacyPlane := New(Config{Secret: []byte("k"), Credentials: legacy})
	legacyServer := httptest.NewServer(legacyPlane.Handler())
	defer legacyServer.Close()
	legacyToken := mustMint(t, legacyPlane, &fakeWatch{}, spec)
	if status := vendStatus(legacyServer.URL, legacyToken.Value); status != http.StatusForbidden || legacy.calls != 0 {
		t.Fatalf("legacy source accepted tenant token: status=%d, calls=%d", status, legacy.calls)
	}
	legacyDirect := mustMint(t, legacyPlane, &fakeWatch{}, aei.RunSpec{ID: "direct", Identity: aei.IdentityRequest{Subject: "user:1"}})
	if status := vendStatus(legacyServer.URL, legacyDirect.Value); status != http.StatusOK || legacy.calls != 1 {
		t.Fatalf("legacy direct vending broke: status=%d, calls=%d", status, legacy.calls)
	}
}

// TestCallbackFinalizesOnAnotherReplica exercises the HA seam: two planes share one
// Store (as replicas behind a Service would), a run is dispatched on one, and the
// runtime's /complete callback lands on the OTHER. The outcome is still recorded
// durably, so the dispatching replica's Status observes the terminal state — the
// property that lets the control plane run replicas > 1.
func TestCallbackFinalizesOnAnotherReplica(t *testing.T) {
	shared := newMemStore()
	secret := []byte("shared-secret")
	dispatcher := New(Config{Secret: secret, Store: shared})
	receiver := New(Config{Secret: secret, Store: shared})

	// The callback is delivered to the receiver replica, not the dispatcher.
	srv := httptest.NewServer(receiver.Handler())
	defer srv.Close()

	fa := &fakeAsync{dispatched: make(chan aei.Credential, 1)}
	runID, err := dispatcher.Submit(context.Background(), fa, aei.RunSpec{ID: "run-ha", Deadline: 2 * time.Second})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	cred := <-fa.dispatched // the pushed run credential (minted with the shared secret)

	resp := post(t, srv.URL+"/aei/v1alpha1/complete", cred.Value,
		map[string]any{"run_id": runID, "result_ref": "res://ha"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("callback status = %d, want 202", resp.StatusCode)
	}
	resp.Body.Close()

	st, ok := dispatcher.Status(runID)
	if !ok || st.Phase != phaseSucceeded || st.ResultRef != "res://ha" {
		t.Fatalf("dispatcher Status = %+v (ok=%v), want Succeeded res://ha", st, ok)
	}
}

// TestMemStoreSemantics pins the two guarantees a shared Store must also keep: a
// ticket redeems at most once, and the first terminal outcome wins (R4).
func TestMemStoreSemantics(t *testing.T) {
	s := newMemStore()
	now := time.Unix(1000, 0)

	s.PutTicket("t1", Claims{RunID: "r1"}, now.Add(time.Minute))
	if _, ok := s.RedeemTicket("t1", now); !ok {
		t.Fatal("first redeem should succeed")
	}
	if _, ok := s.RedeemTicket("t1", now); ok {
		t.Fatal("second redeem must fail (single-use)")
	}
	if _, ok := s.RedeemTicket("unknown", now); ok {
		t.Fatal("unknown ticket must fail")
	}
	s.PutTicket("t2", Claims{RunID: "r2"}, now.Add(-time.Second)) // already expired
	if _, ok := s.RedeemTicket("t2", now); ok {
		t.Fatal("expired ticket must fail")
	}

	s.SetRunning("r1")
	if !s.FinishRun("r1", RunState{Phase: phaseSucceeded, ResultRef: "ok"}) {
		t.Fatal("first FinishRun should write")
	}
	if s.FinishRun("r1", RunState{Phase: phaseFailed, Err: "late"}) {
		t.Fatal("second FinishRun must be ignored (first terminal wins)")
	}
	s.SetRunning("r1") // must not revert a terminal run
	if st, _ := s.Run("r1"); st.Phase != phaseSucceeded || st.ResultRef != "ok" {
		t.Fatalf("run r1 = %+v, want Succeeded ok", st)
	}
}

// TestRedeemAttestsSessionOwner: /redeem attests the run's session and a scope
// bound to its verified owner and effective authority, so principals reusing one
// session key — or one owner running with different audience or scopes — are told
// apart. A run with no verified owner gets no scope; a session-less run, neither.
func TestRedeemAttestsSessionOwner(t *testing.T) {
	p := New(Config{Secret: []byte("k")})
	srv := httptest.NewServer(p.Handler())
	defer srv.Close()

	redeem := func(spec aei.RunSpec) map[string]any {
		t.Helper()
		cred := mustMint(t, p, &fakePull{}, spec)
		resp := post(t, srv.URL+"/aei/v1alpha1/redeem", "", map[string]string{"ticket": cred.Value})
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("redeem status = %d", resp.StatusCode)
		}
		out := map[string]any{}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	spec := func(id, ns, app, sub, session string, scopes ...string) aei.RunSpec {
		return aei.RunSpec{ID: id, AppNamespace: ns, App: app, Session: session,
			Identity: aei.IdentityRequest{Subject: sub, Audience: "aud", Scopes: scopes}}
	}

	alice1 := redeem(spec("r1", "team-a", "gofer", "alice", "thread", "repo:read", "signals:read"))
	alice2 := redeem(spec("r2", "team-a", "gofer", "alice", "thread", "signals:read", "repo:read", "repo:read"))
	want := aei.WorkingSetScope("team-a", "gofer", "alice", "aud", []string{"repo:read", "signals:read"}, "thread")
	if alice1["session"] != "thread" || alice1["session_scope"] != want || alice2["session_scope"] != want {
		t.Fatalf("attestation = %v / %v, want session thread scope %q (scope order and duplicates ignored)", alice1, alice2, want)
	}
	lessAuthority := spec("r3", "team-a", "gofer", "alice", "thread", "signals:read")
	otherAudience := spec("r4", "team-a", "gofer", "alice", "thread", "repo:read", "signals:read")
	otherAudience.Identity.Audience = "other-aud"
	for name, other := range map[string]aei.RunSpec{
		"subject":   spec("r5", "team-a", "gofer", "bob", "thread", "repo:read", "signals:read"),
		"app":       spec("r6", "team-a", "scout", "alice", "thread", "repo:read", "signals:read"),
		"namespace": spec("r7", "team-b", "gofer", "alice", "thread", "repo:read", "signals:read"),
		"scopes":    lessAuthority,
		"audience":  otherAudience,
	} {
		if got := redeem(other)["session_scope"]; got == want || got == nil {
			t.Errorf("a different %s reusing the session got scope %v", name, got)
		}
	}
	none := redeem(spec("r8", "team-a", "gofer", "alice", ""))
	if _, ok := none["session"]; ok {
		t.Errorf("session-less run attested a session: %v", none)
	}
	if _, ok := none["session_scope"]; ok {
		t.Errorf("session-less run attested a scope: %v", none)
	}
	ownerless := redeem(spec("r9", "", "", "", "thread"))
	if _, ok := ownerless["session_scope"]; ok || ownerless["session"] != "thread" {
		t.Errorf("a run with no verified owner must get no shared scope: %v", ownerless)
	}

	// The session is bound into the run credential too.
	cred := mustMint(t, p, &fakePull{}, spec("r10", "team-a", "gofer", "alice", "thread", "repo:read", "signals:read"))
	tok, _, ok, err := p.redeem(context.Background(), cred.Value)
	if !ok || err != nil {
		t.Fatalf("redeem: ok=%v err=%v", ok, err)
	}
	if c, ok := p.verifyToken(tok); !ok || c.Session != "thread" || c.WorkingSetScope() != want {
		t.Fatalf("credential claims = %+v (verified %v), want session bound", c, ok)
	}
}

// TestPlaneRejectsOversizedSession: both run entry points refuse a session too
// large for the credential and /redeem budgets, before minting anything.
func TestPlaneRejectsOversizedSession(t *testing.T) {
	p := New(Config{Secret: []byte("k")})
	long := aei.RunSpec{Session: strings.Repeat("s", aei.MaxSessionLength+1), Deadline: time.Second}
	l := &fakeAsync{dispatched: make(chan aei.Credential, 1)}
	if _, err := p.Submit(context.Background(), l, long); err == nil {
		t.Fatal("Submit accepted an oversized session")
	}
	if res, err := p.Run(context.Background(), l, long); err == nil || res.Err == nil {
		t.Fatalf("Run accepted an oversized session (result %+v, err %v); the refusal must be the run's outcome", res, err)
	}
	select {
	case <-l.dispatched:
		t.Fatal("an oversized session reached the provider")
	default:
	}
	ok := long
	ok.Session = strings.Repeat("s", aei.MaxSessionLength)
	if _, err := p.Submit(context.Background(), l, ok); err != nil {
		t.Fatalf("Submit refused a maximum-length session: %v", err)
	}
}
