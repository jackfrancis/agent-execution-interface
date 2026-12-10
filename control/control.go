// Package control is the AEI reference control plane: the platform side of the
// three contracts, so an application (or a CRD controller) gets "everything within
// AEI's scope" without reimplementing it. It:
//
//   - mints a per-run, scope-limited, short-TTL credential and hands it to the
//     provider — a pushed token, or a single-use ticket for a pull provider
//     (Contract 3);
//   - dispatches through any aei.Launcher and drives completion by racing the
//     runtime's /complete callback against the provider's Await and the deadline
//     (Contract 1, the Completion section);
//   - serves the runtime ABI routes /complete, /redeem, /vend (Contract 2, the
//     platform side of docs/runtime-abi.md).
//
// It imports only the aei core and the standard library — no provider, no
// client-go — so an app that embeds it stays lightweight (design tenet #5).
//
// This is reference-grade by default: in-memory ticket and waiter stores, a
// single process, and a symmetric HMAC token. Identity is a seam — supply
// Config.Authority to mint/verify with an asymmetric, audience-bound credential
// (Ed25519, a SPIFFE/SVID issuer, a transaction-token service); a production
// profile also hardens the stores and mints against SPIFFE/SPIRE (roadmap
// Phase 6). The seam does not change.
package control

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"os"
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// CredentialSource vends a downstream provider credential for a run, serving
// POST /vend. The application implements it; the control plane handles the HTTP,
// the run-scoped authorization, and the "no standing secret on the runtime"
// guarantee. Returning ErrNoCredential signals an unconfigured provider (404).
type CredentialSource interface {
	Vend(ctx context.Context, runID, subject, provider string) (VendedCredential, error)
}

// ClaimsCredentialSource authorizes vending with the verified run identity.
// A run with either RunSpec.App or AppNamespace set is a tenant run, even when
// a direct caller sets those fields only for attribution. Such runs require this
// interface and a nonempty audience; legacy Vend remains available without an
// app or namespace origin.
type ClaimsCredentialSource interface {
	CredentialSource
	VendForClaims(ctx context.Context, claims Claims, provider string) (VendedCredential, error)
}

// VendedCredential is a short-lived downstream credential returned by a
// CredentialSource.
type VendedCredential struct {
	Value     string
	ExpiresIn int // seconds
}

// ErrNoCredential is returned by a CredentialSource when it has no credential for
// the requested provider (surfaced to the runtime as 404).
var ErrNoCredential = errors.New("control: no credential for provider")

// TokenAuthority mints and verifies the claims of a run credential. It is the
// pluggable identity seam — the mint/verify analog of CredentialSource for /vend
// (docs/design.md, Contract 3). The reference implementation is a symmetric HMAC
// token; a platform can supply an asymmetric, audience-bound authority (Ed25519,
// a SPIFFE/SVID issuer, a transaction-token service) so the sole-minter tier holds
// a private key and a verify-only tier holds only the public half — without
// changing the plane. Set it via Config.Authority; unset uses the built-in HMAC
// default, so existing callers are unaffected.
type TokenAuthority interface {
	// Mint returns a signed credential encoding claims.
	Mint(Claims) (string, error)
	// Verify checks a credential and returns its claims, or false if it is
	// invalid, tampered, or expired.
	Verify(token string) (Claims, bool)
}

// PublicKeyAuthority is an optional capability a TokenAuthority implements when it
// has a public verification half worth publishing (an asymmetric authority such as
// Ed25519). The control plane serves it at GET /aei/v1alpha1/authority so a
// verify-only app discovers the key and verifies minted run credentials itself —
// no shared secret, no minting capability. A symmetric (HMAC) authority does not
// implement it, so the endpoint 404s.
type PublicKeyAuthority interface {
	// PublicKey returns the raw public verification key (Ed25519: 32 bytes).
	PublicKey() []byte
}

// Observer records a run's terminal outcome for metrics. It is the pluggable
// observability seam — the metrics analog of CredentialSource (/vend) and
// TokenAuthority (mint/verify). The control plane calls ObserveRun exactly once
// per run on the data-plane (Submit) path, with a RunObservation. The reference
// default is a no-op; a platform supplies a Prometheus implementation (exposed at
// /metrics) without changing the plane. Implementations MUST be safe for
// concurrent use.
type Observer interface {
	ObserveRun(RunObservation)
}

// RunObservation is one run's terminal outcome as the control plane saw it.
type RunObservation struct {
	TaskRef string // the app's task, e.g. "github-converse"; may be empty
	Phase   string // terminal phase: "Succeeded" or "Failed"
	// Provider is the provider that placed the run, from its Handle (e.g. "k8s-job"),
	// or else the one the caller named with WithProvider. Empty when neither did.
	Provider string
	// Duration is the run's wall-clock as the controller measured it: from the start
	// of dispatch to the terminal signal (the runtime's callback, the provider's
	// watch, or the deadline). It is set for every run, including one the runtime
	// never reported on.
	Duration time.Duration
	// Timing is the breakdown the terminal signal carried: the runtime's /complete
	// report or the provider's Await. It is the zero value when the run ended without
	// one, e.g. at the deadline.
	Timing aei.Timing

	// QueueWait is how long the run waited in the plane's queue for a create slot
	// (MaxConcurrentCreates), from admission to the slot. Every submitted run is
	// queued from admission, so QueueMeasured is always true on the Submit path; a
	// run that ended while still queued (its deadline passed first) waited its
	// whole Duration.
	QueueWait     time.Duration
	QueueMeasured bool
	// DispatchLatency is how long an async provider's create took, from getting the
	// create slot until Dispatch returned: minting the run credential plus the
	// provider's Dispatch, successful or not. DispatchMeasured is false when the
	// run never reached Dispatch or Dispatch had not returned when the run ended
	// (the stage times are frozen when the run's outcome is decided), and always
	// for a plain provider, whose blocking Launch is the whole run.
	DispatchLatency  time.Duration
	DispatchMeasured bool
}

// nopObserver is the default Observer: it records nothing, so an unconfigured
// plane (the reference profile) emits no metrics.
type nopObserver struct{}

func (nopObserver) ObserveRun(RunObservation) {}

// Config configures a control plane.
type Config struct {
	// Secret is the HMAC key for the default (reference-grade) TokenAuthority. It
	// is ignored when Authority is set.
	Secret []byte
	// Authority mints and verifies run credentials. Optional: nil uses a built-in
	// HMAC authority keyed by Secret. Supply one to replace the reference token
	// with an asymmetric, audience-bound credential (the mint/verify seam).
	Authority TokenAuthority
	// Credentials serves POST /vend. Runs with App or AppNamespace set require a
	// ClaimsCredentialSource so it can authorize origin, audience, scopes and subject.
	Credentials CredentialSource
	TokenTTL    time.Duration // run credential lifetime; default 15m
	TicketTTL   time.Duration // redemption ticket lifetime; default 5m
	// Logger records run outcomes: a failed run is logged at Warn. Optional — nil
	// uses slog.Default(), so a dispatch failure is never silent even unconfigured
	// (the data-plane path keeps no per-run object, only GET /runs/{id}).
	Logger *slog.Logger
	// Store holds the plane's persistable state — redemption tickets and run status.
	// Optional: nil uses an in-memory, single-process store (reference-grade). Supply
	// a shared implementation to run the control plane with replicas > 1 (the HA
	// seam; roadmap Phase 7).
	Store Store
	// Observer records each run's terminal outcome for metrics: its taskRef, terminal
	// phase, provider, measured duration, and timing breakdown (the metrics seam, the /metrics analog of
	// CredentialSource for /vend). Optional: nil records nothing (reference-grade). A
	// platform supplies a Prometheus implementation and serves it at /metrics, without
	// changing the plane.
	Observer Observer
	// DefaultDeadline is the wall-clock budget applied to a run whose spec carries
	// no Deadline (zero or negative). Optional: zero uses 15m. Every run gets a
	// deadline, so a dispatch without a timeout still ends.
	DefaultDeadline time.Duration
	// MaxDeadline caps a run's Deadline: a longer one is reduced to it. Optional:
	// zero uses 1h. A DefaultDeadline above MaxDeadline is reduced to MaxDeadline.
	MaxDeadline time.Duration
	// MaxConcurrentCreates bounds how many provider creates (an async provider's
	// Dispatch, or a plain provider's blocking Launch) run at once, across every
	// provider the plane fronts. Awaiting completion does not hold a slot, so it
	// bounds the create burst, not the number of runs in flight. Optional: <= 0
	// uses DefaultMaxConcurrentCreates.
	MaxConcurrentCreates int
	// MaxQueued bounds how many submitted runs may wait for a create slot. A Submit
	// beyond it is refused at once with ErrOverloaded, so a burst gets a predictable
	// answer instead of an unbounded queue. Optional: <= 0 uses DefaultMaxQueued.
	MaxQueued int
	// CreateTimeout bounds how long one provider create may hold a create slot, so
	// a provider that hangs (e.g. retrying an unavailable substrate) cannot stall
	// dispatch for every other provider. It covers minting the run credential and
	// an async provider's Dispatch, which is cancelled at the timeout; the run then
	// fails. A plain provider's blocking Launch is the whole run, so it holds its
	// slot until it returns, bounded by the run deadline. Optional: <= 0 uses
	// DefaultCreateTimeout.
	CreateTimeout time.Duration
}

// Deadline defaults (Config.DefaultDeadline, Config.MaxDeadline).
const (
	defaultRunDeadline = 15 * time.Minute
	defaultMaxDeadline = time.Hour
)

// ErrDeadlineExceeded is the error a run records when the control plane ends it
// at its deadline because neither the runtime's callback nor the provider
// reported a terminal outcome in time (errors.Is matches the recorded error).
var ErrDeadlineExceeded = errors.New("control: run deadline exceeded")

// Dispatch bounds, matching ZZ's orchestrator (two dispatch workers, a 128-deep
// enqueue buffer).
const (
	DefaultMaxConcurrentCreates = 2
	DefaultMaxQueued            = 128
	DefaultCreateTimeout        = 2 * time.Minute
)

// ErrOverloaded is returned by Submit when MaxQueued runs are already waiting for a
// create slot (on either path). Nothing about the run is recorded; the caller may
// retry later. The dispatch API maps it to 429 Too Many Requests with Retry-After.
var ErrOverloaded = errors.New("control: dispatch queue full")

// Run phases: a submitted run is phaseRunning until a terminal signal — the runtime
// callback, the provider watch, or the deadline — resolves it.
const (
	phaseRunning   = "Running"
	phaseSucceeded = "Succeeded"
	phaseFailed    = "Failed"
)

// Plane is a running control plane. Construct it with New; serve Handler() and
// dispatch with Run.
type Plane struct {
	auth      TokenAuthority
	creds     CredentialSource
	tokenTTL  time.Duration
	ticketTTL time.Duration
	now       func() time.Time
	log       *slog.Logger
	store     Store    // persistable state (tickets + run status); the HA seam
	obs       Observer // run-outcome metrics sink; the observability seam

	// creates holds one token per provider create in progress (cap
	// MaxConcurrentCreates); admit holds one per run, on either path, that has not
	// finished its create (cap MaxConcurrentCreates+MaxQueued), so it bounds the
	// queue. createTimeout bounds how long one create holds its slot.
	creates       chan struct{}
	admit         chan struct{}
	createTimeout time.Duration
	// Permits for credential calls in flight, one pool per backend, each counting
	// calls a run abandoned at its create timeout until they return (cap
	// 2*MaxConcurrentCreates, leaving room for the next creates beside calls stuck
	// in a slow backend).
	providerPools map[poolKey]*permitPool // per provider: PullsCredential and in-flight Dispatch (guarded by mu)
	ticketCalls   chan struct{}           // Store.PutTicket (pull credential)
	tokenCalls    chan struct{}           // TokenAuthority.Mint (pushed credential)
	// Store calls have three pools, so the run watch's polls, which a slow Store
	// can strand, never take the capacity a terminal write, or the read of the
	// outcome that beat it, needs; and a read-back never holds write capacity.
	storeReads     chan struct{} // Store.Run for the run watch
	storeWrites    chan struct{} // Store.FinishRun for terminal writes
	storeReadBacks chan struct{} // Store.Run for the outcome a losing terminal write lost to

	defaultDeadline time.Duration // applied to a run with no Deadline
	maxDeadline     time.Duration // cap on a run's Deadline

	mu      sync.Mutex
	waiters map[string]chan aei.Result // runID -> completion channel (same-replica wake)
}

// New builds a control plane from cfg, applying defaults.
func New(cfg Config) *Plane {
	now := time.Now
	auth := cfg.Authority
	if auth == nil {
		// Reference-grade default: a symmetric HMAC token keyed by cfg.Secret.
		auth = hmacAuthority{secret: cfg.Secret, now: now}
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	store := cfg.Store
	if store == nil {
		store = newMemStore() // reference-grade: in-memory, single process
	}
	obs := cfg.Observer
	if obs == nil {
		obs = nopObserver{} // reference-grade: record nothing
	}
	creates, queued := cfg.MaxConcurrentCreates, cfg.MaxQueued
	if creates <= 0 {
		creates = DefaultMaxConcurrentCreates
	}
	if queued <= 0 {
		queued = DefaultMaxQueued
	}
	maxDeadline := orDur(cfg.MaxDeadline, defaultMaxDeadline)
	defaultDeadline := min(orDur(cfg.DefaultDeadline, defaultRunDeadline), maxDeadline)
	return &Plane{
		auth:           auth,
		creds:          cfg.Credentials,
		tokenTTL:       orDur(cfg.TokenTTL, 15*time.Minute),
		ticketTTL:      orDur(cfg.TicketTTL, 5*time.Minute),
		now:            now,
		log:            log,
		store:          store,
		obs:            obs,
		creates:        make(chan struct{}, creates),
		admit:          make(chan struct{}, creates+queued),
		createTimeout:  orDur(cfg.CreateTimeout, DefaultCreateTimeout),
		providerPools:  map[poolKey]*permitPool{},
		ticketCalls:    make(chan struct{}, 2*creates),
		tokenCalls:     make(chan struct{}, 2*creates),
		storeReads:     make(chan struct{}, 2*creates),
		storeWrites:    make(chan struct{}, 2*creates),
		storeReadBacks: make(chan struct{}, 2*creates),
		waiters:        map[string]chan aei.Result{},

		defaultDeadline: defaultDeadline,
		maxDeadline:     maxDeadline,
	}
}

// applyDeadline sets spec's Deadline to its effective value and DeadlineAt to the
// absolute cutoff the plane enforces, measured from now — before the credential is
// minted and the provider is called, so minting and provisioning time are spent
// from the budget, and the runtime's AEI_DEADLINE is the instant the plane ends
// the run.
func (p *Plane) applyDeadline(spec aei.RunSpec) aei.RunSpec {
	spec.Deadline = p.effectiveDeadline(spec)
	spec.DeadlineAt = time.Now().Add(spec.Deadline)
	return spec
}

// ownSpec returns spec with its own copies of the caller-owned slice and maps.
// Minting and the provider run after Submit returns (and can outlive a timed-out
// Run), so they must not read a slice or map the caller may reuse for its next
// run.
func ownSpec(spec aei.RunSpec) aei.RunSpec {
	spec.Identity.Scopes = slices.Clone(spec.Identity.Scopes)
	spec.Parameters = maps.Clone(spec.Parameters)
	spec.Metadata = maps.Clone(spec.Metadata)
	return spec
}

// DeadlineFromSeconds converts a caller's timeoutSeconds to a run Deadline without
// overflowing time.Duration: a value too large to represent saturates (and is then
// reduced to the plane's maximum), and zero or a negative value is 0 (the plane's
// default). The dispatch API and the AgentRun controller both convert through it.
func DeadlineFromSeconds(n int64) time.Duration {
	switch {
	case n <= 0:
		return 0
	case n > int64(math.MaxInt64/time.Second):
		return time.Duration(math.MaxInt64)
	default:
		return time.Duration(n) * time.Second
	}
}

// effectiveDeadline returns the deadline a run is held to: the plane default when
// the caller set none, the plane maximum when the caller asked for more, and the
// caller's value otherwise.
func (p *Plane) effectiveDeadline(spec aei.RunSpec) time.Duration {
	switch d := spec.Deadline; {
	case d <= 0:
		return p.defaultDeadline
	case d > p.maxDeadline:
		p.log.Info("run deadline reduced to the maximum", "run_id", spec.ID,
			"requested", d.String(), "max", p.maxDeadline.String())
		return p.maxDeadline
	default:
		return d
	}
}

// Run dispatches spec through launcher and returns its terminal Result. It mints
// the run credential, dispatches, and races the runtime's /complete callback
// against the provider's Await and the run deadline — the first terminal signal
// wins (docs/design.md, Completion). A missing spec.ID is generated. Taking the
// launcher per call (rather than binding one) lets a single plane — one broker,
// one completion registry, one ABI server — front many providers, which is what
// the CRD controller needs (a provider per AgentProviderClass).
//
// Run shares the plane's create bound and queue with Submit, but where Submit is
// refused at the queue limit Run waits for room, bounded by ctx and the deadline.
// A provider panic or watch error comes back as a failed Result; the error is
// non-nil only when the run could not be dispatched.
func (p *Plane) Run(ctx context.Context, launcher aei.Launcher, spec aei.RunSpec) (aei.Result, error) {
	return p.RunWithOptions(ctx, launcher, spec)
}

// RunWithOptions is Run with the options Submit takes; WithProviderClass gives
// the provider's per-provider bounds a stable identity. The AgentRun reconciler
// uses it.
func (p *Plane) RunWithOptions(ctx context.Context, launcher aei.Launcher, spec aei.RunSpec, opts ...SubmitOption) (res aei.Result, err error) {
	if launcher == nil {
		return aei.Result{}, errors.New("control: no launcher")
	}
	// A refused run is a failed run: the outcome carries the refusal too, so a
	// caller that reads only the Result (the AgentRun reconciler) records Failed.
	if err := aei.ValidateSession(spec.Session); err != nil {
		err = fmt.Errorf("control: %w", err)
		return aei.Result{Err: err}, err
	}
	if spec.ID == "" {
		spec.ID = randID()
	}
	var o submitOptions
	for _, opt := range opts {
		opt(&o)
	}
	// The caller (the AgentRun reconciler) runs this on its own goroutine, so a
	// panic that escapes here would end the controller. Provider calls are guarded
	// individually in race; this is the backstop for anything else.
	release := func() {}
	defer func() {
		if rec := recover(); rec != nil {
			release()
			res = aei.Result{Err: p.panicked(spec.ID, "run", rec)}
			err = res.Err
		}
	}()

	spec = p.applyDeadline(ownSpec(spec))
	callerCtx := ctx // bounds the commit below; the run's own deadline does not
	ctx, cancel := withRunDeadline(ctx, spec)
	defer cancel()
	spec = withContextCutoff(ctx, spec) // a caller deadline sooner than the run's wins

	// Run takes an admission slot like Submit, so a run here waiting for or holding
	// a create slot counts against the queue Submit enforces. It waits for the slot
	// rather than being refused: the CRD path has no caller to answer 429 to.
	select {
	case p.admit <- struct{}{}:
	case <-ctx.Done():
		err := fmt.Errorf("control: no dispatch slot before the deadline: %w", context.Cause(ctx))
		return aei.Result{Err: err}, err
	}
	release = sync.OnceFunc(func() { <-p.admit })

	done := p.arm(spec.ID)
	defer p.disarm(spec.ID)

	// race releases admission when the create gives its slot back, which for a
	// blocking Launch can be after Run returns.
	res, _, err = p.race(ctx, launcher, spec, done, release, providerKey(launcher, o.class), nil, o.startCheck)
	// Commit through the Store, first writer wins, and report what it holds, so
	// Run and GET /runs/{id} agree: an outcome a peer replica recorded first (a
	// /complete, or a /redeem that failed to mint) is this run's outcome, even
	// when it landed after the last watch poll or while the provider was
	// succeeding. When the Store holds this run's own outcome — this commit won,
	// or this replica's /redeem recorded the same failure first — res keeps its
	// original error value, so errors.Is still matches (ErrDeadlineExceeded, or
	// the credential issuer's error).
	if st, won, ok := p.commitRun(callerCtx, spec, res); ok && !won && st != stateOf(res) {
		res = resultOf(st)
		if err != nil {
			err = res.Err // still "not accepted", but with the recorded cause
		}
	}
	return res, err
}

// RunState is the observable state of a submitted run, held in the Store so the
// data-plane status query needs no per-run Kubernetes object
// (docs/dispatch-plane.md). Phase is phaseRunning until a terminal signal — the
// runtime callback, the provider watch, or the deadline — resolves it.
type RunState struct {
	Phase     string // Running | Succeeded | Failed
	Err       string
	ResultRef string
	Timing    aei.Timing
}

// Submit dispatches spec through launcher without blocking and returns the run
// id. Unlike Run it does not wait: the terminal outcome (the runtime's /complete
// callback raced against the provider's Await and the deadline) is recorded into
// the in-memory run store and read back with Status. This is the scalable app
// path — one call per run, no per-run object (docs/dispatch-plane.md).
//
// Submit never blocks on the provider: when MaxQueued runs are already waiting for
// a create slot it returns ErrOverloaded and records nothing. A provider panic or
// watch error is recorded as a Failed run.
func (p *Plane) Submit(_ context.Context, launcher aei.Launcher, spec aei.RunSpec, opts ...SubmitOption) (string, error) {
	if launcher == nil {
		return "", errors.New("control: no launcher")
	}
	// The session rides the run credential and the /redeem answer; refuse one too
	// large for either before anything is minted.
	if err := aei.ValidateSession(spec.Session); err != nil {
		return "", fmt.Errorf("control: %w", err)
	}
	var o submitOptions
	for _, opt := range opts {
		opt(&o)
	}
	// Admission: a run holds an admission slot from here until its provider create
	// returns, so at most MaxConcurrentCreates runs are creating and at most
	// MaxQueued are waiting to, across Submit and Run. Beyond that the submission
	// is refused at once with ErrOverloaded rather than queued without bound (ZZ's
	// non-blocking enqueue).
	select {
	case p.admit <- struct{}{}:
	default:
		return "", ErrOverloaded
	}
	release := sync.OnceFunc(func() { <-p.admit })

	if spec.ID == "" {
		spec.ID = randID()
	}
	// The measured duration starts no later than the deadline's clock, so a run
	// the deadline ends is never recorded as shorter than its deadline.
	start := time.Now()
	// The run is queued from admission, so its clock starts here, before anything
	// (the store write, scheduling the run's goroutine) that could outlast a
	// short deadline.
	clock := &runClock{}
	spec = p.applyDeadline(ownSpec(spec))
	p.store.SetRunning(spec.ID)
	done := p.arm(spec.ID)

	go func() {
		defer p.disarm(spec.ID)
		// Provider calls are guarded in race, which also owns releasing admission;
		// this is the backstop for anything else on this goroutine, which no HTTP
		// server recovers.
		defer func() {
			if rec := recover(); rec != nil {
				release()
				p.finishRun(spec.ID, aei.Result{Err: p.panicked(spec.ID, "run", rec)})
			}
		}()
		// The run outlives the submit request, so it runs on its own context
		// bounded only by the run deadline (the universal backstop).
		ctx, cancel := withRunDeadline(context.Background(), spec)
		defer cancel()
		res, h, _ := p.race(ctx, launcher, spec, done, release, providerKey(launcher, o.class), clock, o.startCheck)
		// The run's times end where its outcome was decided, not after the store
		// write below: freezing the clock here keeps a slow write from stretching
		// the run or its queue wait, and a Dispatch that returns after the
		// deadline won from counting as measured.
		end := time.Now()
		stages := clock.freeze(end)
		if h.Provider == "" {
			h.Provider = o.provider
		}
		// Commit first, then observe what the store holds: a callback that wrote
		// before this run's own outcome is the outcome, and metrics must agree
		// with GET /runs/{id}.
		p.observe(spec, h, p.finishRun(spec.ID, res), start, end, stages)
	}()
	return spec.ID, nil
}

// SubmitOption configures one Submit call.
type SubmitOption func(*submitOptions)

type submitOptions struct {
	provider   string
	class      string
	startCheck func(context.Context) (release func(), err error)
}

// WithProvider names the provider the caller resolved for the run (e.g. the
// provider class's driver, "k8s-job"). It attributes the run's metrics when the
// provider's Handle does not name it — notably when a synchronous Launch has not
// returned yet because the runtime's /complete callback won the race.
func WithProvider(name string) SubmitOption {
	return func(o *submitOptions) { o.provider = name }
}

// WithProviderClass names the provider class (or other stable identity) of the
// configured launcher the run uses. The plane keeps a provider's PullsCredential
// calls in their own bounded pool per class, so a provider stuck there cannot stop
// another's runs. Without it the pool is keyed by the launcher value when that is
// comparable (a pointer, as every in-tree provider is), and otherwise by its Go
// type, which separately configured launchers of that type then share. The same
// per-class bound applies to a provider's Dispatch calls that outlive the create
// timeout.
func WithProviderClass(name string) SubmitOption {
	return func(o *submitOptions) { o.class = name }
}

// WithStartCheck sets a check the run must pass to start. The plane calls it once
// the run holds its create slot — after any wait in the queue — and before it
// mints the run's credential or calls the provider. An error fails the run
// without starting it: no credential is minted and the provider is never called.
// The check shares the run's create budget (CreateTimeout): one that has not
// returned by then fails the run and gives back its create slot, and its result
// is ignored when it does return. Its ctx ends at the budget, which the check
// should honor; until it returns it holds one of its provider's at most twice
// MaxConcurrentCreates start-check permits. A caller uses it to confirm that what the run was
// admitted against (for example its provider class) still holds when the
// workload is about to start, not only when the run was accepted.
func WithStartCheck(check func(ctx context.Context) error) SubmitOption {
	return WithStartLease(func(ctx context.Context) (func(), error) { return nil, check(ctx) })
}

// WithStartLease is WithStartCheck for a check that, when it passes, holds
// something the run's provider calls need (the cached launcher, which must not be
// closed under them) and returns a release for it. The plane calls release once
// every call it made to the provider for the run has returned: after Launch or
// Await returns, or as soon as the run fails before reaching the provider, but
// never before a credential capability call (PullsCredential, TicketActorHost)
// that outlived the create timeout has returned. A check
// whose result arrives after the create budget ended is released at once, since
// the run will not use it. A failed check should return a nil release; one it
// returns anyway is called at once. release may run on any of the run's
// goroutines; a panic in it is recovered and logged. It replaces any start check
// set before it.
func WithStartLease(check func(ctx context.Context) (release func(), err error)) SubmitOption {
	return func(o *submitOptions) { o.startCheck = check }
}

// observe reports a run's terminal outcome to the metrics Observer (the metrics
// seam). It fires once per Submit — the data-plane app path — with the run's
// taskRef, the terminal state the store recorded (whichever signal won the first
// write, so metrics never disagree with Status), the provider from its handle, and
// the times the controller measured: the run from admission (start) to the moment
// its outcome was decided (end), and the stage times frozen then: its wait in the
// queue and its provider create. The default Observer is a no-op, so an
// unconfigured plane records nothing.
func (p *Plane) observe(spec aei.RunSpec, h aei.Handle, st RunState, start, end time.Time, stages runStages) {
	o := RunObservation{
		TaskRef:       spec.TaskRef,
		Phase:         st.Phase,
		Provider:      h.Provider,
		Duration:      end.Sub(start),
		Timing:        st.Timing,
		QueueMeasured: true, // queued from admission
	}
	if stages.slot.IsZero() {
		o.QueueWait = o.Duration // ended while still queued
	} else {
		o.QueueWait = stages.slot.Sub(start)
		if !stages.created.IsZero() {
			o.DispatchLatency, o.DispatchMeasured = stages.created.Sub(stages.slot), true
		}
	}
	p.obs.ObserveRun(o)
}

// runClock records when a submitted run left the plane's queue and when its async
// provider create returned. race writes it from its provider goroutine, possibly
// after race has returned (a Dispatch that outlives the run), so it is guarded,
// and freeze stops it once the run's outcome is decided. A nil clock records
// nothing (Run, which reports no metrics).
type runClock struct {
	mu     sync.Mutex
	frozen bool
	runStages
}

// runStages are the stage times a runClock holds.
type runStages struct {
	slot    time.Time // the create slot was acquired
	created time.Time // an async Dispatch returned
}

// set applies f unless the clock is nil or frozen.
func (c *runClock) set(f func(*runStages)) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.frozen {
		f(&c.runStages)
	}
}

// freeze stops further writes and returns the stage times recorded by cutoff, the
// run's end. A time recorded after cutoff (a write that won the lock between the
// end being sampled and the freeze) is dropped, so the stages never extend past
// the run's duration.
func (c *runClock) freeze(cutoff time.Time) runStages {
	if c == nil {
		return runStages{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozen = true
	st := c.runStages
	if st.slot.After(cutoff) {
		st = runStages{} // still queued at the end; no create either
	} else if st.created.After(cutoff) {
		st.created = time.Time{}
	}
	return st
}

// Status returns the current state of a submitted run, and whether it is known.
func (p *Plane) Status(runID string) (RunState, bool) {
	return p.store.Run(runID)
}

// finishRun records a run's terminal outcome through the store, first-writer-wins
// (R4): the callback and the watch may both fire; whichever wins the race writes the
// terminal state and logs a failure once, and the loser is a no-op. The durable write
// is also what makes the outcome visible when a callback lands on a different replica
// than the one that dispatched (the HA seam). It returns the state the store holds
// afterwards: res when this call won, else the earlier winner.
func (p *Plane) finishRun(runID string, res aei.Result) RunState {
	st, _ := p.commit(runID, res)
	return st
}

// recordTimeout bounds a terminal write that no caller is waiting on: how long
// record waits for a Store write permit and then for the write. It sits inside the
// runtime SDK's 30s request timeout (aeiruntime), so a /redeem that waits for its
// write still answers the runtime.
const recordTimeout = 20 * time.Second

// recorded is what the Store holds for a run after record's write: st, and
// whether this write won. ok is false when the write did not finish within
// recordTimeout, or when this write lost and the winner could not be read back
// in time.
type recorded struct {
	st      RunState
	won, ok bool
}

// record commits res as runID's outcome through the Store (first writer wins) on
// its own goroutine, bounded by recordTimeout, so no caller's cancellation or
// impatience can stop the outcome from being recorded. The write holds a Store
// write permit (a pool the run watch's reads cannot exhaust) for FinishRun alone;
// when it loses, the winner is read back under a read-back permit, a pool of its
// own, so a slow read never holds write capacity and the run watch's polls
// cannot keep Run from learning the outcome that won. The returned channel (buffered) delivers
// the result once the write finishes or the bound ends; a caller may stop
// waiting for it at any time.
func (p *Plane) record(runID string, res aei.Result) <-chan recorded {
	out := make(chan recorded, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), recordTimeout)
		defer cancel()
		// Each worker writes only its own variable, read only once bounded
		// reports that worker finished: a call that completes after the bound
		// writes to storage nothing reads.
		var wrote bool
		if err := p.bounded(ctx, p.storeWrites, nil, runID, "run status commit", func() { wrote = p.finish(runID, res) }); err != nil {
			p.log.Warn("run outcome not yet recorded in the store", "run_id", runID, "error", err.Error())
			out <- recorded{}
			return
		}
		if wrote {
			out <- recorded{st: stateOf(res), won: true, ok: true}
			return
		}
		var (
			winner RunState
			found  bool
		)
		if p.bounded(ctx, p.storeReadBacks, nil, runID, "run status read-back", func() { winner, found = p.winner(runID) }) != nil || !found {
			out <- recorded{} // recorded by its winner; which outcome won is unknown here
			return
		}
		out <- recorded{st: winner, ok: true}
	}()
	return out
}

// stateOf is the RunState the Store records for res.
func stateOf(res aei.Result) RunState {
	st := RunState{Phase: phaseSucceeded, ResultRef: res.ResultRef, Timing: res.Timing}
	if res.Err != nil {
		st.Phase, st.Err = phaseFailed, res.Err.Error()
	}
	return st
}

// commit is finishRun that also reports whether this call's outcome won.
func (p *Plane) commit(runID string, res aei.Result) (RunState, bool) {
	if p.finish(runID, res) {
		return stateOf(res), true
	}
	// A terminal outcome was already recorded; report that one.
	if won, ok := p.winner(runID); ok {
		return won, false
	}
	return stateOf(res), false
}

// finish writes res as runID's terminal outcome (first writer wins) and reports
// whether it wrote, logging a failure it recorded.
func (p *Plane) finish(runID string, res aei.Result) bool {
	if !p.store.FinishRun(runID, stateOf(res)) {
		return false
	}
	if res.Err != nil {
		// Otherwise only visible via GET /runs/{id} (the data-plane path keeps no
		// per-run object), so surface it: a dispatch error — e.g. the substrate or
		// its CRD is missing — reads clearly in the message here.
		p.log.Warn("run failed", "run_id", runID, "error", res.Err.Error())
	}
	return true
}

// winner reads back the terminal outcome recorded for runID, if any.
func (p *Plane) winner(runID string) (RunState, bool) {
	won, ok := p.store.Run(runID)
	return won, ok && won.Phase != phaseRunning
}

// race dispatches spec and returns the first terminal signal: the runtime's
// /complete callback (delivered on done), the provider's result (Await, or Launch
// returning for a provider without the async capability), or the deadline (ctx).
// It is the shared completion core of Run (blocking) and Submit (non-blocking).
// It also returns the provider's Handle, as far as it is known when the race
// ends, so the run can be attributed to its provider. The returned error is
// non-nil only when an async provider's Dispatch did not accept the run: Dispatch
// failed, or ctx ended before Dispatch returned.
//
// The deadline is enforced here, not delegated to the provider: when ctx ends,
// race returns at once with the context's cause (ErrDeadlineExceeded for the run
// deadline), whether or not the provider honors cancellation. A provider call
// that ignores cancellation is left to return on its own; its result goes to a
// buffered channel nobody reads, so it cannot block or overwrite the outcome.
//
// The provider create (Dispatch, or a plain provider's blocking Launch) waits for
// one of the plane's MaxConcurrentCreates slots, bounded by ctx. Once it has a
// slot, race owns the run's admission too: created is called, exactly once, when
// the create gives its slot back, even if the run's outcome arrived first.
// Minting (only after the slot is held, so no credential is spent in the queue)
// and an async Dispatch together get CreateTimeout; provKey selects the provider's
// PullsCredential permits. Every provider call is guarded: a panic becomes a
// failed Result instead of ending the process, and an error from Await fails the
// run instead of being dropped. clock, when non-nil, is stamped when the run gets
// its create slot and when an async Dispatch returns (queue wait and dispatch
// latency metrics).
func (p *Plane) race(ctx context.Context, launcher aei.Launcher, spec aei.RunSpec, done chan aei.Result, created func(), provKey any, clock *runClock, startCheck func(context.Context) (func(), error)) (aei.Result, aei.Handle, error) {
	type outcome struct {
		res         aei.Result
		dispatchErr error
	}
	provider := make(chan outcome, 1)
	// handle holds the provider's Handle once Dispatch or Launch has returned it;
	// a callback can win before a blocking Launch returns, when it is not known.
	var (
		hmu    sync.Mutex
		handle aei.Handle
	)
	setHandle := func(h aei.Handle) { hmu.Lock(); handle = h; hmu.Unlock() }
	getHandle := func() aei.Handle { hmu.Lock(); defer hmu.Unlock(); return handle }
	// accepted closes once the provider has the run: an async provider's Dispatch
	// returned without error, or a plain provider's Launch was entered. A deadline
	// or cancellation that lands first (in the queue, or while the credential is
	// prepared) is reported as a failed dispatch rather than as a run that ended.
	accepted := make(chan struct{})
	async, isAsync := launcher.(aei.AsyncLauncher)
	go func() {
		// Provider calls are guarded where they are made; this is the backstop for
		// anything else on this goroutine (the plane's own credential bookkeeping),
		// which nothing above would recover: the run fails and gives back what it
		// holds instead of ending the controller.
		release := created
		defer func() {
			if rec := recover(); rec != nil {
				release()
				err := p.panicked(spec.ID, "run", rec)
				select {
				case provider <- outcome{res: aei.Result{Err: err}, dispatchErr: err}:
				default:
				}
			}
		}()
		// Wait for a create slot. A run still queued when its deadline passes was
		// never handed to the provider.
		select {
		case p.creates <- struct{}{}:
			now := time.Now()
			clock.set(func(c *runStages) { c.slot = now })
		case <-ctx.Done():
			created()
			err := fmt.Errorf("control: no dispatch slot before the deadline: %w", context.Cause(ctx))
			provider <- outcome{res: aei.Result{Err: err}, dispatchErr: err}
			return
		}
		endCreate := sync.OnceFunc(func() { <-p.creates; created() })
		release = endCreate
		notDispatched := func(err error) {
			provider <- outcome{res: aei.Result{Err: err}, dispatchErr: err}
		}

		// An async provider's in-flight Dispatch calls are bounded per provider,
		// including calls that ignored cancellation and outlived the create
		// timeout (the global slot is given back then, below). Taking a permit
		// does not wait: the global slot is already held, so this run and at most
		// MaxConcurrentCreates-1 others are creating; a pool with no room left
		// means this provider has calls stuck past the timeout, and waiting would
		// let it stall everyone else.
		givePermit := func() {}
		if isAsync {
			permits, donePermits := p.providerPermits("Dispatch", provKey)
			select {
			case permits <- struct{}{}:
				givePermit = sync.OnceFunc(func() { <-permits; donePermits() })
			default:
				donePermits()
				endCreate()
				notDispatched(fmt.Errorf("control: provider has %d creates still in flight past the create timeout; not dispatching more until they return", cap(permits)))
				return
			}
		}
		defer givePermit()

		// One create budget, started now that the slot is held, covers preparing
		// the credential and the provider's Dispatch, so neither a stuck
		// credential backend nor a stuck provider can hold the slot past
		// CreateTimeout.
		createCtx, cancelCreate := context.WithTimeout(ctx, p.createTimeout)
		defer cancelCreate()
		createErr := func(err error) error {
			if errors.Is(createCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
				return fmt.Errorf("control: provider create did not finish within %s: %w", p.createTimeout, err)
			}
			return err
		}
		// The caller's start check (WithStartCheck) runs now that the run is out of
		// the queue, before anything is minted or created, so a run admitted
		// against something that has since changed never starts. Like a provider's
		// credential calls, it runs on its own goroutine within the create budget,
		// and at most twice MaxConcurrentCreates checks per provider are
		// outstanding: a check that hangs costs this run its slot at the create
		// timeout, never another provider's runs, and its late result is dropped.
		// A lease the check takes (WithStartLease) is released once this goroutine
		// and every provider call it started have returned (refs), or at once if
		// it came too late.
		var refs leaseRefs
		if startCheck != nil {
			permits, donePermits := p.providerPermits("StartCheck", provKey)
			var (
				mu        sync.Mutex
				abandoned bool
				checkErr  error
				lease     func()
			)
			err := p.bounded(createCtx, permits, donePermits, spec.ID, "start check", func() {
				rel, cerr := startCheck(createCtx)
				rel = p.guardRelease(spec.ID, rel)
				mu.Lock()
				late := abandoned
				if !late {
					lease, checkErr = rel, cerr
				}
				mu.Unlock()
				if late && rel != nil {
					rel()
				}
			})
			mu.Lock()
			abandoned = err != nil
			rel := lease
			mu.Unlock()
			if rel != nil {
				if err != nil {
					rel() // passed just as the budget ended: the run will not use it
				} else {
					refs.start(rel)
					defer refs.leave()
				}
			}
			if err == nil && checkErr != nil {
				err = fmt.Errorf("control: run not started: %w", checkErr)
			}
			if err != nil {
				if ctx.Err() != nil {
					err = context.Cause(ctx)
				} else {
					err = createErr(err)
				}
				endCreate()
				notDispatched(err)
				return
			}
		}
		// Minting runs under the deadline too: a slow credential issuer cannot
		// hold the run open, and a run whose deadline passed while its credential
		// was minted is never handed to the provider.
		cred, err := p.mintWithin(createCtx, launcher, spec, provKey, refs.hold)
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		} else if err != nil {
			err = createErr(err)
		}
		if err != nil {
			endCreate()
			notDispatched(err)
			return
		}
		// The async capability lets us dispatch without blocking a worker and
		// observe completion by watch; a plain provider blocks in Launch.
		if isAsync {
			// The global slot is held until the create budget ends, not until
			// Dispatch returns: a provider that ignores cancellation keeps only its
			// own permit. The run itself still waits for Dispatch (until its
			// deadline), so a workload accepted late is watched, not orphaned.
			stopLease := context.AfterFunc(createCtx, endCreate)
			h, err := p.guardCreate(spec.ID, "Dispatch", func() (aei.Handle, error) { return async.Dispatch(createCtx, spec, cred) })
			now := time.Now()
			clock.set(func(c *runStages) { c.created = now })
			stopLease()
			givePermit()
			setHandle(h)
			cancelCreate()
			endCreate()
			if err != nil {
				// Only a failed Dispatch is attributed to the timeout. A provider
				// that accepted the workload as the timer fired returns a handle
				// and no error; that run goes on to be watched, since a retry
				// would start a second workload beside it.
				err = createErr(err)
				provider <- outcome{res: aei.Result{Err: err}, dispatchErr: err}
				return
			}
			close(accepted)
			provider <- outcome{res: p.await(ctx, async, spec.ID, h)}
			return
		}
		// A plain provider's Launch is the whole run: it cannot be cut off at the
		// create timeout without killing the run, and there is no signal for when
		// its workload exists. So it holds its create slot (and admission) until
		// it returns, bounded by the run deadline, even if race returned first. A
		// plain Launch that ignores cancellation therefore holds a global slot
		// until it returns (aei.Launcher requires honoring ctx).
		cancelCreate()
		close(accepted)
		h, err := p.guardCreate(spec.ID, "Launch", func() (aei.Handle, error) { return launcher.Launch(ctx, spec, cred) })
		setHandle(h)
		endCreate()
		provider <- outcome{res: aei.Result{Err: err}}
	}()

	// With replicas > 1 the runtime's call (a /complete, or a /redeem that fails
	// to mint) can land on another replica, which records the outcome in the
	// shared Store but can wake only its own waiters. Watch the Store too, so
	// such an outcome ends the run within its deadline and Run, Submit and
	// GET /runs/{id} all report the same cause.
	stored := make(chan aei.Result, 1)
	watchCtx, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	go p.watchStored(watchCtx, spec.ID, stored)

	select {
	case r := <-done:
		return r, getHandle(), nil
	case r := <-stored:
		return r, getHandle(), nil
	case o := <-provider:
		r, err := providerOutcome(ctx, done, o.res, o.dispatchErr)
		return r, getHandle(), err
	case <-ctx.Done():
		// A runtime callback that landed together with the deadline, or an
		// outcome the Store watch picked up, still wins.
		select {
		case r := <-done:
			return r, getHandle(), nil
		case r := <-stored:
			return r, getHandle(), nil
		default:
		}
		cause := context.Cause(ctx)
		select {
		case <-accepted:
			return aei.Result{Err: cause}, getHandle(), nil
		default:
			return aei.Result{Err: cause}, getHandle(), cause // Dispatch never accepted the run
		}
	}
}

// guardRelease wraps a start lease's release (WithStartLease) so a panic in it is
// recovered and logged. The last reference can be given back on any goroutine,
// including a credential capability worker that outlived the run, where nothing
// else would recover it. A nil release stays nil.
func (p *Plane) guardRelease(runID string, release func()) func() {
	if release == nil {
		return nil
	}
	return func() {
		defer func() {
			if rec := recover(); rec != nil {
				p.log.Error("start lease release panicked", "run_id", runID, "panic", fmt.Sprint(rec), "stack", string(debug.Stack()))
			}
		}()
		release()
	}
}

// leaseRefs counts the references to a run's start lease (WithStartLease): the
// run's own goroutine, and each provider call it started that can outlive it (a
// credential capability call past the create timeout). The lease is released
// when the last of them lets go. The zero value holds no lease, and hold on it
// takes nothing.
type leaseRefs struct {
	mu      sync.Mutex
	n       int
	release func()
}

// start makes release the lease, with one reference, the caller's, which it gives
// back with leave.
func (l *leaseRefs) start(release func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.n, l.release = 1, release
}

// hold takes another reference for a call that may outlive the caller, and
// returns the func that gives it back. The caller must still hold its own.
func (l *leaseRefs) hold() func() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.release == nil {
		return func() {}
	}
	l.n++
	return sync.OnceFunc(l.leave)
}

// leave gives back one reference, releasing the lease if it was the last.
func (l *leaseRefs) leave() {
	l.mu.Lock()
	var release func()
	if l.n--; l.n == 0 {
		release, l.release = l.release, nil
	}
	l.mu.Unlock()
	if release != nil {
		release()
	}
}

// withRunDeadline bounds ctx by the run's absolute cutoff (spec.DeadlineAt, set by
// applyDeadline). When it passes, the context's cause is an error matching both
// ErrDeadlineExceeded and context.DeadlineExceeded, which race records as the
// run's error.
func withRunDeadline(ctx context.Context, spec aei.RunSpec) (context.Context, context.CancelFunc) {
	return context.WithDeadlineCause(ctx, spec.DeadlineAt,
		fmt.Errorf("%w after %s: %w", ErrDeadlineExceeded, spec.Deadline, context.DeadlineExceeded))
}

// providerOutcome settles a run whose provider reported first. A provider that
// honors cancellation reports the context's bare error when the deadline fires;
// the plane records its own cause instead, so a timed-out run reads the same
// whichever signal won — unless a runtime callback is queued alongside the
// cancellation, which still wins.
func providerOutcome(ctx context.Context, done chan aei.Result, res aei.Result, dispatchErr error) (aei.Result, error) {
	if ctx.Err() == nil || !(errors.Is(res.Err, context.DeadlineExceeded) || errors.Is(res.Err, context.Canceled)) {
		return res, dispatchErr
	}
	select {
	case r := <-done:
		return r, nil
	default:
	}
	res.Err = context.Cause(ctx)
	if dispatchErr != nil {
		dispatchErr = res.Err
	}
	return res, dispatchErr
}

// withContextCutoff lowers spec.DeadlineAt to ctx's deadline when that is sooner
// (a Run caller's own deadline), so the provider and the runtime stop when the
// plane stops waiting.
func withContextCutoff(ctx context.Context, spec aei.RunSpec) aei.RunSpec {
	if dl, ok := ctx.Deadline(); ok && dl.Before(spec.DeadlineAt) {
		spec.DeadlineAt = dl
	}
	return spec
}

// Store watch cadence: a tenth of the run's remaining budget, within these bounds.
// A long run polls about once a second; a short one often enough to finish well
// inside its deadline. A shared Store sees at most one Run read per interval per
// run in flight on this replica.
const (
	minStorePoll = 5 * time.Millisecond
	maxStorePoll = time.Second
)

// storePollInterval returns how often watchStored reads the Store for a run whose
// context is ctx.
func storePollInterval(ctx context.Context) time.Duration {
	d := maxStorePoll
	if dl, ok := ctx.Deadline(); ok {
		d = time.Until(dl) / 10
	}
	return min(max(d, minStorePoll), maxStorePoll)
}

// watchStored polls the Store for a terminal outcome recorded for runID — by
// another replica, which cannot wake this one's waiters — and delivers the first
// one on out, so such an outcome ends the run promptly. It stops when ctx ends
// (race cancels it when the run settles). Each read holds one of the plane's
// Store read permits until it returns, so a Store outage strands at most that
// many reads, however many runs are in flight, and stranded reads never delay
// a terminal write, which has permits of its own.
func (p *Plane) watchStored(ctx context.Context, runID string, out chan<- aei.Result) {
	t := time.NewTicker(storePollInterval(ctx))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		var (
			st RunState
			ok bool
		)
		if p.bounded(ctx, p.storeReads, nil, runID, "run status read", func() { st, ok = p.store.Run(runID) }) != nil {
			continue // ctx ended, or the read is still outstanding
		}
		if ok && st.Phase != phaseRunning {
			out <- resultOf(st) // buffered (1); delivered at most once
			return
		}
	}
}

// commitGrace bounds how long Run waits, past the moment its race settled, to
// commit the outcome through the Store: a tenth of the run's deadline, within
// these bounds.
const (
	minCommitGrace = 50 * time.Millisecond
	maxCommitGrace = time.Second
)

// commitRun records Run's outcome in the Store, first writer wins, and returns
// the outcome the Store holds: res when this commit won, or the outcome another
// writer recorded first — a peer replica's /complete, or a /redeem that failed to
// mint. That makes Run's result and GET /runs/{id} the same outcome however the
// signals interleaved, including one recorded just before the deadline.
//
// The write itself is record's, independent of Run's caller: a caller that
// cancels, or a Store slower than Run waits, still leaves the outcome recorded
// for Status. Run only waits for it, at most the commit grace past the run's
// deadline and never past callerCtx (the Run caller's own context, which the
// grace cannot extend). When the write has not finished by then Run keeps its
// own result (ok is false), which is all this replica can know while the Store
// does not answer.
func (p *Plane) commitRun(callerCtx context.Context, spec aei.RunSpec, res aei.Result) (st RunState, won, ok bool) {
	written := p.record(spec.ID, res)
	grace := min(max(spec.Deadline/10, minCommitGrace), maxCommitGrace)
	wait, cancel := context.WithTimeout(callerCtx, grace)
	defer cancel()
	select {
	case r := <-written:
		return r.st, r.won, r.ok
	case <-wait.Done():
		return RunState{}, false, false
	}
}

// resultOf turns a recorded terminal RunState back into the Result it came from.
func resultOf(st RunState) aei.Result {
	res := aei.Result{ResultRef: st.ResultRef, Timing: st.Timing}
	if st.Phase == phaseFailed {
		res.Err = errors.New(st.Err)
	}
	return res
}

// mintWithin mints the run credential, giving up when ctx ends. Minting takes no
// context, so each step runs through bounded: a call still blocked when ctx ends
// is abandoned (its credential, if ever produced, is never handed out and expires
// unused) but keeps its permit until it returns. Each credential backend has its
// own permits (2*MaxConcurrentCreates), so outstanding calls stay bounded and an
// outage in one cannot stall the others: a stalled ticket store does not block
// runs whose token the authority signs, and vice versa. A provider's
// PullsCredential, which decides between them, has permits of its own per
// provider (provKey, from providerKey), so one provider stuck there does not
// stall another.
//
// The claims, including their expiry, are computed inside each step once it holds
// its permit, so waiting for capacity does not shorten the credential's life.
func (p *Plane) mintWithin(ctx context.Context, launcher aei.Launcher, spec aei.RunSpec, provKey any, hold func() func()) (aei.Credential, error) {
	pulls := false
	var actorHost string
	if pl, ok := launcher.(aei.PullCredentialLauncher); ok {
		permits, done := p.providerPermits("PullsCredential", provKey)
		// These provider calls can outlive ctx on bounded's goroutine; they hold
		// the run's start lease (hold) until they return, so the launcher is not
		// closed under them.
		if hold != nil {
			unhold, givePermit := hold(), done
			done = func() { givePermit(); unhold() }
		}
		if err := p.bounded(ctx, permits, done, spec.ID, "PullsCredential", func() {
			pulls = pl.PullsCredential()
			if pulls {
				if bound, ok := launcher.(aei.ActorBoundPullCredentialLauncher); ok {
					actorHost = bound.TicketActorHost(spec)
				}
			}
		}); err != nil {
			return aei.Credential{}, err
		}
	}
	if pulls {
		if _, bound := launcher.(aei.ActorBoundPullCredentialLauncher); bound && actorHost == "" {
			return aei.Credential{}, errors.New("control: actor-bound ticket has no target host")
		}
		var id string
		if err := p.bounded(ctx, p.ticketCalls, nil, spec.ID, "redemption ticket", func() {
			claims := p.claims(spec)
			claims.ActorHost = actorHost
			id = p.issueTicket(claims)
		}); err != nil {
			return aei.Credential{}, err
		}
		return aei.Credential{Value: id, Kind: aei.Ticket}, nil
	}
	var (
		tok     string
		mintErr error
	)
	if err := p.bounded(ctx, p.tokenCalls, nil, spec.ID, "run token", func() { tok, mintErr = p.mintToken(p.claims(spec)) }); err != nil {
		return aei.Credential{}, err
	}
	if mintErr != nil {
		// Fail closed: the run fails and is never handed an empty credential.
		return aei.Credential{}, mintErr
	}
	return aei.Credential{Value: tok, Kind: aei.Token}, nil
}

// providerPermits returns one provider's permits of the given kind (its
// PullsCredential calls, or its in-flight Dispatch calls), cap
// 2*MaxConcurrentCreates, and a func to call once the caller is finished with
// them. An entry lives only while some run is waiting for, or holding, one of its
// permits, so the map stays as small as the set of providers with calls in
// flight, however many the plane sees over time. key must be hashable, which
// providerKey guarantees; the lock is released however the lookup ends.
func (p *Plane) providerPermits(kind string, key any) (chan struct{}, func()) {
	k := poolKey{kind, key}
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.providerPools[k]
	if !ok {
		e = &permitPool{permits: make(chan struct{}, cap(p.ticketCalls))}
		p.providerPools[k] = e
	}
	e.users++
	return e.permits, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if e.users--; e.users == 0 {
			delete(p.providerPools, k)
		}
	}
}

// poolKey names one provider's permit pool of one kind.
type poolKey struct {
	kind     string
	provider any
}

// permitPool is one provider's permits of one kind and how many runs are waiting
// for or holding them.
type permitPool struct {
	permits chan struct{}
	users   int
}

// classKey keys provider permits by a caller-named provider class.
type classKey string

// providerKey identifies the provider a run's per-provider permits belong to. A
// provider class named with WithProviderClass is the stable identity of a
// configured launcher. Without one, a launcher whose value is comparable (checked
// on the value itself, including what any interface fields hold) and equal to
// itself (a NaN field is neither, and could never find its own map entry) is its
// own key; any other is keyed by its Go type, since a value with no usable
// identity cannot be told apart from another configured the same way.
func providerKey(l aei.Launcher, class string) any {
	if class != "" {
		return classKey(class)
	}
	if v := reflect.ValueOf(l); v.Comparable() && v.Equal(v) {
		return l
	}
	return reflect.TypeOf(l)
}

// bounded runs f, which takes no context, holding one of permits until f returns,
// and waits for it only until ctx ends. A panic in f is returned as an error.
// Results f writes are safe to read once bounded returns nil (the channel send
// orders them); after a timeout the caller must not read them. done, if not nil,
// is called once the permit is given back, or at once if none was acquired.
func (p *Plane) bounded(ctx context.Context, permits chan struct{}, done func(), runID, what string, f func()) error {
	if done == nil {
		done = func() {}
	}
	select {
	case permits <- struct{}{}:
	case <-ctx.Done():
		done()
		return fmt.Errorf("control: %s not ready (earlier calls still outstanding): %w", what, ctx.Err())
	}
	ch := make(chan error, 1)
	go func() {
		defer done()
		defer func() { <-permits }()
		defer func() {
			if rec := recover(); rec != nil {
				ch <- p.panicked(runID, what, rec)
			}
		}()
		f()
		ch <- nil
	}()
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return fmt.Errorf("control: %s not ready: %w", what, ctx.Err())
	}
}

// guardCreate calls a provider's Dispatch or Launch, converting a panic into an
// error. Provider code runs off any request goroutine, where nothing else would
// recover it, so without this one provider bug ends the controller.
func (p *Plane) guardCreate(runID, op string, f func() (aei.Handle, error)) (h aei.Handle, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = p.panicked(runID, op, rec)
		}
	}()
	return f()
}

// await calls the provider's Await and folds its outcome into one Result: a panic
// or a returned error is a failed run. An Await error means the watch itself broke
// (it lost the workload, or the substrate API failed), so the run's success is
// unknown and must not be recorded as success.
func (p *Plane) await(ctx context.Context, async aei.AsyncLauncher, runID string, h aei.Handle) (res aei.Result) {
	defer func() {
		if rec := recover(); rec != nil {
			res = aei.Result{Err: p.panicked(runID, "Await", rec)}
		}
	}()
	r, err := async.Await(ctx, h)
	if err != nil && r.Err == nil {
		r.Err = fmt.Errorf("control: provider watch failed: %w", err)
	}
	return r
}

// panicked logs a recovered panic with its stack and returns the error recorded
// as the run's failure.
func (p *Plane) panicked(runID, op string, rec any) error {
	p.log.Error("provider panicked", "run_id", runID, "op", op, "panic", fmt.Sprint(rec), "stack", string(debug.Stack()))
	return fmt.Errorf("control: provider panicked in %s: %v", op, rec)
}

// --- completion registry (the callback/watch race) ---

func (p *Plane) arm(runID string) chan aei.Result {
	ch := make(chan aei.Result, 1)
	p.mu.Lock()
	p.waiters[runID] = ch
	p.mu.Unlock()
	return ch
}

func (p *Plane) disarm(runID string) {
	p.mu.Lock()
	delete(p.waiters, runID)
	p.mu.Unlock()
}

// fire delivers a run's terminal outcome to its armed waiter, exactly once. An
// unknown or already-delivered runID is a harmless no-op (idempotent finish, R4).
func (p *Plane) fire(runID string, r aei.Result) {
	p.mu.Lock()
	ch, ok := p.waiters[runID]
	p.mu.Unlock()
	if !ok {
		return
	}
	select {
	case ch <- r:
	default:
	}
}

// --- identity broker (Contract 3) ---

// Claims are the run credential's payload: the run it is bound to, the acting
// principal, the scopes it may exercise, and its expiry.
type Claims struct {
	RunID     string   `json:"run"`
	Subject   string   `json:"sub"`
	Scopes    []string `json:"scp,omitempty"`
	Audience  string   `json:"aud,omitempty"`
	ActorHost string   `json:"actor_host,omitempty"`
	Namespace string   `json:"namespace,omitempty"`
	App       string   `json:"app,omitempty"`
	// Session is the run's durable session key, bound into the credential so the
	// broker can attest it (with its scope) at /redeem; see WorkingSetScope.
	Session string `json:"ses,omitempty"`
	Exp     int64  `json:"exp"` // unix seconds
}

// WorkingSetScope is the key a runtime may reuse session state under: the
// session bound to its verified owner (namespace, app, subject) and to the run's
// effective authority (audience, scopes); see aei.WorkingSetScope. It is "" when
// the run has no session, or no verified owner at all (no namespace, app or
// subject), since then the session key alone would decide who shares the state.
func (c Claims) WorkingSetScope() string {
	if c.Namespace == "" && c.App == "" && c.Subject == "" {
		return ""
	}
	return aei.WorkingSetScope(c.Namespace, c.App, c.Subject, c.Audience, c.Scopes, c.Session)
}

// mint produces the credential handed to the provider: a pushed token, or (for a
// PullCredentialLauncher) a single-use ticket the runtime redeems for the token.
// A mint error is returned, never collapsed into an empty credential.
func (p *Plane) mint(launcher aei.Launcher, spec aei.RunSpec) (aei.Credential, error) {
	claims := p.claims(spec)
	if pl, ok := launcher.(aei.PullCredentialLauncher); ok && pl.PullsCredential() {
		if bound, ok := launcher.(aei.ActorBoundPullCredentialLauncher); ok {
			claims.ActorHost = bound.TicketActorHost(spec)
			if claims.ActorHost == "" {
				return aei.Credential{}, errors.New("control: actor-bound ticket has no target host")
			}
		}
		return aei.Credential{Value: p.issueTicket(claims), Kind: aei.Ticket}, nil
	}
	tok, err := p.mintToken(claims)
	if err != nil {
		return aei.Credential{}, err
	}
	return aei.Credential{Value: tok, Kind: aei.Token}, nil
}

// claims are the run credential's payload for spec.
func (p *Plane) claims(spec aei.RunSpec) Claims {
	return Claims{
		RunID:     spec.ID,
		Subject:   spec.Identity.Subject,
		Scopes:    spec.Identity.Scopes,
		Audience:  spec.Identity.Audience,
		Namespace: spec.AppNamespace,
		App:       spec.App,
		Session:   spec.Session,
		Exp:       p.now().Add(p.tokenTTL).Unix(),
	}
}

func (p *Plane) issueTicket(c Claims) string {
	id := randID()
	p.store.PutTicket(id, c, p.now().Add(p.ticketTTL))
	return id
}

// redeem consumes a single-use ticket and mints the run token it was issued for,
// preserving the run id so completion still correlates. A mint error fails the
// run (the ticket is already spent, so the runtime cannot retry) and is returned.
// ctx is the runtime's request: redeem stops waiting for the failure's Store
// write when it ends.
func (p *Plane) redeem(ctx context.Context, id string) (string, int, bool, error) {
	tok, ttl, _, ok, err := p.redeemWithClaims(ctx, id)
	return tok, ttl, ok, err
}

func (p *Plane) redeemWithClaims(ctx context.Context, id string) (string, int, Claims, bool, error) {
	c, ok := p.store.RedeemTicket(id, p.now())
	if !ok {
		return "", 0, Claims{}, false, nil
	}
	tok, err := p.mintToken(c)
	if err != nil {
		res := aei.Result{Err: err}
		// Deliver the known failure first: a run waiting on this replica ends
		// with it at once, whatever the Store is doing.
		p.fire(c.RunID, res)
		// Then record it for GET /runs/{id} and peer replicas, and answer the
		// runtime only once the write has landed: the provider learns of the
		// failure from that answer, so its report ("redeem status 500") then
		// reaches the Store second and the signing cause stays the run's
		// outcome on every replica, for any write that lands within
		// recordTimeout. The wait ends with the runtime's request or that
		// bound; the write itself continues either way.
		select {
		case <-p.record(c.RunID, res):
		case <-ctx.Done():
		}
		return "", 0, Claims{}, true, err
	}
	ttl := int(time.Unix(c.Exp, 0).Sub(p.now()).Seconds())
	return tok, ttl, c, true, nil
}

// mintToken produces a run credential via the configured TokenAuthority. It fails
// closed: an authority error, or an authority that returns an empty token, is an
// error — never an empty credential handed to a run.
func (p *Plane) mintToken(c Claims) (string, error) {
	tok, err := p.auth.Mint(c)
	if err == nil && tok == "" {
		err = errors.New("authority returned an empty token")
	}
	if err != nil {
		return "", fmt.Errorf("control: mint run credential: %w", err)
	}
	return tok, nil
}

// verifyToken authenticates a run credential via the configured TokenAuthority.
func (p *Plane) verifyToken(tok string) (Claims, bool) {
	return p.auth.Verify(tok)
}

// hmacAuthority is the reference-grade TokenAuthority: base64url(json).base64url(
// hmac-sha256). It is symmetric — the same secret mints and verifies — which is
// why a production deployment supplies an asymmetric Authority instead (Config).
type hmacAuthority struct {
	secret []byte
	now    func() time.Time
}

func (a hmacAuthority) Mint(c Claims) (string, error) {
	if len(a.secret) == 0 {
		// Fail closed: an unkeyed HMAC is a forgeable credential.
		return "", errors.New("no HMAC signing secret configured")
	}
	payload, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	b := base64.RawURLEncoding.EncodeToString(payload)
	return b + "." + a.sign(b), nil
}

func (a hmacAuthority) Verify(tok string) (Claims, bool) {
	if len(a.secret) == 0 {
		return Claims{}, false // fail closed, as Mint does
	}
	b, sig, ok := strings.Cut(tok, ".")
	if !ok || !hmac.Equal([]byte(sig), []byte(a.sign(b))) {
		return Claims{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(b)
	if err != nil {
		return Claims{}, false
	}
	var c Claims
	if err := json.Unmarshal(payload, &c); err != nil {
		return Claims{}, false
	}
	if a.now().Unix() > c.Exp {
		return Claims{}, false
	}
	return c, true
}

func (a hmacAuthority) sign(b string) string {
	m := hmac.New(sha256.New, a.secret)
	m.Write([]byte(b))
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}

// ed25519Authority is the asymmetric TokenAuthority: the control plane holds the
// private key and is the sole minter, while a verify-only tier (e.g. an app's web
// tier) holds only the public key. The wire format matches hmacAuthority —
// base64url(json(claims)).base64url(sig) — with an Ed25519 signature over the
// encoded payload, so any holder of the public key verifies a token independently,
// without the plane and without a shared secret. Supply it via Config.Authority.
type ed25519Authority struct {
	priv ed25519.PrivateKey
	pub  ed25519.PublicKey
	now  func() time.Time
}

// NewEd25519Authority builds an asymmetric TokenAuthority from an Ed25519 private
// key. The control plane mints run credentials with it; a verify-only tier (which
// holds only priv.Public(), distributed out of band) verifies the same tokens and
// can never mint — the stronger identity profile the reference HMAC authority is
// deliberately not, plugged in without changing the plane.
func NewEd25519Authority(priv ed25519.PrivateKey) TokenAuthority {
	return ed25519Authority{priv: priv, pub: priv.Public().(ed25519.PublicKey), now: time.Now}
}

// PublicKey publishes the verification half (the PublicKeyAuthority capability) so
// an app can verify minted tokens independently of the plane.
func (a ed25519Authority) PublicKey() []byte { return a.pub }

func (a ed25519Authority) Mint(c Claims) (string, error) {
	payload, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	b := base64.RawURLEncoding.EncodeToString(payload)
	sig := ed25519.Sign(a.priv, []byte(b))
	return b + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func (a ed25519Authority) Verify(tok string) (Claims, bool) {
	b, sigPart, ok := strings.Cut(tok, ".")
	if !ok {
		return Claims{}, false
	}
	sig, err := base64.RawURLEncoding.DecodeString(sigPart)
	if err != nil || !ed25519.Verify(a.pub, []byte(b), sig) {
		return Claims{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(b)
	if err != nil {
		return Claims{}, false
	}
	var c Claims
	if err := json.Unmarshal(payload, &c); err != nil {
		return Claims{}, false
	}
	if a.now().Unix() > c.Exp {
		return Claims{}, false
	}
	return c, true
}

// --- runtime ABI server (Contract 2, platform side) ---

// RegisterRoutes mounts the runtime-facing ABI routes on mux, so a caller can
// serve them alongside other routes (e.g. the data-plane dispatch API) on one
// server.
func (p *Plane) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /aei/v1alpha1/complete", p.handleComplete)
	mux.HandleFunc("POST /aei/v1alpha1/redeem", p.handleRedeem)
	mux.HandleFunc("POST /aei/v1alpha1/vend", p.handleVend)
	mux.HandleFunc("GET /aei/v1alpha1/authority", p.handleAuthority)
}

// Handler returns the runtime-facing ABI routes under /aei/v1alpha1: POST
// /complete, /redeem, /vend (docs/runtime-abi.md §2). Mount it where a run's
// AEI_CONTROL_URL / AEI_BROKER_URL point.
func (p *Plane) Handler() http.Handler {
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	return mux
}

// handleAuthority publishes the run-credential verification key so a verify-only
// app can validate minted credentials itself (JWKS-like discovery), holding no
// secret and unable to mint. It returns the base64 Ed25519 public key when the
// configured authority is asymmetric, or 404 for a symmetric (HMAC) authority,
// which has no public half to publish.
func (p *Plane) handleAuthority(w http.ResponseWriter, _ *http.Request) {
	pk, ok := p.auth.(PublicKeyAuthority)
	if !ok {
		http.Error(w, "no public authority (symmetric)", http.StatusNotFound)
		return
	}
	writeJSON(w, map[string]any{
		"alg":        "Ed25519",
		"public_key": base64.StdEncoding.EncodeToString(pk.PublicKey()),
	})
}

// wireTiming is the /complete timing body (docs/runtime-abi.md §3), whose snake_case
// JSON is the wire contract; it maps onto the domain aei.Timing. The durations are
// pointers so an explicit 0 is kept apart from an omitted field (aei.Timing.Measured).
type wireTiming struct {
	ProvisioningSeconds *float64 `json:"provisioning_seconds"`
	RuntimeSeconds      *float64 `json:"runtime_seconds"`
	ModelSeconds        *float64 `json:"model_seconds"`
	ModelCalls          int      `json:"model_calls"`
	ToolCalls           int      `json:"tool_calls"`
}

func (t wireTiming) toAEI() aei.Timing {
	out := aei.Timing{ModelCalls: t.ModelCalls, ToolCalls: t.ToolCalls}
	set := func(v *float64, dst *float64, stage aei.TimingStages) {
		if v != nil {
			*dst = *v
			out.Measured |= stage
		}
	}
	set(t.ProvisioningSeconds, &out.ProvisioningSeconds, aei.StageProvisioning)
	set(t.RuntimeSeconds, &out.RuntimeSeconds, aei.StageRuntime)
	set(t.ModelSeconds, &out.ModelSeconds, aei.StageModel)
	return out
}

func (p *Plane) handleComplete(w http.ResponseWriter, r *http.Request) {
	claims, ok := p.bearer(r)
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var body struct {
		RunID     string     `json:"run_id"`
		Error     string     `json:"error"`
		ResultRef string     `json:"result_ref"`
		Timing    wireTiming `json:"timing"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil {
		// A body cut off by the listener's read timeout is retryable: answer 408,
		// which the runtime SDK retries, rather than falling through to a run-id
		// mismatch (403), which it treats as final and so would drop the outcome.
		if isTimeout(err) {
			http.Error(w, "request body timed out", http.StatusRequestTimeout)
			return
		}
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	// A runtime may only complete its own run: the body's run id must match the
	// run the credential is bound to.
	if body.RunID != claims.RunID {
		http.Error(w, "run mismatch", http.StatusForbidden)
		return
	}
	var runErr error
	if body.Error != "" {
		runErr = errors.New(body.Error)
	}
	res := aei.Result{Err: runErr, ResultRef: body.ResultRef, Timing: body.Timing.toAEI()}
	// Record the outcome durably first, so a callback landing on a different replica
	// than the one that dispatched still finalizes the run (the HA seam); then wake a
	// same-replica waiter for a prompt Run()/Submit() return. Both go through the
	// store's first-writer-wins, so the watch/deadline backstop cannot double-count.
	p.finishRun(claims.RunID, res)
	p.fire(claims.RunID, res)
	w.WriteHeader(http.StatusAccepted)
}

// isTimeout reports whether err is a read deadline expiring, as when a client
// stalls past the server's read timeout.
func isTimeout(err error) bool {
	var ne net.Error
	return errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout())
}

func (p *Plane) handleRedeem(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Ticket string `json:"ticket"`
	}
	if json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body) != nil || body.Ticket == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	tok, ttl, claims, ok, err := p.redeemWithClaims(r.Context(), body.Ticket)
	if !ok {
		http.Error(w, "invalid ticket", http.StatusUnauthorized) // coarse: unknown/spent/expired alike
		return
	}
	if err != nil {
		http.Error(w, "credential unavailable", http.StatusInternalServerError)
		return
	}
	out := map[string]any{"credential": tok, "expires_in": ttl, "run_id": claims.RunID, "actor_host": claims.ActorHost}
	// Attest the run's session and the scope a runtime may reuse its state under
	// (owner and effective authority), so session state is never keyed by the
	// caller-chosen key alone. The scope is omitted when the run has no verified
	// owner; both are omitted for a session-less run.
	if claims.Session != "" {
		out["session"] = claims.Session
		if scope := claims.WorkingSetScope(); scope != "" {
			out["session_scope"] = scope
		}
	}
	writeJSON(w, out)
}

func (p *Plane) handleVend(w http.ResponseWriter, r *http.Request) {
	claims, ok := p.bearer(r)
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if p.creds == nil {
		http.Error(w, "vending not configured", http.StatusNotImplemented)
		return
	}
	var body struct {
		Provider string `json:"provider"`
	}
	if json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body) != nil || body.Provider == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	tenant := claims.Namespace != "" || claims.App != ""
	if tenant && claims.Audience == "" {
		http.Error(w, "workload audience required for vending", http.StatusForbidden)
		return
	}
	var cred VendedCredential
	var err error
	if source, ok := p.creds.(ClaimsCredentialSource); ok {
		cred, err = source.VendForClaims(r.Context(), claims, body.Provider)
	} else {
		if tenant {
			http.Error(w, "origin-aware credential source required", http.StatusForbidden)
			return
		}
		cred, err = p.creds.Vend(r.Context(), claims.RunID, claims.Subject, body.Provider)
	}
	if err != nil {
		if errors.Is(err, ErrNoCredential) {
			http.Error(w, "no credential", http.StatusNotFound)
			return
		}
		http.Error(w, "vend failed", http.StatusBadGateway)
		return
	}
	writeJSON(w, map[string]any{"credential": cred.Value, "token_type": "Bearer", "expires_in": cred.ExpiresIn})
}

func (p *Plane) bearer(r *http.Request) (Claims, bool) {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return Claims{}, false
	}
	return p.verifyToken(tok)
}

// --- helpers ---

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func orDur(v, def time.Duration) time.Duration {
	if v <= 0 {
		return def
	}
	return v
}

func randID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}
