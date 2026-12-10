# AEI runtime ABI (v1alpha1)

*A sub-spec of [design.md](design.md). This concretizes **Contract 2** — the
runtime ABI — from prose into a wire contract a runtime author (and a second app,
e.g. `github-gofer`) can implement against today. It is the **generic
replacement for a reference implementation's app-shaped injection contract**
(zumble-zay's `ZZ_*` env): the same three seams, with every app noun removed.*

**Status:** draft for comment. Names will change; the *shape* is what we are
trying to hold fixed. This is the **pacing item** for the zumble-zay →
`github-gofer` + AEI extraction, because it is the seam the extraction cuts
along. See [roadmap.md](roadmap.md) Phase 2.

---

## Scope

The runtime ABI standardizes exactly three things, plus one optional module, and
**nothing about the payload**:

| # | Seam | Direction | Required? |
| --- | --- | --- | --- |
| 1 | **Injection** — how a runtime learns its `RunSpec` | platform → runtime | required |
| 2 | **Ticket redemption** — pull-path credential | runtime → control plane | required *iff* the provider declared `PullsCredential()` |
| 3 | **Completion callback** — terminal outcome + timing | runtime → control plane | required |
| 4 | **Credential vending** — downstream secrets on demand | runtime → broker | optional |

**Non-goals (unchanged from the design):** the *task input*, the *tool-call
schema*, and the *result schema* are opaque (`taskRef` + `parameters` +
app-defined I/O). AEI defines **lifecycle, not payload**. A runtime that needs
AEI to understand its payload is a design smell (see [design.md](design.md)
non-goals and roadmap Decision C).

**The portability invariant:** a conformant runtime reads seams 1–4 through a
single decoder and a fixed set of routes, so **the same runtime binary runs on
every substrate** and cannot tell which one it is on.

---

## 0. Conventions

- **Reserved namespace.** Environment variables and metadata keys prefixed
  `AEI_` are reserved by this spec. An app carries its own per-run values inside
  `AEI_PARAMS` (see below) and MAY use its own non-`AEI_` env for *static*
  config.
- **Versioning.** This is `v1alpha1`. `AEI_CONTROL_URL` SHOULD include the
  version segment (e.g. `https://host/aei/v1alpha1`); routes are relative to it.
  `AEI_ABI_VERSION` MAY be injected for defensive checks; a mismatch the runtime
  cannot satisfy is a fatal start-up error.
- **Encoding.** All request/response bodies are JSON. Timestamps that ride the
  injection channel are **unix milliseconds** (compact, timezone-free); JSON
  bodies use RFC 3339 where a timestamp appears.
- **Keywords.** MUST / SHOULD / MAY per RFC 2119.

---

## 1. Injection convention

### 1.1 The keys

A launcher fills these; the runtime reads them through the one decoder (§1.3).
The **per-run** set MUST ride the dispatch (rule **R1**) — it can never be baked
into an image, because a durable runtime reuses one process and a snapshotted
runtime freezes its env in a golden image.

| Key | Meaning | Class | Notes |
| --- | --- | --- | --- |
| `AEI_RUN_ID` | unique run id; the completion-correlation key | per-run | echoed on `/complete`; not secret |
| `AEI_TASK_REF` | opaque handle to the work | per-run | AEI never parses it |
| `AEI_PARAMS` | opaque per-run parameters, JSON object encoded as a string | per-run | the app's per-run channel; app decodes |
| `AEI_DISPATCHED_AT` | dispatch-start, unix millis | per-run | drives launcher-symmetric provisioning timing |
| `AEI_RUN_CREDENTIAL` | the run credential (bearer) — **push** path | per-run | present **xor** `AEI_RUN_TICKET` |
| `AEI_RUN_TICKET` | single-use redemption ticket — **pull** path | per-run | present **xor** `AEI_RUN_CREDENTIAL` |
| `AEI_DEADLINE` | run wall-clock budget end, unix millis | per-run | optional; runtime MAY self-bound |
| `AEI_SESSION` | durable session/conversation key | per-run | optional; caller-chosen, so it names a conversation, not an owner — session state is keyed by its owner-bound scope (§1.5) |
| `AEI_CONTROL_URL` | base URL for `/complete` (and the broker routes when `AEI_BROKER_URL` is unset) | config | durable dispatches may carry it, but it MUST match the actor's trusted environment |
| `AEI_BROKER_URL` | base URL for the identity broker — `/redeem` + `/vend` | config | optional; **absent ⇒ `AEI_CONTROL_URL`**; durable metadata MUST match the actor's trusted environment |
| `AEI_AUDIENCE` | audience the run credential is bound to | config | optional |
| `AEI_ABI_VERSION` | ABI version the launcher speaks | config | optional; default `v1alpha1` |
| `AEI_SERVE_ADDR` | durable serve-loop bind address (e.g. `:8000`) | config | **durable only**; its presence selects the serve loop (§1.4); set by the actor template, never per-run |
| `AEI_ACTOR_HOST` | router host this standing actor serves | config | **durable only**; set by its trusted actor template, never per-run |
| `AEI_MAX_CONCURRENT_RUNS` | serve-loop concurrency cap | config | **durable only**; optional; at capacity the actor sheds new tasks with a retryable `503`; unset/`<=0` ⇒ unbounded |

**Exactly one** of `AEI_RUN_CREDENTIAL` / `AEI_RUN_TICKET` is present, and which
one is the provider's push/pull choice (Contract 1 capability). A provider whose
control plane **persists or snapshots** MUST use the ticket, so a live credential
never rides the dispatch at all (rule **R2**).

There is deliberately **no** `AEI_*` key for a downstream secret (a model key, a
user's Git token). Those are **vended** (§4), never injected. This is the one
place the generic contract is *stricter* than a typical reference implementation,
and on purpose.

### 1.2 The two transports

The keys above travel by one of two transports; the provider picks based on how
it starts the runtime:

- **Environment variables** — for **workload-creating** providers (`k8s-job`,
  `k8s-pod`, `agent-sandbox`, a remote sandbox `exec`). Every key is an env var.
- **Message metadata** — for **durable** providers (A2A `message/send`). The
  **per-run** keys ride the message metadata map (HTTP headers are stripped by
  A2A intermediaries, so metadata is the only reliable carrier); **config** keys
  come from the standing runtime's own environment. The standing actor is a
  long-lived process that serves one `message/send` per run (§1.4); its
  `AEI_SERVE_ADDR` and other config are set once, when the actor is provisioned.

### 1.3 The one decoder (precedence)

A conformant runtime resolves each key **metadata-first, then process env**:

```
value(key) = metadata[key]  if present, else  getenv(key)
```

This single rule is correct for both transports: a workload reads everything from
env (there is no metadata); a durable actor reads per-run values from metadata
and static config from its frozen env. The *run's* decoded view is therefore
identical on either substrate — the portability invariant. The one substrate-
visible signal is the lifecycle selector `AEI_SERVE_ADDR` (§1.4), which the SDK
entrypoint reads so the **application handler never branches** on the substrate.
Before decoding a durable task, the serve loop pins the control and broker URLs
to its trusted environment and rejects conflicting metadata. It does not accept
a pushed credential or an unauthenticated task as a substitute for a pull ticket.

### 1.4 Runtime lifecycle: one-shot vs serve

A runtime's `main()` is substrate-agnostic — one entrypoint, one handler — and the
SDK selects the lifecycle from injected config, so choosing a substrate is an
operational decision, not conditional application code:

- **One-shot** (workload substrates): the per-run values arrive in env, the
  entrypoint decodes once, runs the handler under the deadline, reports on
  `/complete`, and exits. The provider creates one workload per run.
- **Serve** (durable substrate): the provider sets `AEI_SERVE_ADDR`, so the same
  entrypoint runs a long-lived A2A server instead. It serves one `message/send`
  per run: validate and redeem that task's actor-bound ticket, acknowledge
  acceptance, then run the **same handler** detached and report on `/complete`.
  The process persists across runs; the substrate suspends/resumes it.

The handler signature and behavior are identical in both modes — it always handles
exactly one run — so an app is written once and runs on either substrate.

### 1.5 Durable sessions and ownership

A run may carry `AEI_SESSION`, a key that ties the turns of one conversation
together. A warm provider (agent-substrate) can route a session's turns to one
standing actor, and the runtime SDK caches the session's **working set** (the
expensive state a conversation assembles; `aeiruntime.Working`) in that actor's
process, so later turns reuse it. A stateless provider rebuilds it per run. The
working set is always a cache over durable inputs, never the source of truth.

The session key is **chosen by whoever dispatches the run**, so on its own it
names a conversation, not an owner. Session state is therefore keyed by
values the platform verified when it admitted the run, never by task
metadata. The session key is limited to 256 bytes (`aei.MaxSessionLength`);
dispatch and the control plane refuse a longer one before minting anything.

- **Routing.** Actors are keyed by the session's **owner**: the run's verified
  origin namespace, origin app and delegated subject (`identity.subject`) plus
  the session key (`aei.SessionScope`). A provider class whose actor name
  contains `{session}` gives each owner's session its own actor, so a
  different namespace, app or subject reusing a session key reaches a
  different actor. This also holds for namespace-free direct runs that have a
  session. A run with a session but no owner at all is refused under a
  `{session}` class rather than routed by the session key alone. Literal and `{app}` actor names still pool runs (within one
  namespace), which is why the runtime cache is keyed separately.
- **Attestation.** The session is bound into the run credential, and `/redeem`
  (§2.1) attests `session` and a `session_scope` for state reused across runs.
  The scope binds the owner and the run's **effective authority**: the
  credential audience and its scope set, sorted and de-duplicated
  (`aei.WorkingSetScope`). A turn with fewer or different permissions than the
  turn that built a working set gets a different scope, so it never receives
  data a cold rebuild would be denied. A run with no verified owner (no
  namespace, app or subject) is attested no `session_scope`.
- **Runtime cache.** The SDK keys the process-global working-set cache by the
  attested `session_scope` together with the broker that attested it. When
  the runtime's trusted environment names a broker (`AEI_BROKER_URL`, else
  `AEI_CONTROL_URL`; a standing actor pins both), task metadata that resolves
  to a different broker is refused before the ticket is sent. Likewise, when
  the environment names `AEI_CONTROL_URL`, metadata that resolves to a
  different completion endpoint is refused before redeeming, so the run
  credential is never sent there. An environment that names a broker but no
  `AEI_CONTROL_URL` accepts no run credential at all, pushed or redeemed from
  a ticket, since the completion endpoint would then come from metadata alone. A set is shared
  across runs only when the ticket was redeemed at that trusted broker and the
  broker attested exactly the run's `AEI_SESSION`. Otherwise the run's working set lives in a
  store of its own: it may be reused within the run, never across runs, and it
  is released with the run. That covers a pushed credential, no trusted broker
  in the environment, a mismatched session, no attested scope, or a broker
  that predates the attestation. A session-less run never caches.

Several principals never share a working set by default. Sharing is an explicit
decision of the dispatching app, which is the authority over the subjects it
asserts: to let several end users share one working set, the app dispatches
those turns under one subject (or with no subject, which makes the app itself
the owner) and with the same scopes. Runs from different apps or namespaces
never share one.

---

## 2. Control-plane routes

Routes live on **two bases**, and the split mirrors the contract boundary:
`/complete` is a **dispatch** concern (Contract 1) and lives on `AEI_CONTROL_URL`;
`/redeem` and `/vend` are **identity** concerns (Contract 3) and live on
`AEI_BROKER_URL`. `AEI_BROKER_URL` is **optional and defaults to
`AEI_CONTROL_URL`**, so a co-located deployment injects one URL and the runtime
never notices, while a deployment with a shared or separately-hardened broker
injects both — same ABI, no version bump. Splitting the base also lets an operator
write least-privilege egress ("runtimes may reach the broker") independently of
the control plane. Behind either base the fan-out is invisible to the runtime.

### 2.1 `POST {broker}/redeem` — pull-path credential (seam 2)

Called **only** when `AEI_RUN_TICKET` is set and no `AEI_RUN_CREDENTIAL`. The
ticket **is** the authorization (single-use; the platform issues exactly one per
dispatched run), so this route carries **no** bearer — the runtime has no
credential yet.

```http
POST {broker}/redeem
Content-Type: application/json

{ "ticket": "<AEI_RUN_TICKET>" }
```

```jsonc
// 200 OK
{ "credential": "<bearer>", "expires_in": 600,
  "run_id": "<AEI_RUN_ID>", "actor_host": "<AEI_ACTOR_HOST or empty>",
  "session": "<AEI_SESSION>", "session_scope": "v1:<opaque owner-bound digest>" }
```

- The ticket rides the **body**, never a header, and is **consumed on first
  use**. A second presentation fails.
- `/redeem` authenticates possession of the ticket, not the calling actor.
  Keep the ticket confidential throughout dispatch and restrict router ingress:
  another holder can redeem it first, even though an honest actor rejects a
  misrouted task before running its handler.
- Failure is a **coarse `401`**: unknown, spent, and expired are indistinguishable
  and reveal nothing.
- The minted credential's authority is bound to `AEI_RUN_ID` (so completion still
  correlates) and is short-TTL. The runtime holds it **in memory only** (**R2**).
- A durable actor MUST compare the broker-attested `run_id` and `actor_host` with
  its task and trusted actor host before running the handler. These response
  fields are additive: one-shot runtimes may ignore them, and `actor_host` is
  empty for non-actor pull providers.
- `session` is present only for a run with a session, and `session_scope` only
  when that run also has a verified owner. The scope is opaque and binds the
  owner and the run's effective authority. A runtime MUST key any state it
  shares across runs of a session by `session_scope` plus the broker's
  identity, and only when it redeemed at a broker its trusted environment
  names and `session` equals its `AEI_SESSION` (§1.5). These fields are
  additive: a runtime that keeps no session state may ignore them.
- This attestation binds `AEI_RUN_ID`, `AEI_ACTOR_HOST` and the session, not
  `AEI_TASK_REF`, `AEI_PARAMS`, or `AEI_DEADLINE`. The dispatch path must also
  protect task metadata against modification.

### 2.2 `POST {control}/complete` — terminal outcome (seam 3)

The fast path the orchestrator races against the substrate watch and the deadline
backstop.

```http
POST {control}/complete
Authorization: Bearer <run credential>
Content-Type: application/json

{
  "run_id":     "<AEI_RUN_ID>",
  "error":      "",          // empty string = success; non-empty = failure detail
  "timing":     { /* §3 */ },
  "result_ref": ""           // optional opaque pointer to the result; AEI never parses it
}
```

```http
202 Accepted        // always, best-effort
```

- **`run_id` is echoed explicitly**, not inferred from the credential. This keeps
  the ABI uniform across push/pull and env/metadata: the runtime always has
  `AEI_RUN_ID` from the decoder and never has to parse an opaque credential.
- The control plane **MUST authorize**: the `run_id` must match the run the
  credential is bound to. A mismatch is rejected, so a runtime can only complete
  **its own** run.
- **Idempotent (R4).** The callback and the watch/deadline may both fire; the
  outcome is recorded **exactly once**. A duplicate or unknown `run_id` is a
  harmless no-op that still returns `202`. Because a repeat is harmless, the SDK
  retries a failed call (network error, `408`, `429`, `5xx`) with backoff until its
  context ends; any other `4xx` is final. On a durable substrate the callback is the
  only success signal, so a dropped call must not end the run as a timeout. A
  one-shot workload must exit for its provider's watch to see the outcome, so there
  the SDK stops retrying 10s before `AEI_DEADLINE` (one brief attempt once inside
  that margin), including when the app calls `Complete` itself.
- **`result_ref` is an opaque pointer, not payload.** When set, AEI stores it on
  `AgentRun.status.resultRef` for observability and **never parses it** — where the
  actual result lives (a worklist item, an object-store key) is app-defined.

### 2.3 `POST {broker}/vend` — downstream credential (seam 4, optional)

For a runtime that needs a downstream provider credential (a model key, a user's
GitHub token) without holding a standing secret.

```http
POST {broker}/vend
Authorization: Bearer <run credential>
Content-Type: application/json

{ "provider": "github" }
```

```jsonc
// 200 OK
{ "credential": "<bearer>", "token_type": "Bearer", "expires_in": 300 }
```

- The reference controller does not configure vending (`501`). An operator
  enabling it for tenant runs supplies a `ClaimsCredentialSource` that checks
  the verified namespace/app, **nonempty audience**, scopes, subject and
  requested provider before issuing a short-lived credential. A tenant token
  with no audience cannot vend, though it can still complete its run. Legacy
  `CredentialSource.Vend` remains available to direct plane callers with both
  `RunSpec.App` and `RunSpec.AppNamespace` empty; setting either for attribution
  also requires a nonempty audience and claims-aware source for vending.
  Audience and scopes come from signed run claims, not from this request body.
- Any long-lived secret (an OAuth **refresh** token, a root key) stays
  **server-side**; only a short-lived access credential crosses the wire.
- The runtime holds it in memory for the run only and MUST NOT log or persist it
  (**R2**). `vend` and an egress model-gateway are two points on the same
  "credentials-scoped-to-a-run" axis; either satisfies this seam.

---

## 3. Timing schema

Carried on `/complete.timing` and surfaced as `AgentRun.status.timing`. The point
is **launcher-symmetry**: a pod cold-start and a durable-actor resume must land in
one comparable number.

```jsonc
{
  "provisioning_seconds": 0.6,   // dispatch-start → runtime actually working
  "runtime_seconds":     64.6,   // the runtime's own work
  "model_seconds":       60.7,   // the model share (optional)
  "model_calls":         12,     // optional
  "tool_calls":          8,      // optional
  "cost":                { "tokens": 4200 }   // optional
}
```

`provisioning_seconds` is computed **by the runtime** as
`runtime_start − AEI_DISPATCHED_AT`, so an asynchronous pod cold-start (which the
launcher cannot see) and a synchronous actor resume are measured the same way.

A duration the runtime did not measure is **omitted**, not sent as `0`: the
control plane treats an explicit `0` as a measurement (it counts in the
`/metrics` histograms) and an omitted field as no sample. The Go SDK
(`aeiruntime.Timing`) sends a duration when it is positive or its stage is in
`Timing.Measured`, so an empty `Timing` reports no durations and a measured zero
is still sent.

---

## 4. Runtime-authoring rules → ABI mapping

The rules from [design.md](design.md) are consequences of this contract, not
extra burdens:

| Rule | How this ABI enforces / expresses it |
| --- | --- |
| **R1** per-run values ride the dispatch | the *per-run* keys in §1.1; decoder reads metadata-first so durable substrates get them out-of-band, never baked |
| **R2** no credential at rest | only a short-TTL credential **or** single-use ticket is injected; downstream secrets are vended (§2.3), never injected; persisting/snapshotting providers MUST use the ticket |
| **R3** multiplex-safe or declare | the decoder yields a fresh `RunSpec` per run; the runtime MUST NOT retain cross-run globals, else declare `runtimeLifecycle: perRun` |
| **R4** idempotent completion | `/complete` returns `202`, SDK retries failed calls, deadline backstop; server records once |

---

## 5. Runtime SDK surface (Go, illustrative)

The SDK (one per language, Go first) encodes §1–§4 so the runtime author writes
business logic, not boilerplate. This is the generic replacement for a reference
implementation's `RunParams` / `ParamsFromEnv` / `ReportCompletion`.

```go
package aeiruntime // github.com/…/aei-runtime-go

// RunSpec is the runtime's view — a subset of the dispatch RunSpec. Isolation and
// the identity request are dispatch-side and never reach the runtime; the
// credential they produced arrives out-of-band (redeemed or injected).
type RunSpec struct {
    RunID        string
    TaskRef      string
    Parameters   map[string]string // decoded from AEI_PARAMS; app-defined
    DispatchedAt time.Time
    Deadline     time.Time // zero if AEI_DEADLINE absent
}

// Load runs the one decoder (metadata-first, env-fallback), redeems AEI_RUN_TICKET
// if present, and returns a Runtime that holds the run credential ephemerally.
// metadata is nil for a workload substrate; non-nil for a durable/A2A one.
func Load(ctx context.Context, getenv func(string) string, metadata map[string]string) (*Runtime, error)

type Runtime struct { /* control + broker URLs, run credential (in memory only), runID */ }

func (r *Runtime) Spec() RunSpec

// Vend brokers a short-lived downstream credential (seam 4). The result is held
// in memory for the run only; never log or persist it.
func (r *Runtime) Vend(ctx context.Context, provider string) (Credential, error)

// Complete reports the terminal outcome (seam 3), optionally with an opaque
// result_ref the platform stores on status.resultRef but never parses. Retries a
// failed delivery until ctx ends; the platform records the first outcome only.
func (r *Runtime) Complete(ctx context.Context, runErr error, t Timing, resultRef string) error

// SetModelTiming records the run's model share (seconds waiting on the model,
// model calls, tool calls) for the completion report Main sends when fn returns.
// Safe from any goroutine; each call replaces the last (send a running total).
func (r *Runtime) SetModelTiming(seconds float64, modelCalls, toolCalls int)

// Main is the "little boilerplate": Load → run(fn) under the deadline → Complete.
// A workload's entrypoint is one line: aeiruntime.Main(os.Getenv, nil, myWork).
func Main(getenv func(string) string, metadata map[string]string,
    fn func(context.Context, *Runtime) error)
```

`Main` sends **one** completion report per run, on either lifecycle (one-shot or
the durable serve loop), carrying the provisioning and runtime timing it measures
itself plus whatever `fn` recorded with `SetModelTiming`. So an app that wants its
model seconds, model calls and tool calls reported calls `rt.SetModelTiming`
before `fn` returns and never calls `Complete` itself:

```go
func myWork(ctx context.Context, rt *aeiruntime.Runtime) error {
    stats, err := review(ctx, rt) // the app's own model/tool loop
    rt.SetModelTiming(stats.ModelSeconds, stats.ModelCalls, stats.ToolCalls)
    return err
}
```

A call marks the model stage measured (§3), so a run that made no model calls
sends `model_seconds: 0` instead of omitting it; a run that never calls it omits
`model_seconds`. Seconds that are negative, NaN or infinite are not a measurement
and leave `model_seconds` omitted, so a bad value cannot make the report
unencodable. The counts are clamped at `0`, and a zero count is omitted on the
wire (`model_calls` / `tool_calls` are sent only when positive). The wire format
of `/complete` is unchanged — this only fills fields of the timing object (§3)
the SDK already sends.

The same numbers appear under different names depending on where they are read:

| Where | Fields | A measured zero |
| --- | --- | --- |
| `/complete` request body (this ABI) | `model_seconds`, `model_calls`, `tool_calls` | `model_seconds: 0` sent; zero counts omitted |
| controller metrics (aggregate; dispatch API runs only) | `aei_run_duration_seconds{stage="model"}`, `aei_run_model_calls_total`, `aei_run_tool_calls_total` | counts as a `model` histogram sample in its task/phase/provider series; a zero count adds nothing |
| `AgentRun.status.timing` | `modelSeconds`, `modelCalls`, `toolCalls` | **omitted** (the fields are `omitempty`), indistinguishable from unmeasured |
| dispatch API `GET /runs/{id}` → `timing` | `modelSeconds`, `modelCalls`, `toolCalls` | always present, `0` whether measured or not |

So for a **particular run**, only its `/complete` payload tells a measured zero
from an unmeasured stage; neither `AgentRun` nor the dispatch API keeps that
distinction. The metrics keep it only in aggregate: the histogram is labeled by
`task_ref`, `phase`, `provider` and `stage`, with no run id, so a measured zero
adds a `model` sample to its series without saying which run sent it. The
metrics also cover only runs dispatched through the dispatch API; runs the
`AgentRun` reconciler launches do not reach the metrics observer.

Calling `Complete` from `fn` remains possible — it is the way to publish a
`result_ref` — but the platform records only the **first** report (R4), so the
SDK's own report that follows is a duplicate that changes nothing, and on a
capacity-capped durable actor that duplicate's delivery keeps the run's
concurrency slot (`AEI_MAX_CONCURRENT_RUNS`) occupied until it is acknowledged.
Prefer `SetModelTiming` for timing; the run's slot is then freed as soon as the
single report is acknowledged.

A durable (A2A) entrypoint passes the message metadata instead of `nil`; the same
`fn` runs unchanged. That single difference — `nil` vs. a metadata map — is the
*only* place the substrate leaks, and it is confined to the entrypoint, never the
business logic.

---

## 6. Worked example — one run, two substrates, one decoder

The same run (say, a `github-gofer` "converse" turn on PR 4127), dispatched two
ways. **Nothing in the runtime's business logic differs.**

**Push, via a Sandbox (env transport):**

```
AEI_RUN_ID=run-abc
AEI_TASK_REF=worklist://item/pr-4127
AEI_PARAMS={"kind":"converse","itemId":"pr-4127","provider":"github"}
AEI_RUN_CREDENTIAL=<bearer>          # push: token rides the dispatch
AEI_DISPATCHED_AT=1789000000000
AEI_CONTROL_URL=https://gofer.team-a.svc/aei/v1alpha1
# AEI_BROKER_URL unset ⇒ /redeem + /vend also use AEI_CONTROL_URL (co-located)
```

**Pull, via a durable A2A actor (metadata transport):**

```jsonc
// message metadata (per-run); AEI_CONTROL_URL comes from the actor's frozen env
{
  "AEI_RUN_ID":       "run-abc",
  "AEI_TASK_REF":     "worklist://item/pr-4127",
  "AEI_PARAMS":       "{\"kind\":\"converse\",\"itemId\":\"pr-4127\",\"provider\":\"github\"}",
  "AEI_RUN_TICKET":   "tkt-once",     // pull: a single-use ticket, not the token
  "AEI_DISPATCHED_AT":"1789000000000"
}
```

In both cases the runtime calls `Load(...)`, gets an identical `RunSpec`, `Vend`s
the `github` credential when it needs live PR context, does the model turn, writes
its result through its **own** app API, and calls `Complete`. The pull case adds
exactly one hidden hop — `Load` redeems `tkt-once` at `{broker}/redeem` before
returning — and the business logic never sees it.

---

## 7. Migration map — reference `ZZ_*` → generic `AEI_*`

For the extraction, the translation is mechanical. App nouns collapse into the
opaque `AEI_PARAMS`; a downstream secret becomes a `vend` call.

| zumble-zay `ZZ_*` | AEI generic | Note |
| --- | --- | --- |
| `ZZ_JOB_TYPE` | `AEI_PARAMS.kind` | app payload — opaque to AEI |
| `ZZ_ITEM_ID` | `AEI_PARAMS.itemId` | app payload |
| `ZZ_PROVIDER` | `AEI_PARAMS.provider` | app payload; also the `vend` argument |
| `ZZ_BASE_URL` | `AEI_CONTROL_URL` | now versioned; hosts `/complete` (and `/redeem` `/vend` unless `AEI_BROKER_URL` splits them out) |
| `ZZ_JOB_TOKEN` | `AEI_RUN_CREDENTIAL` | push path |
| `ZZ_JOB_TICKET` | `AEI_RUN_TICKET` | pull path |
| `ZZ_DISPATCHED_AT` | `AEI_DISPATCHED_AT` | unchanged in spirit |
| *(run id in token `jid`)* | `AEI_RUN_ID` | **now explicit**, not inferred from the credential |
| `ZZ_AI_ENDPOINT` / `ZZ_AI_MODEL` | `AEI_PARAMS.*` or app static env | app config, not AEI's concern |
| `ZZ_AI_TOKEN` (secret, injected) | **removed → `POST /vend {provider:"model"}`** | no downstream secret at rest |
| `POST /agent/complete` | `POST {control}/complete` | `run_id` explicit in body |
| `POST /agent/token` (redeem) | `POST {broker}/redeem` | same single-use semantics |
| `POST /agent/credentials/{p}` | `POST {broker}/vend` | provider in the body |

The two substantive changes the extraction introduces — **explicit `run_id`** and
**vend-instead-of-inject for downstream secrets** — are the two places the generic
ABI is deliberately cleaner than the app-shaped original, and both fall out of the
tenets rather than being invented here.

---

## Resolved decisions

Settled after review; recorded so the rationale survives.

- **`AEI_PARAMS` shape — one JSON string.** A single JSON object encoded as a
  string keeps AEI's reserved surface minimal and gives the app exactly one decode
  site. (Considered a nested metadata object; rejected as more surface for no gain.)
- **Deadline — absolute unix-millis (`AEI_DEADLINE`).** Robust to dispatch
  latency and symmetric with `AEI_DISPATCHED_AT`. It is the control plane's own
  cutoff (`RunSpec.DeadlineAt`), fixed before dispatch, so the runtime stops by the
  instant the plane would record a timeout. (Considered a seconds budget;
  rejected as ambiguous once dispatch latency is non-trivial.)
- **Result pointer — an opaque `result_ref` on `/complete`.** Carried for
  `status.resultRef` observability and **never parsed**; where the result lives is
  app-defined, so a pointer does not breach payload opacity.
- **Broker addressing — split, defaulting to collapsed (B-with-default).**
  `/redeem` + `/vend` live on `AEI_BROKER_URL`, optional and defaulting to
  `AEI_CONTROL_URL`. Co-located deployments inject one URL; a shared or
  separately-hardened broker injects both with no ABI change. The wire mirrors the
  Contract 1 / Contract 3 boundary and matches the class model, where
  `AgentProviderClass.identityIssuer` is already distinct from the provider
  endpoint; it also enables least-privilege egress separation for the broker.

## Remaining open questions

- **Broker audience.** With a *separately-hardened* broker (its own trust domain),
  should the run credential carry a distinct `AEI_BROKER_AUDIENCE`, or is a single
  `AEI_AUDIENCE` valid at both planes sufficient? Co-located needs one; a split
  trust domain may want two. Deferred to the Contract 3 sub-spec (Phase 6).
