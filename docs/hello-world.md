# Hello, World! on AEI — Go and Python

*A concise, end-to-end demonstration: spawn "Hello, World!" as an agentic run that
wraps an LLM conversation, in **either** Go or Python, and read the reply back —
then operationalize it on Kubernetes over agent-sandbox and Agent Substrate (ate),
with agentgateway fronting the model. The point is how little the **app developer**
writes; identity, permissions, and isolation are the platform's job.*

Everything below is real code in this repo. See the "What this maps to" table at
the end for the exact files.

---

## Two personas, and they're independent

| Persona | Writes | Uses |
| --- | --- | --- |
| **App developer** | dispatches a run, reads the result | the app SDK ([`sdks/go`](../sdks/go), [`sdks/python`](../sdks/python)) |
| **Runtime author** | the agent that wraps the LLM | the runtime SDK ([`aeiruntime`](../aeiruntime)) |

The app's language and the runtime's language are **independent** — a Python app
can dispatch a run whose runtime is the Go agent below. The app never imports a
provider or a Kubernetes client; the runtime never imports a provider either. The
two halves meet only at the wire (the dispatch API and the `AEI_*` runtime ABI).

---

## 1. The app — `func main` in both languages

The app does two things: **dispatch** a run and **wait** for it. No per-run
Kubernetes object is created; a run is an HTTP call that returns an id.

### Python

```python
from aei import AeiClient, AgentRunSpec, Identity

client = AeiClient(endpoint="http://aei-controller.aei-system.svc:8081", app="hello")
run_id = client.dispatch(AgentRunSpec(
    task_ref="prompt://hello",
    parameters={"prompt": "Say hello"},
    identity=Identity(subject="user:1", scopes=["model:invoke"]),
    timeout_seconds=60,
))
result = client.wait(run_id)                 # tracks lifecycle only
print(result.phase, result.result_ref)       # Succeeded  store://hello/<run_id>
# reading result_ref from the app's store yields "Hello, World!"
```

### Go

```go
package main

import (
	"context"
	"fmt"
	"time"

	aeiapp "github.com/jackfrancis/agent-execution-interface/sdks/go/aeiapp"
)

func main() {
	c := aeiapp.New("http://aei-controller.aei-system.svc:8081", "hello")
	runID, err := c.Dispatch(context.Background(), aeiapp.Spec{
		TaskRef:        "prompt://hello",
		Parameters:     map[string]string{"prompt": "Say hello"},
		Identity:       aeiapp.Identity{Subject: "user:1", Scopes: []string{"model:invoke"}},
		TimeoutSeconds: 60,
	})
	if err != nil {
		panic(err)
	}
	res, _ := c.Wait(context.Background(), runID, 2*time.Second)
	fmt.Println(res.Phase, res.ResultRef) // Succeeded  store://hello/<run_id>
}
```

That is the **entire** app-developer surface. Both target the same dispatch API,
which the controller serves on its own port (8081), apart from the runtime ABI on
8080.

The bearer is a ServiceAccount token minted for the dispatch audience,
`aei-dispatch`. Project one into the app's pod and point the SDK at it with
`AEI_DISPATCH_TOKEN_PATH` (or `token_path=` / `aeiapp.WithTokenPath`). Without
it the SDKs send the pod's default ServiceAccount token, which dispatch refuses.
Label the pod `agents.x-k8s.io/dispatch-client: "true"` as well: AEI's
NetworkPolicy admits only pods with that label to the dispatch port.

```yaml
# in the app's Deployment pod template
metadata:
  labels:
    agents.x-k8s.io/dispatch-client: "true"
spec:
  containers:
    - name: app
      env:
        - name: AEI_DISPATCH_TOKEN_PATH
          value: /var/run/secrets/aei/token
      volumeMounts:
        - name: aei-dispatch-token
          mountPath: /var/run/secrets/aei
          readOnly: true
  volumes:
    - name: aei-dispatch-token
      projected:
        sources:
          - serviceAccountToken:
              path: token
              audience: aei-dispatch
              expirationSeconds: 3600
```

The kubelet rotates the token in place, and the SDKs re-read it on every request.
If a configured path cannot be read (say the volume is not mounted), the call fails
with that path and the OS error (`aeiapp.ErrTokenFile`, Python `TokenFileError`)
instead of sending no token.

---

## 2. The runtime — the agent that says hello

A separate image (the "runtime author" persona), built once and reused across
substrates and app languages. The runtime SDK reduces it to: read the run, call
the model, report where the result landed.

```go
package main

import (
	"context"
	"os"

	"github.com/jackfrancis/agent-execution-interface/aeiruntime"
)

func main() {
	// Main decodes the RunSpec and resolves the run credential (redeeming a pull
	// ticket if the substrate uses one), runs fn under the deadline, and reports
	// completion — the whole ABI in one call.
	aeiruntime.Main(os.Getenv, nil, func(ctx context.Context, rt *aeiruntime.Runtime) error {
		prompt := rt.Spec().Parameters["prompt"]

		// Wrap an LLM conversation: reach the model via agentgateway or a vended
		// credential (§3), so no standing model key is on this runtime. (chat/save = app code.)
		reply, err := chat(ctx, rt, prompt) // → "Hello, World!"
		if err != nil {
			return err
		}

		// AEI carries lifecycle, not payload: write the reply to the app's store,
		// then report where it landed. result_ref is an opaque pointer AEI never reads.
		ref := save(rt.Spec().RunID, reply)
		return rt.Complete(ctx, nil, aeiruntime.Timing{}, ref)
	})
}
```

**Receiving output.** AEI standardizes *lifecycle*, not *payload*: the runtime
writes "Hello, World!" to the app's own store and reports a `resultRef`; the app's
`wait()` returns that pointer and the app dereferences it. AEI never sees the
greeting — which is exactly why it works for any payload, model, or store.

---

## 3. Operationalize on Kubernetes — one app, swappable substrates

Two long-lived objects, created once. The app object never changes when the
substrate does.

### The app registration (identical for every substrate)

```yaml
apiVersion: agents.x-k8s.io/v1alpha1
kind: AgentApp
metadata: { name: hello, namespace: hello }
spec:
  providerClassName: isolated
  dispatchers: [hello]            # the ServiceAccount the app Deployment runs as
  identity:
    audience: hello-agent
    maxScopes: [model:invoke]     # the ceiling; a run may request no more
```

`providerClassName` names an **`AgentProviderClass` by name only**. The class is
**cluster-scoped**, so there is no namespace to match and no naming convention
linking the two objects — any `AgentApp`, in any namespace, may name any class
(here `isolated`); an empty value selects the cluster default (annotated
`is-default-class`). Naming a class is not permission to use it: the class refuses
every run from a namespace/app its admin-owned `tenants` list does not include. The relationship is **N:1 — one app resolves to exactly one
class, never 1:many**: `providerClassName` is a single value the dispatch request
cannot override, while many `AgentApp`s may share one class. An app that needs two
substrates uses **two `AgentApp`s** (or two classes) — a single `AgentApp` cannot
fan out to both.

### The substrate bindings (admin-owned) — both can coexist

Operators name a class for the trait an app cares about (like a `StorageClass` or
`RuntimeClass`), never after the provider — the name is the stable indirection.

**`isolated`** — backed by agent-sandbox: an isolated, single-pod workload per run
(gVisor/Kata):

```yaml
apiVersion: agents.x-k8s.io/v1alpha1
kind: AgentProviderClass
metadata: { name: isolated, annotations: { agents.x-k8s.io/is-default-class: "true" } }
spec:
  provider: agent-sandbox
  parameters:
    namespace: hello
    image: registry.example/hello-runtime:v0     # the aeiruntime agent image (§2)
    serviceAccount: hello-runtime
    controlURL: http://aei-controller.aei-system.svc:8080/aei/v1alpha1
  tenants:                         # who may use this class at all
    - namespace: hello
      app: hello
  placement:
    serviceAccounts: [hello-runtime]   # a named runtime ServiceAccount is an explicit opt-in
  identityGrants:
    - namespace: hello
      app: hello
      audiences: [hello-agent]
      maxScopes: [model:invoke]
      subjects: ["user:1"]
  defaultIsolationClass: gvisor
  capabilities: [ASYNC]
```

**`durable`** — backed by Agent Substrate (ate): a durable, multiplexed,
snapshotted actor; dispatch is an A2A message through the atenet-router, no
workload per run:

```yaml
apiVersion: agents.x-k8s.io/v1alpha1
kind: AgentProviderClass
metadata: { name: durable }        # a non-default class; apps opt in by name
spec:
  provider: agent-substrate
  parameters:
    routerURL: http://atenet-router.ate-system.svc.cluster.local
    actor: aei-runtime            # standing actor, scoped to the run's namespace
    atespace: aei
    controlURL: http://aei-controller.aei-system.svc:8080/aei/v1alpha1
  tenants:
    - namespace: hello
      app: hello
  placement:
    allowUnverified: true          # ate, not AEI, places the actor's worker
  identityGrants:
    - namespace: hello
      app: hello
      audiences: [hello-agent]
      maxScopes: [model:invoke]
      subjects: ["user:1"]
  capabilities: [ASYNC, PULL_CREDENTIAL, DURABLE]
```

**Both classes coexist; an app names one** (`providerClassName: isolated`, above).
Moving an app to the durable substrate is a one-field edit — either the *app*
re-selects (`providerClassName: durable`) or the *operator* repoints a class's
`spec.provider`. Either way both `func main`s and the runtime image are untouched —
the runtime can't tell which substrate launched it. Note `durable` advertises
`PULL_CREDENTIAL`: because an actor's RAM is snapshotted, AEI mints a single-use
**ticket** instead of a live token, which the runtime redeems before working — the
same runtime code, no change.

**Durable actor-name migration.** Namespaced runs now route to a namespace-scoped
actor, template and snapshot path, even when the class names a literal actor.
This prevents two tenants with the same app name from sharing a standing runtime.
With AEI-managed provisioning, give the app a digest-pinned image and configure
`snapshotLocation`; the controller creates the new actor and snapshot on warm-up
or first dispatch. A previously warm actor starts cold under its new name; retire
the old actor only after its runs finish. For actors provisioned out of band,
derive the new router name before upgrading:

1. `template` is the full, **unexpanded** `actorHost` override if set, otherwise
   `actor` (default `aei-runtime` when unset). Replace `{app}` and `{session}`
   with the lowercased DNS-label-safe form of their values (an empty value uses
   `aei-runtime`). For `actorHost`, scope only the expanded first DNS label and
   preserve its remaining suffix; for `actor`, scope the expanded actor label.
2. Hash the bytes `namespace + NUL + template`, then append `NUL + raw app` if
   `template` contains `{app}`. If `template` contains `{session}`: for a
   session-less run append a single `NUL`; for a run with a session, prepend
   the bytes `0x01 + "aei-owner-session-v1" + NUL` to the whole input and
   append `NUL + aei.SessionScope(namespace, app, subject, session)`, which
   binds the session to its owner (docs/runtime-abi.md §1.5). The full
   `actorHost` template **including its suffix** is the hash input, not just
   its first label. Encode the first 12 SHA-256 bytes as 24 lowercase hex
   characters.
3. Sanitize `<namespace>-<expanded first label>`: lowercase, replace runs of
   non-`[a-z0-9-]` with `-`, trim outer hyphens, truncate to 63 characters and
   trim again. If empty use `aei-runtime`; if longer than 38, truncate to 38
   and trim outer hyphens. Append `-` and the hash. For `actorHost`, append the
   preserved DNS suffix; otherwise append `.<atespace>.<dnsSuffix>`.

**Per-session actor migration.** A `{session}` actor name is now keyed by the
session's owner (namespace, app and delegated subject), so each existing
per-session actor of a run with a session gets a new name and starts cold on
its next turn; session-less runs keep their names. For namespaced runs the new
names use a distinct hash input, so none can equal a pre-upgrade name and
reuse its snapshot. Retire the old per-session actors once their runs finish.

Namespace-free `{session}` actors need one more step. Their pre-upgrade names
were the caller's expanded labels, which could take any form, including one
that already ends in a hash-like suffix. A legacy actor whose label equals a
new owner-scoped name would therefore be reused, snapshot included, and the
spelling of a name cannot tell a legacy actor from a new one. For each class
that uses `{session}` and serves namespace-free runs:

1. **Pause and drain.** Stop dispatching namespace-free runs to the class and
   wait for in-flight runs to finish writing their snapshots. Keep legacy
   dispatch and provisioning off until the upgraded controller is serving the
   class, so no new legacy actor appears after the next step.
2. **Clear the old actors** in one of these ways:
   - **From a trusted inventory.** Record the actors and their snapshots that
     exist in the class's atespace. Take this record from the ate-api or your
     provisioning records, not from actor names. Retire every per-session actor
     in it, delete its snapshots, and do not recreate those names afterward.
   - **Without an inventory, managed provisioning.** Point the class at fresh
     locations that held no pre-upgrade actor: a new `atespace`, a new
     `templateNamespace` and a new `snapshotLocation`.
   - **Without an inventory, `actorHost` override.** Those settings do not
     move a class with `actorHost`: the router uses the override as given and
     the provider provisions nothing. Give `actorHost` a fresh routing
     destination that no pre-upgrade actor serves, and provision its templates
     and snapshots out of band in clean locations.
3. **Upgrade, then resume** dispatch to the class. Retire the old locations
   once nothing routes to them.

A namespace-free run with a session but no owner (no app or subject) is
refused under a `{session}` class.

Runs with no namespace (direct `control.Plane` callers) retain their old actor
names, except that a run with a session under a `{session}` template gets the
owner-scoped name above (steps 2 and 3 with an empty namespace). Apart from
that, namespace-free routing pools by template alone, so use it only within a
single trust domain. Namespaced `AgentRun`s and `AgentApp`s do not silently
fall back to a cross-tenant legacy actor.

An empty app image means "use the standing actor as provisioned" rather than
asserting an image digest. This also permits another app in the same namespace
to use a literal shared actor without supplying an image. A nonempty image must
match the actor's immutable template; it cannot replace that image in place.

**Changing an app image digest.** The actor/template is immutable and bound to
its first image; editing `AgentApp.spec.image` alone is rejected, not an
in-place upgrade. For a rolling migration, create a new admin class with a
versioned actor template and the same infrastructure settings. Version the
template by adding a suffix and keep its routing tokens: `{app}` becomes
`{app}-v2`, and `{app}-{session}` becomes `{app}-{session}-v2`, so sessions keep
actors of their own. Like any class, the new one lists the app in its `tenants`,
and as an agent-substrate class it sets `placement.allowUnverified: true`. An app
whose runs request an identity (this app's `hello-agent` audience) also needs its
approved `identityGrants` entry copied from the old class, or every dispatch to
the new class is refused with 403. Update the app's image digest and `providerClassName` together after
draining or pausing new dispatch; warm and verify the newly named actor and
snapshot before retiring the old actor. Its new name gives it a separate
snapshot path and avoids deleting a still-running actor. To reuse the same actor
name instead, first drain its runs, retire the actor, immutable template and
snapshot, and restart the controller to clear its cached launcher/ensure state
before re-provisioning. An `actorHost` override is provisioned out of band, so
its replacement must also be created by the operator.

When AEI auto-provisions a durable actor, it reads the app image's entrypoint
from a registry over direct HTTPS egress. Internal/private registries (including
kind's localhost registry) require an administrator-set `AEI_REGISTRY_REWRITE`;
the controller does not use HTTP proxy environment variables for these reads,
because a proxy would bypass its destination checks. Registry auth realms and
redirects cannot reach internal or metadata addresses, except the same explicit
rewrite origin. Public HTTPS registries and separate public HTTPS token services
continue to work without configuration. Registry and realm hostnames, including
rewrite configuration, must be ASCII; use punycode for internationalized names.

Before upgrading a proxy-only cluster, provide an operator-managed registry
gateway reachable directly from the controller and rewrite each affected image
registry to its gateway endpoint. The gateway must handle upstream proxy access
and serve the registry v2 API. If an internal registry delegates token or blob
requests to another internal service, front those requests at the same rewritten
origin; separate rewrites do not authorize cross-origin internal requests.
The resolver rejects manifest/config JSON above 16 MiB and token JSON above
1 MiB; check unusually large registry responses before upgrading.

**Durable actor-authentication rollout.** The actor's trusted `AEI_ACTOR_HOST`,
`AEI_CONTROL_URL` and optional `AEI_BROKER_URL` are fixed in its ActorTemplate
environment; incoming metadata cannot redirect redemption or completion. New
actors require a runtime image built with the updated aeiruntime SDK. Existing
ActorTemplates are immutable: after in-flight runs finish, rebuild/recreate old
actors and their snapshots with that image and trusted configuration before
upgrading their controller dispatch. The provider rejects stale managed templates
instead of silently reusing them. For out-of-band actors, set those three config
keys yourself and rebuild the actor; task metadata endpoint URLs must match the
configured strings exactly after trimming trailing slashes. Equivalent DNS names
do not match. Allow the controller's ate-api identity to read Actors (GetActor)
as well as create them; it verifies their actual template before dispatch.
Restrict router ingress while retiring older actors. One-shot
runtime injection and the existing `/redeem` request remain unchanged; the
response adds the run and actor attestation fields.

For AEI-managed durable actors, the controller verifies ate-api's TLS certificate
before sending its ServiceAccount bearer. The default trusts ate's live
`servicedns.podcert.ate.dev/identity` ClusterTrustBundles (including the
`v1beta1` API on older supported clusters); apply the optional
`controller/config/rbac/agent-substrate.yaml` before upgrading the controller and
ensure ate's podcertcontroller has published a live bundle. If ate-api uses a
different CA or DNS name, mount its PEM CA into the controller and set the
administrator-owned class parameters `ateApiCAFile` and `ateApiServerName`.
Trust roots are reloaded for each new TLS handshake, including reconnects after
CA rotation; a connection already established remains open until it reconnects.
Provisioning fails closed when trust is unavailable; existing installations
using unverified pod certificates need this trust setup before the upgrade.

### agentgateway — the model egress (optional)

Neither substrate lets the runtime hold a *standing* model key; how it reaches the
model has two composable options (design.md, Contract 3), and **agentgateway is one
of them, not required**:

- **agentgateway** (used above) — an in-cluster AI gateway holds the provider key
  and is the egress point. The runtime calls it authorized by its run credential
  and **never sees the key at all**; the gateway also centralizes egress policy,
  rate limits, and model observability.
- **`vend`, no gateway** — the runtime brokers a short-lived model credential at
  run time (`rt.Vend(ctx, "openai")` → the control plane's `/vend`, backed by an
  app-supplied credential source), holds it in memory for the run only (R2), and
  calls the model provider directly. No extra infrastructure component.

Use whichever fits. For an **isolated/ephemeral** runtime, `vend` is the simplest —
the short-lived key lives only for the run. For the **durable, snapshotted** actor,
prefer agentgateway: a vended key could sit in the actor's RAM at checkpoint time,
whereas the gateway keeps the key off the runtime entirely — the model-credential
analog of why the `durable` class uses a pull-ticket for its run credential.

```mermaid
flowchart LR
  subgraph app_ns["namespace: hello"]
    APP["app (Go or Python)<br/>Dispatch / Wait"]
    STORE["app result store"]
  end
  subgraph aei["aei-system"]
    D["AEI controller<br/>dispatch API + control plane"]
  end
  AA["AgentApp: hello (1 object)"]
  APC["AgentProviderClass (cluster)<br/>isolated → agent-sandbox<br/>durable → agent-substrate"]
  RT["runtime (aeiruntime image)"]
  AG["agentgateway<br/>(holds the model key)"]
  LLM["LLM provider"]

  APP -->|"POST /dispatch (SA token)"| D
  AA -. authorizes .-> D
  APC -. selects substrate .-> D
  D -->|"agent-sandbox: Sandbox │ agent-substrate: A2A"| RT
  RT -->|"model call (run credential)"| AG --> LLM
  RT -->|"/complete + result_ref"| D
  RT -->|"Hello, World!"| STORE
  D -->|"GET /runs/{id}"| APP
  APP -->|"read result_ref"| STORE
```

---

## 4. Identity, permissions, isolation — who owns what

The recurring theme: the **app developer's** column is nearly empty.

| Concern | Owner | What the app developer does |
| --- | --- | --- |
| **Run identity** (per-run credential) | AEI control plane mints it — scoped, short-TTL, audience-bound | nothing (declares `maxScopes` once) |
| **Who may dispatch** | AEI validates the caller's SA token (TokenReview) against `AgentApp.dispatchers` | list the app's ServiceAccount once |
| **Permissions** (least privilege) | AEI enforces `requested ⊆ maxScopes`, mint-time | pass the scopes a run needs |
| **Model credential** | **agentgateway** holds the key, *or* the runtime `vend`s a short-lived one (§3) — never a standing key, either way | nothing |
| **Isolation** | admin's `AgentProviderClass` (`isolationClass` → gVisor/Kata/actor); the provider satisfies it | nothing |
| **Substrate choice** | admin (`AgentProviderClass.provider`) | nothing — the app never names a substrate |
| **Credential at rest** | AEI's pull-ticket for snapshotting substrates; the runtime holds creds in memory only | nothing |

Net: to ship this Hello World, the app developer writes **one `func main`** and
**one `AgentApp`** (a ServiceAccount name + a scope ceiling). Minting, isolation,
substrate selection, and the model key are all handled below the app.

---

## What this maps to (real code today)

| Piece | Where | Status |
| --- | --- | --- |
| Python app SDK | [`sdks/python`](../sdks/python) | ✅ |
| Go app SDK | [`sdks/go`](../sdks/go) | ✅ |
| Runtime SDK (Go) | [`aeiruntime`](../aeiruntime) | ✅ |
| agent-sandbox provider | [`providers/agentsandbox`](../providers/agentsandbox) | ✅ |
| agent-substrate provider | [`providers/substrate`](../providers/substrate) | ✅ |
| Dispatch API + control plane | [`control`](../control), [`controller`](../controller) | ✅ |
| agentgateway | external (an in-cluster AI gateway) | integration point |
| Python **runtime** SDK | — | follow-up (the Go runtime is language-agnostic over the wire) |
| `chat()` / `save()` | app code (LLM client + result store) | app-defined; AEI carries neither |

See [dispatch-plane.md](dispatch-plane.md) for the app→platform wire,
[runtime-abi.md](runtime-abi.md) for the runtime→platform wire, and
[design.md](design.md) for the three contracts.
