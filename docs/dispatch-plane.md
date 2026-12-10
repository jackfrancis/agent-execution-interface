# AEI dispatch plane (v1alpha1)

*A sub-spec of [design.md](design.md). It concretizes how an app dispatches at
scale — thousands of runs — without one Kubernetes object per run. It sits beside
[runtime-abi.md](runtime-abi.md): that spec is the runtime→platform wire, this one
is the app→platform wire.*

**Status:** draft for comment. The shape is what we are trying to hold fixed.

---

## The problem

The `AgentRun` CRD ([design.md](design.md), the declarative surface) is one
object per run, stored in etcd. That is the right surface for a *human* declaring
a run (GitOps, `kubectl`, audit) and for low/moderate volume. It does **not**
scale to thousands of runs per app: etcd is a consistent config store, not a
job queue, and an object-per-invocation means write amplification, watch fan-out
to every controller, the 1.5 MB object cap, and a permanent TTL/archival tax.
This is the lesson Tekton/Argo learned with a `TaskRun`/`Workflow` per run.

## The model: one engine, two ingresses

There is exactly **one** dispatch engine — `control.Plane` ([../control](../control)).
The CRD is not a second engine; the reconciler is a *watch adapter* that turns an
`AgentRun` into a `Plane` call. The **data plane** is a second, request-driven
adapter over the same engine, and it is the app surface at scale:

| Ingress | Persona | Per-run object | Use |
| --- | --- | --- | --- |
| `AgentRun` CRD (watch adapter) | human / GitOps | one etcd object | declarative, low volume, audit |
| **dispatch plane** (this spec) | app SDK | **none** | programmatic, high volume |

The app SDK targets the data plane. The CRD stays as an optional adapter; both
reach the same providers, so nothing about the runtime, the credential mint, or
completion differs between them (the portability invariant holds one level up).

## Objects: one per app, not one per run

The only durable object is a per-app registration — **`AgentApp`** (namespaced,
[../controller/api/v1alpha1/agentapp_types.go](../controller/api/v1alpha1/agentapp_types.go)):

```yaml
apiVersion: agents.x-k8s.io/v1alpha1
kind: AgentApp
metadata: { name: pyfer, namespace: team-a }
spec:
  providerClassName: standard          # which class runs dispatch to; empty → default
  dispatchers: [pyfer]                  # ServiceAccounts allowed to dispatch as this app
  identity:
    audience: pyfer-agent               # the app fixes the minted-credential audience
    maxScopes: [signals:read, metadata:write]   # the ceiling; a run may narrow, never widen
```

One `AgentApp` fronts every run the app dispatches. Runs themselves are **not**
objects — they exist only as in-memory state on the control plane, addressable by
the id `/dispatch` returns.

<a id="class-use-and-placement"></a>**Class use and placement.** A tenant chooses its
class by name, and the class decides where the tenant's image runs, so the
administrator decides who may use each class at all. The class's `tenants` list is
checked at both ingresses (`AgentRun` reconcile and `/dispatch`, and when an
`AgentApp` warms a durable actor) for every run, including one that requests no
identity. A class with no `tenants` refuses every run.

```yaml
spec:
  tenants:
    - namespace: team-a            # declarative AgentRuns in team-a (no app)
    - namespace: team-a
      app: pyfer                   # AgentApp team-a/pyfer
    - namespace: team-b
      app: "*"                     # every AgentApp in team-b, and its AgentRuns
  placement:                       # optional, explicit opt-ins; see below
    protectedNamespaces: []
    serviceAccounts: []
    allowUnverified: false
```

`namespace: "*"` matches every namespace; it is an explicit choice to open the
class to all tenants. Separately, AEI refuses to place a tenant run in a protected
namespace (`aei-system`, `kube-system`, `kube-public`, `kube-node-lease` and the
controller's own namespace) or under a named ServiceAccount, because AEI cannot see
what that ServiceAccount is bound to. It checks the class's `namespace`,
`templateNamespace` and `serviceAccount` parameters, and where the provider runs a
run after expanding an `{app}` template for it, since the tenant names the app. A
class that really must do either lists the namespace or ServiceAccount by name in
`placement`. Refusals tell the tenant only that the class or its placement is not
permitted; the controller log has the class and placement.

A placement AEI cannot verify is refused too, unless the class sets
`placement.allowUnverified: true`. That covers a provider that hands runs to
workloads it does not create, such as agent-substrate's standing actors (ate
chooses their workers' namespace and ServiceAccount), and any provider that does
not report where it places runs (`aei.Placer`): such a provider may choose a
namespace internally whatever its parameters say. A provider that puts nothing on
the cluster at all reports `Placement.OffCluster` and needs no opt-in. Neither the
opt-in nor `OffCluster` waives the checks on the class's parameters as written. The checks run against
the same class revision the run's launcher was built from: a class edited between
the checks and the launch is resolved again rather than dispatched with its old
settings.

**Upgrading.** This policy fails closed: an existing class has no `tenants`, so
after the upgrade it refuses every run until an administrator lists who may use
it. `make preflight` lists what would be refused, and `make deploy` stops while
anything would be ([upgrading.md](upgrading.md) has the whole order). Install the
new CRDs, add the entries (`make allow-tenant CLASS=<class>
TENANT_NS=<namespace> [TENANT_APP=<app>]`, or edit the class), then upgrade the
controller. A class that places runs in `aei-system` (the old `k8s-job` sample did)
must move them, or opt in with `placement.protectedNamespaces: [aei-system]`; one
that names a `serviceAccount` must list it in `placement.serviceAccounts`; an
agent-substrate class, or one whose provider does not implement `aei.Placer`, needs
`placement.allowUnverified: true`. The controller must
know its own namespace: the stock Deployment sets `POD_NAMESPACE` from the pod's
`metadata.namespace`, and a controller in a cluster that can find neither it nor its
ServiceAccount's namespace file refuses to start. `make samples`, `make providers`
and the `*-enable` targets install a class by creating it, or merge-patching only
the fields the sample sets. A re-install never patches `placement`, `tenants` or
`identityGrants`: a sample's (the durable sample's `allowUnverified`) is a default
for a new class only, so the administrator's policy is kept however it was
written, including an opt-in they removed.

**Administrator grant.** The tenant-owned `AgentApp.identity` is only an app-local
ceiling. The cluster-scoped `AgentProviderClass` must also contain an
administrator-owned grant for the exact namespace/app before any nonempty
audience, scope or delegated subject is minted:

```yaml
spec:
  identityGrants:
    - namespace: team-a
      app: pyfer                   # omit for declarative AgentRuns only
      audiences: [pyfer-agent]
      maxScopes: [signals:read, metadata:write]
      subjectPrefixes: ["github:"] # admin trusts this app to validate delegation
```

The class MUST be admin-only under deployed Kubernetes RBAC; AEI cannot enforce
that if tenants may edit cluster-scoped classes. Check their effective RBAC
before enabling tenant dispatch. With no grant, only an empty identity request
is accepted from a tenant the class lists (a lifecycle-only run still gets its
short-lived completion token).
For declarative `AgentRun`s use a separate grant with `namespace` and no `app`;
an app grant cannot authorize the CRD path or vice versa. Migrate existing
approved audiences/scopes/subjects into class grants before upgrading the
controller. A subject prefix is a delegation of trust to the app, not proof of
an individual user's consent. To mint a token with an audience but no delegated
subject, the admin must explicitly include `""` in the grant's `subjects` list.

## The wire

Two routes, alongside the runtime ABI, under the same `/aei/v1alpha1` base.

### `POST /aei/v1alpha1/dispatch` — submit a run

```http
POST /aei/v1alpha1/dispatch
Authorization: Bearer <caller's projected ServiceAccount token>
Content-Type: application/json

{
  "app": "pyfer",
  "taskRef": "item://org/repo#7",
  "parameters": { "kind": "converse", "provider": "github" },
  "identity": { "subject": "github:1", "scopes": ["signals:read"] },
  "timeoutSeconds": 900
}
```

```jsonc
// 202 Accepted
{ "runId": "b3f1c9e0…" }     // the correlation key; there is no object to GET in k8s
```

The body is the `AgentRunSpec` fields (camelCase — the same CRD schema the app SDK
already models) plus `app`. Every run has a deadline the controller enforces
itself: an omitted or zero `timeoutSeconds` gets the controller's default (15m,
`-run-default-timeout`), and a value above its maximum (1h, `-run-max-timeout`)
is reduced to the maximum (a value too large to represent is treated as above the
maximum). The deadline is an absolute instant fixed when the controller accepts the
run, so minting the run credential and provisioning count against it, and the runtime's `AEI_DEADLINE` is
that same instant. When it passes before the runtime's callback or the provider
reports an outcome, the run ends `Failed` with a `run deadline exceeded` message,
whether or not the provider honors cancellation; a callback that arrives later does
not change it. `providerClassName` is ignored: the `AgentApp` fixes
the class. `requirements.runtimeLifecycle` and `requirements.statePersistence`
are admitted against that class exactly as on an `AgentRun` (see the capability
model in [design.md](design.md)): a requirement the class's provider cannot satisfy
is refused with `422`, and a value the schema does not define (an explicit `""`
included; omit the field to state no requirement) with `400`, before anything is
dispatched. A requirement the class's own capabilities rule out (`DURABLE` or
`MULTIPLEXED` against `perRun`, `SNAPSHOT` against `statePersistence: none`) is
refused with `422` without consulting the provider. When the provider's lifecycle
cannot be read in time, the answer is a retryable `503` with `Retry-After`, and
nothing was started. A mismatch found while the class was being edited, rebound
or deleted is answered with the same `503` as any other class change, not `422`. Dispatch is **non-blocking** — the run outlives the request; its
outcome lands off-API (below).

Dispatch is also **bounded**. The control plane runs at most
`--max-concurrent-creates` provider creates at once (default 2), across every
provider and both ingresses, and lets at most `--max-queued-runs` dispatched runs
wait for one (default 128) — the limits ZZ's orchestrator applied. A run stops
counting against either limit once its create returns; awaiting completion holds
no slot. Minting the run credential and the provider's `Dispatch` together get at
most `--create-timeout` (default 2m); past it the create is abandoned and the run
fails, so one unavailable substrate or credential backend cannot stall the others.
A `Dispatch` that ignores cancellation gives up its global slot at the timeout
anyway; the run keeps waiting for it until its deadline (a workload accepted late
is watched, not orphaned), and it counts against its own provider class's limit
of twice `--max-concurrent-creates` in-flight `Dispatch` calls, beyond which that
provider's next runs are refused at once. A provider without the async capability
blocks in `Launch` for the whole run, so it holds its slot until `Launch` returns,
bounded by the run's deadline; such a `Launch` must honor cancellation.

The credential is minted only once the create starts, so time in the queue does
not spend a pull ticket, and its expiry is set once its call has capacity. Each
credential backend — the ticket store, the signing authority, and each provider
class's `PullsCredential` — has at most twice `--max-concurrent-creates` calls
outstanding, including ones abandoned at the timeout, so an outage in one does not
stop runs that need only another. Time in the queue does count against the run's
deadline, which is fixed when the run is submitted. An AgentRun waits in the same
queue rather than being refused. Beyond the queue limit the request is refused at
once, with nothing recorded:

```http
429 Too Many Requests
Retry-After: 1
```

The Go SDK returns this as `aeiapp.ErrOverloaded`; back off and retry. The limits
are global, so one app can still fill the queue for others; per-app limits are
tracked separately.

The app's provider class is checked twice against the API server (not the
controller's cache): just before the run is accepted, and again when the run
leaves the queue to start, before its credential is minted. If the class was
edited, recreated or deleted since the request resolved it, or its deletion has
begun, the run is stopped. Before acceptance the request gets `503` and nothing
was started; retry it. After acceptance the run ends `Failed` with `run not
started: provider class changed …`; no credential was minted and the provider was
not called. A workload that has already started is not affected by later class
edits: once its start check passes, the provider client it was admitted with
stays open until the run's last call to the provider has returned, even if the
class is edited meanwhile. A `403` (identity) or `422` (isolation) over the class is likewise
confirmed against the API server first: if the controller's cached copy was out
of date, or the API server cannot be read, the request gets the same retryable
`503` instead.

### `GET /aei/v1alpha1/runs/{id}` — read lifecycle

```http
GET /aei/v1alpha1/runs/b3f1c9e0…
Authorization: Bearer <caller's ServiceAccount token>
```

```jsonc
// 200 OK — read from the plane's in-memory run store, not etcd
{ "phase": "Succeeded", "message": "", "resultRef": "worklist://item/7",
  "timing": { "runtimeSeconds": 64.6, "modelSeconds": 60.7, "modelCalls": 12 } }
```

`phase` is `Running | Succeeded | Failed`. This is **lifecycle only** — the run's
*result* is written by the runtime to the app's own store (`resultRef` is an
opaque pointer AEI never parses), exactly as on the CRD path. An app that only
cares that work landed in its store can ignore this route entirely.

## Identity: no shared secret

The caller authenticates with a **projected ServiceAccount token** minted for the
dispatch audience (`aei-dispatch`, set by the controller's `-dispatch-audience`).
The endpoint validates it via the Kubernetes **TokenReview** API, requesting that
audience and checking that the review reports it, and extracts the SA identity
(`system:serviceaccount:<ns>:<name>`). A token minted for any other service is
refused, and so is the pod's default ServiceAccount token, which every pod carries
unless it opts out. There is no shared bearer. Both SDKs read the token from
`AEI_DISPATCH_TOKEN_PATH` when it is set.

The dispatch API has its own listener (`-dispatch-addr`), separate from the runtime
ABI and `/metrics` on 8080, because a NetworkPolicy matches ports, not paths. Left
unset, it listens on the ABI listener's host at port 8081, so an ABI bound to one
interface keeps dispatch on that interface; an ABI on 8081 itself needs
`-dispatch-addr`. The ABI listener never serves the dispatch routes.

The install ships a NetworkPolicy (`controller/config/manager/networkpolicy.yaml`)
that admits anyone to 8080, which runtime pods and Prometheus call, and admits to
8081 only pods labelled `agents.x-k8s.io/dispatch-client: "true"`, in any namespace.
An app puts that label on the pod template of whatever dispatches. Pods AEI creates
for runs never carry it, and the policy refuses them even if they did. The rules
name the container ports (`http`, `dispatch`), so an overlay that moves a listener
moves its named port and the policy follows.

The policy is enforced only by a network plugin that implements NetworkPolicy. On
one that does not, applying it succeeds and changes nothing: runtime pods can then
connect to the dispatch port, and only the TokenReview refuses them. kind's kindnet
enforces it. AKS does not unless the cluster was created with a network policy
engine: `az aks create`, and the repo's `make create-aks` with it, leaves the engine
at `none`. Choose one when creating the cluster (for Linux node pools AKS recommends
Azure CNI powered by Cilium) and check that it applies to the pods your runs use,
Kata VM pods included. `make create-aks` reports the cluster's engine.

Authorization is then the `AgentApp` policy:

1. the caller SA MUST be in `spec.dispatchers`;
2. the requested `scopes` MUST be a subset of `spec.identity.maxScopes` (least
   privilege — a run may narrow the grant, never widen it);
3. the minted run credential's `audience` is fixed by `spec.identity.audience`.

The admin's `AgentProviderClass.spec.identityGrants` imposes another, independent
ceiling on audience, scope and subject at **both** the data-plane and declarative
ingresses. Signed run credentials also carry `namespace` and `app` origin claims
(`app` is absent for declarative runs). A service granting workload privileges
MUST require its expected **nonempty** audience, the expected origin, and its
required scopes. A lifecycle token with the right origin but no audience can
authorize completion, not workload access. Verifiers that check only the shared
signature and audience cannot distinguish apps the admin intentionally granted
the same audience. `subjectPrefixes` are literal string prefixes, not principal
components: `github:user` also matches `github:user-admin`; use `github:user/`
when granting that subtree.

The reference controller leaves `/vend` unconfigured. To enable it for tenant
runs, supply a claims-aware credential source that authorizes the requested
provider using verified origin, nonempty audience, scopes and subject. A
lifecycle-only token cannot vend; legacy sources without those claims remain
usable only for direct `control.Plane` callers with both `RunSpec.App` and
`RunSpec.AppNamespace` empty. Setting either field solely for attribution also
requires a nonempty audience and a claims-aware source when vending.

The minted per-run credential is otherwise identical to the CRD path
(`platform authority ∩ admin class grant ∩ app ceiling`, short-TTL,
push or pull per the provider). Reading a run's status is gated the same way: only
a dispatcher of the owning app may read its runs.

## Completion

`Plane.Submit` dispatches and returns immediately; a background goroutine races
the runtime's `/complete` callback against the provider's `Await` and the deadline
(the same race as `Plane.Run`), and records the first terminal signal into the
in-memory run store. `GET /runs/{id}` reads that store. Idempotent finish (R4)
holds: callback and watch may both fire; the first wins.

A provider failure is contained to its run. A panic in `Dispatch`, `Await`, or a
blocking `Launch` is recovered, logged with its stack, and recorded as a `Failed`
run (`provider panicked in …`); the controller keeps serving. An error returned by
`Await` means the watch itself broke, so the run is `Failed`, never `Succeeded`.

## Tradeoffs (stated, not hidden)

- **No per-run `kubectl get` / GitOps / etcd audit.** Regained, if needed, via the
  app's own store + metrics/tracing, or by keeping the CRD adapter for the runs
  that warrant it.
- **The run store is in-memory** (reference-grade, `replicas: 1`, like the rest of
  the control plane): a control-plane restart forgets in-flight run *status*
  (results already persisted by the runtime survive). Durability + HA of the run
  store, and an eviction policy for terminal entries, land with the shared store
  (design.md, composition) — the seam does not change.

## What does *not* change

The runtime ABI ([runtime-abi.md](runtime-abi.md)) is untouched — a runtime cannot
tell whether it was dispatched from a CRD or the data plane. The provider
interface, the credential mint, and completion are identical. This is a new
*ingress*, not a new engine.
