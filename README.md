# Agent Execution Interface (AEI)

> A vendor-neutral, Kubernetes-native standard for **dispatching** an agent
> workload, handing it a **scoped, short-lived identity**, and getting its
> **result** back — independent of the substrate that runs it (a `Job`, a gVisor
> `Sandbox`, a remote sandbox control plane, a durable A2A agent, a snapshotted
> micro-VM). **The "CRI/CSI for agent dispatch."**

The 2025–2026 ecosystem standardized how agents *talk* (MCP for tools, A2A for
agent-to-agent) but not how you *launch* one on Kubernetes: where the workload
runs, how its credential is injected, how completion is observed, and what
isolation is selected are four independent choices that each marry an app to a
stack it can't leave — so switching substrates becomes a rewrite of the dispatch
layer. Kubernetes has solved this shape before — CNI, CSI, CRI, `database/sql` —
with a thin, stable interface and swappable providers behind it; AEI is that
interface for agent dispatch. The full problem is in
[docs/motivation.md](docs/motivation.md).

AEI follows the storage/compute extensibility playbook. An **app developer**
dispatches a run through a small API — a per-app `AgentApp` plus a submit call
([docs/dispatch-plane.md](docs/dispatch-plane.md)), or the declarative `AgentRun`
CRD for GitOps — and never imports a substrate SDK. An **admin** binds a named
`AgentProviderClass` to a provider, so moving every app to a different substrate
is one field. A **provider author** plugs a substrate in behind one Go interface
and a `Register()` ([docs/provider-extension.md](docs/provider-extension.md)); a
**runtime author** writes agent code against a small runtime SDK over a stable
wire ([docs/runtime-abi.md](docs/runtime-abi.md)). Three contracts make it
reusable — dispatch, the runtime ABI, and a per-run identity/credential broker —
all detailed in [docs/design.md](docs/design.md).

The seam is small and already demonstrated: the reference app
[Zumble-Zay](https://github.com/jackfrancis/zumble-zay) runs one pipeline
unchanged across eight substrates — a `Job`, a bare `Pod`, a gVisor `Sandbox`, a
remote OpenSandbox plane, a durable kagent A2A agent, and a snapshotted Agent
Substrate actor — by changing one environment variable. So this repo holds the
design **and** a reference implementation: the `aei` core + registry, the
`control` plane, the CRDs + controller + data-plane dispatch, the `k8s-job` /
`agent-sandbox` / `agent-substrate` providers, Go and Python **app** SDKs, and a
Go **runtime** SDK. **[docs/hello-world.md](docs/hello-world.md) is what
this looks like in practice** — "Hello, World!" as an agentic run in both Go and
Python, operationalized over agent-sandbox and Agent Substrate.

## Install

`make help` lists every target. There are two ways in.

**kind (the dev loop).** `make dev-up` creates or reuses a kind cluster, builds and
loads the controller image, installs the CRDs and controller, and provisions the
signing authority. Add `PROVIDERS=agent-sandbox` (and `make install-agent-sandbox`,
`make install-gvisor`) for the isolated class.

**Any other cluster (AKS, GKE, …).** AEI does not create or manage the cluster; give
it a kubeconfig file. This is what a CI job would run:

```sh
# 1. Build for the nodes' platform and push to a registry the cluster can pull from.
make push IMG=<registry>/aei-manager:<tag> PLATFORM=linux/amd64

# 2. Install the CRDs + controller, provision the signing authority, wire a class.
make deploy KUBECONFIG=/path/to/kubeconfig IMG=<registry>/aei-manager:<tag> PROVIDERS=k8s-job

# 3. The public key an app verifies run credentials with.
make public-key KUBECONFIG=/path/to/kubeconfig
```

- `KUBECONFIG` must be passed on the make command line. One that is only exported
  in your shell is ignored, so the dev loop keeps targeting kind. The file's
  current context is used unless `KUBE_CONTEXT=<name>` picks another. It is read
  once, when make starts, and used by every command of that run (a deploy's
  preflight and writes alike), so switching the file's context mid-run moves
  nothing. An empty `KUBE_CONTEXT=` counts as not given. The kubeconfig path, the
  context, `KIND_CLUSTER` and `KUBECTL_BIN` must be plain values (letters, digits
  and `. _ - : @ / + = ,`), checked before any shell sees them: rename or move
  anything else.
- `KUBECTL` cannot be set from outside the Makefile, since it would replace the
  selected cluster's flags. To use another kubectl executable, set
  `KUBECTL_BIN=<path>`.
- The kind-only targets refuse a `KUBE_CONTEXT` other than `kind-<KIND_CLUSTER>`.
  Those that change an existing kind
  cluster through kubectl (`load`, `install-gvisor`, `agent-substrate-enable`, …)
  also check that the context talks to the API server kind reports for it, and stop
  if the kind clusters cannot be listed.
- Use a new image tag per build: the controller pod re-pulls only when the image
  reference changes.
- The controller refuses to start without a signing key, and the install ships
  none. `make deploy` and `make dev-up` run `make authority` first, which creates
  an Ed25519 keypair in the `aei-signing` secret or reuses the one already there, so
  a redeploy keeps the key apps verify with. `make undeploy` deletes the
  `aei-system` namespace and the key with it; the next install makes a new key,
  and verify-only apps must re-read it (`make public-key`).
- The same flag works on the other cluster-agnostic targets (`status`, `logs`,
  `smoke`, `provider`, `install-agent-sandbox`, `agent-sandbox-enable`,
  `register-app`, `undeploy`). The kind-only ones (`dev-up`, `load`, `kind-up`,
  `install-gvisor`, `install-agent-substrate`, `agent-substrate-enable`) refuse it.
- A provider class is usable only by the namespaces and apps its `spec.tenants`
  lists, whatever identity a run asks for, and a class with none refuses every run.
  The wired classes list none. `make smoke` adds its run's namespace (`SAMPLE_NS`),
  `make register-app` adds only the app it registers, and `make allow-tenant
  CLASS=<class> TENANT_NS=<namespace> [TENANT_APP=<app>]` adds any other (it only
  ever adds, so it is safe to re-run). Re-installing a class (`make samples`,
  `providers`, `*-enable`) patches only the fields its sample sets, and never the
  class's placement, tenants or identity grants (a sample's placement is a default
  for a new class only), so the administrator's policy is kept. See
  [docs/dispatch-plane.md](docs/dispatch-plane.md#class-use-and-placement).
- Upgrading a running install: follow [docs/upgrading.md](docs/upgrading.md).
  `make preflight KUBECONFIG=<file>` lists every app and unfinished run the new
  controller's class policy would refuse, with the fix for each. `make deploy` and
  `make dev-up` run it first and stop before changing the cluster while anything
  would be refused, or while it cannot read the cluster in full (`PREFLIGHT=skip`
  overrides that).
- `make test` runs every Go module's tests, the controller's envtest suite, the
  generated-code check and the AKS script tests. It finds the envtest binaries for
  `ENVTEST_K8S_VERSION` (default 1.37.0) itself, or takes `KUBEBUILDER_ASSETS`.
- `k8s-job` needs no extra substrate. The `isolated` class (`PROVIDERS=agent-sandbox`,
  after `make install-agent-sandbox`) puts an isolation RuntimeClass on every run's
  pod. It defaults to `gvisor`, which `install-gvisor` provides on kind only. On a
  cluster with another sandbox runtime, name its RuntimeClass with
  `ISOLATION_CLASS`, e.g. `ISOLATION_CLASS=kata-vm-isolation` for AKS Pod Sandboxing
  (Kata), which needs a node pool created with `--workload-runtime KataVmIsolation`.
  Once the class exists on a cluster, later targets that re-apply it keep its
  isolation unless `ISOLATION_CLASS` is given again.
- To reserve nodes for agent runs, taint them and pass the taint as
  `RUNTIME_TOLERATIONS=key=value:NoSchedule` (the class's `tolerations` parameter):
  every isolated run's pod then tolerates it, and pods without the toleration stay
  off those nodes. It is kept across re-applies like `ISOLATION_CLASS`.
- Editing a provider class on a running install needs no controller restart for
  the provider's configuration. Runs that start after the API server has the edit
  use a provider built from the edited class. A run accepted before the edit but
  still waiting for its create slot fails without starting (retry it). A class
  whose deletion has begun accepts no new runs. An AgentRun is only failed at
  admission (unknown provider, isolation, identity grant) for what the API
  server's copy of the class says, and for a missing class only once the API
  server confirms it is gone; if the controller's cache has not caught up with a
  fix yet, or the API server cannot be read, the run is retried instead. Runs that have already started
  keep the settings they started with: drain them if a change must reach them.
  This does not migrate state a provider already created. A durable actor's
  ActorTemplate is immutable, so a class edit that changes it (for example
  `maxConcurrentRuns`, the runtime image or the trusted endpoints) makes that
  actor's next run fail until the actor is migrated. See "Changing an app image
  digest" and "Durable actor-authentication rollout" in
  [docs/hello-world.md](docs/hello-world.md).
- Every run's pod meets the Kubernetes Pod Security `restricted` profile: it runs as
  UID/GID 65532 (the class's `runAsUser` parameter, `RUNTIME_RUN_AS_USER`; never
  root), with the runtime's default seccomp profile, no privilege escalation, no
  Linux capabilities, and no ServiceAccount token. An image that must write outside
  `/tmp` as root needs changing (or a `runAsUser` that owns what it writes). Size runs
  with `RUNTIME_REQUESTS` / `RUNTIME_LIMITS` (`cpu=250m,memory=1Gi`); under Kata the
  memory limit also sizes each run's VM, which otherwise gets about 470 MiB on AKS.
  `RUNTIME_READ_ONLY_ROOT=true` makes the image read-only, and `RUNTIME_SCRATCH=2Gi`
  gives it a writable `/tmp` of that size. All are kept across re-applies like
  `RUNTIME_TOLERATIONS`; the class sample documents each.
- Under a per-app class (`namespace: "{app}-runtime"`), each app (an app name in one
  namespace) gets a runtime namespace of its own, named for the app's namespace and
  name plus a hash of the template, namespace and name: app `gofer` in namespace
  `gofer` runs in `gofer-gofer-runtime-<hash>`. Different templates never share a
  namespace; classes with the same template share each app's. App-less runs (a
  plain `AgentRun`) share `aei-runtime-pool`.
  - AEI marks a namespace it creates with its owner: label
    `agents.x-k8s.io/runtime-owner=app` (or `pool`) and, for an app, annotations
    `agents.x-k8s.io/runtime-origin-namespace`, `agents.x-k8s.io/runtime-origin-app`
    and `agents.x-k8s.io/runtime-origin-namespace-uid` (the app namespace's UID). The
    first two are also labels where they fit. It places runs only in a namespace
    marked for the run's owner, and refuses one with no owner, another owner, labels
    that contradict its annotations, or the UID of an app namespace since deleted and
    created again (perhaps for another tenant). It never uses `default`,
    `kube-system`, `kube-public`, `kube-node-lease`, `aei-system` or its own
    namespace. The refusal prints the `kubectl` command that adopts the namespace for
    the run's owner, for an admin who has checked what it holds, and drained any
    previous owner's runs (see the upgrade steps below).
  - Once any class places runs per app (judged from each class as it is now),
    dispatch reads, straight from the API server and not the cache, the caller's
    namespace UID, then the caller's ServiceAccount, which must still have the UID
    its token was reviewed for, then the AgentApp, which it authorizes against, then
    the namespace again, which must have the same UID. The controller needs `get` on
    namespaces and serviceaccounts, in `controller/config/rbac/role.yaml`. The run
    carries the UID. A run still queued when its namespace is deleted and created
    again is refused rather than placed as the new namespace's. A cluster with no
    per-app class makes none of these reads.
  - Such a cluster needs TokenReview authentication: an offline SPIFFE JWT-SVID
    names its namespace and ServiceAccount but not their UIDs, so it cannot show
    which namespace of that name it was issued in, and dispatch refuses it.
  - The controller learns of a cluster's first per-app class through its cache.
    Until it has, a dispatch for an app it still has cached on a literal-namespace
    class skips the live checks above. So add the first per-app class with dispatch
    paused:
    1. Stop the apps dispatching new runs.
    2. Drain what was already accepted. The reference controller keeps queued runs
       and run status in memory, and a restart forgets them, even runs whose
       callers already got a 202. Let each caller poll
       `GET /aei/v1alpha1/runs/{id}` for every run it was given until the run is
       finished and its result collected. Only then scale the callers to zero.
    3. Create the per-app class, stage its runtime namespaces (the upgrade steps
       below), and point the apps at the class.
    4. Restart the controller and wait for it:
       `kubectl -n aei-system rollout restart deploy/aei-controller && kubectl -n aei-system rollout status deploy/aei-controller`.
       It opens the dispatch port only after its cache has synced, so it has the
       class and the apps' new classes.
    5. Resume dispatching.

    Once the controller has a per-app class, it checks every dispatch live, so later
    per-app classes and app moves need no pause.
  - Anyone who can label or annotate namespaces can mark one for any owner, so keep
    that right with cluster admins before selecting on these labels in a
    NetworkPolicy. The labels name the app, not the template: an app placed by two
    classes with different templates has two runtime namespaces with the same
    labels. To select one placement only, select its exact name
    (`kubernetes.io/metadata.name`).
  - Find an app's runtime namespaces (one per template) with
    `kubectl get ns -l agents.x-k8s.io/runtime-origin-namespace=gofer,agents.x-k8s.io/runtime-origin-app=gofer`,
    or print one's name before any run:
    `go -C providers run ./cmd/aei-runtime-namespace -template '{app}-runtime' -namespace gofer -app gofer`
    (an empty `-app` is the pool). The same command prints the manifest AEI would
    create, and checks an existing namespace's marks (below).
  - AEI creates no ServiceAccount: runs use the class's `serviceAccount` (or
    `default`) in their own runtime namespace.
  - Upgrading from an AEI that named these `<app>-runtime` (pool `aei-runtime`): AEI
    does not reuse the old namespaces, which carry no owner, and creates each new one
    on its first run with no egress policy but its own (none at all under
    `runtimeEgress: admin`). Where you restrict runtime egress with namespace
    policies, or added anything else to an old namespace, provision the new ones
    BEFORE upgrading the controller. For each app on a per-app class (and the pool):
    1. Choose who owns egress from the OLD namespace's own label, not the class: `aei`
       only if it has `agents.x-k8s.io/runtime-egress=aei`, else `admin` (you may have
       taken one namespace's egress back while the class still says `aei`):
       `kubectl get ns <old> -o jsonpath='{.metadata.labels.agents\.x-k8s\.io/runtime-egress}'`.
       A new app with no old namespace follows the class's `runtimeEgress`.
    2. Create the new namespace, never apply over one: with
       `origin_uid="$(kubectl get ns <ns> -o jsonpath='{.metadata.uid}')"` and
       `ARGS=(-template '{app}-runtime' -namespace <ns> -app <app> -origin-uid "$origin_uid" -runtime-egress <aei|admin>)`,
       run `go -C providers run ./cmd/aei-runtime-namespace "${ARGS[@]}" -o yaml | kubectl create -f -`.
       If it already exists, check its marks, and that its egress owner is the one
       chosen in step 1, instead of overwriting them:
       `kubectl get ns <new> -o yaml | go -C providers run ./cmd/aei-runtime-namespace "${ARGS[@]}" -verify`.
       Adopt a namespace that fails the check only deliberately, with the command
       AEI's refusal prints, and only once its previous owner is done with it:
       pause that owner's dispatches and wait until every run it was accepted has
       finished (as in the first per-app class steps above). An accepted run passes
       the ownership check when it starts, so one still queued could create its
       workload after the marks change hands.
    3. In each, recreate what the old one had: your egress NetworkPolicies, a
       ServiceAccount the class names, its RBAC or workload identity, pull secrets.
    4. Wherever something selects an old namespace (a NetworkPolicy letting an
       app's runtime in, say), ADD the new namespace beside it, by its exact name:
       `kubernetes.io/metadata.name: <new>`. Not by the owner labels: every
       placement template of the same app gives a namespace with the same origin
       labels, so a selector on them admits all of them, not just this one. Keep
       the old selector: runs still going in the old namespace need it.
    5. Re-apply `controller/config/rbac/role.yaml`, then upgrade the controller.
    6. Once an old namespace's last run finishes, remove its selectors from step 4.
       Delete the old namespace only after checking it was used by AEI's runtimes
       alone: the old controller placed runs in any namespace of that name,
       including one an admin created, so it may hold other workloads, Secrets or
       config. List what is left (`kubectl api-resources --verbs=list --namespaced -o name | xargs -n1 kubectl get -n <old> --ignore-not-found --show-kind`).
       Move or keep anything that isn't a finished runtime's. If the namespace
       predates AEI or is still used by something else, keep it and only remove
       what AEI added.
- A runtime namespace AEI creates enforces `restricted`, denies all
  ingress, and by default leaves its egress to AEI (label
  `agents.x-k8s.io/runtime-egress=aei`). There AEI keeps an egress NetworkPolicy,
  `aei-runtime-egress`, that allows every pod and every outside address except the
  cloud instance metadata endpoints (169.254.169.254; on IPv6, AWS's fd00:ec2::254
  and GCP's fd20:ce::254), from which a pod could otherwise take the node's cloud
  credentials.
  - Egress allow rules add up, across NetworkPolicies and an engine's own policies
    (a CiliumNetworkPolicy, or a cluster-wide one), so AEI's policy would widen any
    egress restriction already there, and AEI cannot see every engine's policies.
    If your cluster's own policies govern runtime egress (a cluster-wide allowlist,
    say), set the class's `runtimeEgress` to `admin` (`RUNTIME_EGRESS=admin`) before
    the first run: AEI then creates namespaces without the label and adds no egress
    policy.
  - A runtime namespace you created and gave its owner's marks has no egress
    label: AEI adds no egress policy there and never changes its labels. Once
    nothing else restricts its egress, hand it to AEI and enforce `restricted`:
    `kubectl label ns <runtime namespace> agents.x-k8s.io/runtime-egress=aei pod-security.kubernetes.io/enforce=restricted`.
  - Where egress is AEI's, another Kubernetes NetworkPolicy that governs egress
    (whatever pods it selects) fails the namespace's runs. AEI does not look for an
    engine's own policies: don't add them there. AEI keeps its own policy current,
    e.g. adding a metadata endpoint a later AEI blocks.
  - To take egress back, pause the namespace's runs, install your own policy, then
    remove both the label and `aei-runtime-egress`, whose allow rules apply with or
    without the label. Runs fail while the label is gone and AEI's policy is still
    there. A run dispatched during the handback re-checks the label just before and
    after creating AEI's policy, and fails (removing what it created) if the label
    went in between; pausing closes the moment between that create and its removal.
  - For a deny that no namespace policy can undo, use your engine's cluster-wide
    policy (with Cilium, a CiliumClusterwideNetworkPolicy).
  - NetworkPolicies do nothing without a policy engine: the cluster accepts them and
    nothing enforces them. On AKS the engine is chosen when the cluster is created:
    `make create-aks` gives a new cluster Cilium (`AKS_CILIUM=true`, the default),
    which enforces them for Kata pods too. A reused cluster keeps the engine it has;
    create-aks reports it (`az aks show --query networkProfile.networkPolicy`).
  - The `k8s-job` sample class runs in `aei-jobs`, a namespace of its own that
    `make samples` creates with the `restricted` labels, a deny-ingress policy and
    the same egress rules. It creates the namespace only if it is missing and labels
    it `app.kubernetes.io/managed-by=aei-samples`; an existing `aei-jobs` without
    that label is left unchanged and `make samples` stops. `make samples` also stops
    before installing the class if the namespace does not enforce the `restricted`
    Pod Security level, or if the policies or the class target another namespace
    (the name comes from the namespace manifest alone). `make samples-delete`
    deletes the namespace only if it carries the label, and only if it is still the
    namespace it checked (the delete is conditional on its UID and resourceVersion),
    and returns once that namespace is gone rather than while it is still
    Terminating; `make samples` stops on a namespace that is still being deleted.
    AEI does not manage that
    namespace (it is a literal, not an `{app}` template), so it does not keep those
    policies current; the sample does. AEI refuses to place a tenant run in
    `aei-system`, `kube-system`, `kube-public`, `kube-node-lease` or its own
    namespace unless the class lists the namespace in
    `spec.placement.protectedNamespaces`.

### Example: an AKS cluster

AEI does not need AKS and does not manage clusters. `make create-aks` is a
convenience for getting one that satisfies AEI, the way `make kind-up` is for the dev
loop; everything Azure-specific is in [hack/aks/](hack/aks/). A Bicep prototype of
the same resources, and how it compares, is in [hack/aks/README.md](hack/aks/README.md).

```sh
make create-aks AKS_DRY_RUN=1     # print the az commands, create nothing
make create-aks                   # needs az (2.80.0+) logged in; shows the subscription first
```

Before creating anything it checks that the subscription has the
`Microsoft.ContainerService` and (for the registry) `Microsoft.ContainerRegistry`
resource providers registered (and `Microsoft.KeyVault` with `AKS_KMS=true`), and the
`Microsoft.Compute/EncryptionAtHost` feature for encryption at host, and prints the
command to register one that is not. With local accounts disabled it needs kubelogin
on your PATH.

It creates, or reuses if they exist:

- a resource group and an AKS cluster with a small system pool and a user pool for
  agent runs with [Pod Sandboxing](https://learn.microsoft.com/azure/aks/use-pod-sandboxing)
  (`--workload-runtime KataVmIsolation`, Azure Linux, a nested-virtualization VM
  size), the only nodes that pods with the `kata-vm-isolation` RuntimeClass run on.
  A new cluster gets Microsoft Entra ID sign-in with Azure RBAC, which some
  subscriptions' Azure Policy requires (`AKS_ENTRA_ID=false` turns it off;
  `AKS_ENTRA_ADMIN_GROUPS=<group ids>` names admin groups). A reused cluster keeps
  what it has: create-aks never turns Entra ID on for one, since that cannot be undone.
  A new cluster is also hardened by default, each setting an `AKS_*` variable:
  local accounts disabled, Azure CNI overlay with Cilium (which enforces
  NetworkPolicy, Kata pods included), encryption at host on both pools, Trusted Launch
  on the system pool, a user-assigned control-plane identity, the Standard tier, the
  image cleaner and weekly maintenance windows; Key Vault KMS (`AKS_KMS=true`) and
  API server authorized IP ranges are opt-in. What each does, which apply only at
  creation, and what was tested, is in [hack/aks/README.md](hack/aks/README.md#hardening-as-tested);
- an Azure Container Registry attached to the cluster, so nodes pull without pull
  secrets (`AKS_CREATE_ACR=false` skips it, `AKS_ATTACH_ACR=<registry>` attaches one
  you already have);
- a kubeconfig file of its own (`AKS_KUBECONFIG`, default
  `~/.kube/aei-aks-<cluster>.kubeconfig`). Your default kubeconfig is not touched. On
  a cluster with local accounts disabled it signs in as your az account through
  kubelogin (which you then need), and create-aks gives that account the cluster-admin
  role; on one with them enabled it holds the cluster's local admin certificate
  ([hack/aks/README.md](hack/aks/README.md#entra-id-user-credentials) has the details);
- only with `AKS_PUBLIC_IP=<name>`: a static public IP for an app that must be
  reachable at an address that does not change (a DNS record, an OAuth callback, a
  webhook). `AKS_PUBLIC_IP_DNS_LABEL=<label>` also gives it the name
  `<label>.<location>.cloudapp.azure.com`, which is known before the address is.
  It lives in the resource group, not in the cluster's node resource group, so it
  outlasts any one Service; the cluster's identity gets Network Contributor on it,
  and `create-aks` prints the two Service annotations that put it on a
  `LoadBalancer` Service. To limit who can connect, use the annotations
  `service.beta.kubernetes.io/azure-allowed-ip-ranges` and
  `.../azure-allowed-service-tags`, which only the network security group enforces;
  `spec.loadBalancerSourceRanges` is also enforced by kube-proxy on the nodes, so
  combined with a service tag it drops the tag's sources. AEI itself needs no public
  address.

It then checks that a pod shaped like AEI's runtime pods (the RuntimeClass plus a
toleration for the Kata pool's taint, nothing else) runs on the Kata pool, and
prints the install commands from above with the registry and kubeconfig filled in:
`make push`, `make install-agent-sandbox`, `make deploy ... PROVIDERS=agent-sandbox
ISOLATION_CLASS=kata-vm-isolation RUNTIME_TOLERATIONS=...`, `make public-key`.

The Kata pool is created with the taint `aei.dev/agent-runs=true:NoSchedule`
(`AKS_KATA_TAINT`; empty for none), and the printed `make deploy` passes it as
`RUNTIME_TOLERATIONS`. Only agent runs (and DaemonSets) then land on the Kata pool; the AEI
controller, add-ons and your own apps run on the system pool, so size that pool
(`AKS_SYSTEM_NODE_COUNT`, `AKS_SYSTEM_VM_SIZE`) for them. An existing pool keeps the
taints it has.

Names, location, node counts, VM sizes and the Kubernetes version are `AKS_*`
variables, listed in [hack/aks/aks.mk](hack/aks/aks.mk). The defaults are one
`Standard_D2s_v7` system node and one `Standard_D4s_v7` Kata node, which bill for as
long as the cluster exists.

The Kata pool autoscales between one and three nodes (`AKS_KATA_MIN_COUNT`,
`AKS_KATA_MAX_COUNT`; `AKS_KATA_AUTOSCALE=false` for a fixed pool). A node is added
when a run's pod cannot be scheduled. AEI's runtime pods set no resource requests,
so the scheduler counts only the RuntimeClass's 600Mi of memory per run: a node takes
about 18 runs before the next one waits for a new node, and CPU is not counted. The
settings apply when the pool is created; an existing pool is reused as it is.

Scale-in does not evict a running run's pod. With `AKS_KATA_MIN_COUNT=0` the pool
empties when nothing runs and a node returns for the next run in about two minutes.
That needs the Kata pool to hold only runs, which the Kata pool's taint (above) arranges; with
`AKS_KATA_TAINT=` (no taint) the AEI controller or your app can hold a node. The
default minimum is 1, so a run does not wait for a node to start.

The cluster upgrades itself: Kubernetes on the `stable` channel and node OS images on
the `NodeImage` channel (`AKS_AUTO_UPGRADE_CHANNEL`, `AKS_NODE_OS_UPGRADE_CHANNEL`),
the same channels AKS Automatic presets. An upgrade reimages nodes, which ends any
run on them.

`make delete-aks` prints what it would delete and stops; add
`AKS_CONFIRM_DELETE=<resource group>` to carry it out. It deletes only what
`create-aks` created (marked with an `aei-created-by` tag): the whole resource group
if `create-aks` made it, otherwise just the cluster, registry and public IP it added
to your existing group. Volumes your apps' claims provisioned (Azure Disks) and the
load balancer are in the cluster's node resource group, which Azure deletes with the
cluster.

`create-aks` also reports the cluster's default StorageClass: AKS ships Azure Disk
classes (`default`, the default, a Standard SSD disk like `managed-csi`; and
`managed-csi-premium`). A disk attaches to
one node at a time, so a claim on one is `ReadWriteOnce`, and with the Kata pool
tainted an app's pod and its disk stay on the system pool.

A Kata pod with no memory limit runs in a 512Mi VM with one vCPU. AEI's runtime pods
set no limits today, so that is what each isolated run gets on this cluster.

## Docs

- [docs/hello-world.md](docs/hello-world.md) — **start here**: a Go + Python "Hello, World!" agent, end to end
- [docs/motivation.md](docs/motivation.md) — the fragmentation problem and the ecosystem survey
- [docs/design.md](docs/design.md) — the three contracts, the CRDs, the capability model, isolation, conformance
- [docs/dispatch-plane.md](docs/dispatch-plane.md) — the app→platform wire (the scalable, object-free dispatch path)
- [docs/runtime-abi.md](docs/runtime-abi.md) — the runtime→platform wire (`AEI_*` + `/complete` · `/redeem` · `/vend`)
- [docs/provider-extension.md](docs/provider-extension.md) — how a substrate plugs in, in any language
- [docs/roadmap.md](docs/roadmap.md) — the phased plan and the open decisions
- [docs/upgrading.md](docs/upgrading.md) — moving a running install onto the current controller, in order (`make preflight` first)

## Scope

**AEI standardizes** submitting a run, observing completion, injecting a scoped
short-lived identity (and brokering downstream credentials), and selecting
isolation. **It does not standardize** how you author an agent, the
prompt/tool/result payload (that is A2A/MCP, app-defined), or scheduling and quota
(defer to Kueue). See [docs/design.md](docs/design.md).

## License

[Apache License 2.0](LICENSE). AEI composes with — not competes with — MCP and A2A
as the wire, kubernetes-sigs/agent-sandbox for isolation, model gateways for
egress, SPIFFE/SPIRE for attestation, and Kueue for admission.
