# Upgrading an existing install

This is the order of work for moving a running AEI onto a controller that has the
provider-class policy, per-origin runtime namespaces, enforced run requirements,
owner-bound sessions, digest-verified durable images and self-refreshing provider
launchers. A fresh install needs none of it: `make deploy` is the whole install.

Each step links to the section that explains it. Do them in order: several fail
closed, so a controller upgraded first stops every app until the earlier steps are
done.

## 1. Check what would be refused

```sh
make preflight KUBECONFIG=<file>
```

`preflight` reads the cluster's provider classes, AgentApps, AgentRuns and
namespaces, and applies the new controller's class checks to each app and each
unfinished run. A Running AgentRun counts: the new controller admits it again, and
can fail it. It changes nothing. Every `BLOCK` line is something in use that the new
controller would refuse, with how to resolve it on the cluster you checked. Re-run
it after each fix, until it reports nothing refused. It needs `get` on CRDs and
`list` on all four kinds cluster-wide, and it fails, rather than passing, when any
read is incomplete. `make deploy` and `make dev-up` run the same check first and stop
before changing the cluster while any `BLOCK` remains, or the cluster cannot be
read (`PREFLIGHT=skip` overrides that, and those uses are then refused).

## 2. Say who may use each class, and where it may place runs

A class now refuses every namespace/app its `spec.tenants` does not list, whatever
identity the run requests, and an existing class lists none. The tenant and
placement fields need the new CRDs, so install those first; the running controller
ignores the new fields:

```sh
make install KUBECONFIG=<file>
```

Then decide each app and namespace the preflight names. A class reference is the
tenant's choice, not yours: an app may name a class by mistake, or one it was meant
to be denied, and granting it makes that access permanent. So first confirm that
it is meant to use the class. If it is, grant it (`allow-tenant` stops with an error
if the cluster's CRD still drops the field):

```sh
make allow-tenant KUBECONFIG=<file> CLASS=<class> TENANT_NS=<namespace> TENANT_APP=<app>
```

Leave `TENANT_APP` out for a namespace's declarative AgentRuns. If it is not meant
to use the class, have its owner correct or remove the `providerClassName` instead,
and leave the class as it is. Then fix the
placements the preflight reports, in each class's `spec.placement`:

- a class that names a `serviceAccount` parameter lists it in
  `placement.serviceAccounts`;
- a class that places runs in a protected namespace (`aei-system`, the `kube-*`
  namespaces, the controller's own) moves them, or lists it in
  `placement.protectedNamespaces`. The old `k8s-job` sample used `aei-system`; the
  new one uses `aei-jobs` (`make samples`);
- an `agent-substrate` class sets `placement.allowUnverified: true`, because AEI
  cannot see where its actors run.

See [dispatch-plane.md, "Class use and placement"](dispatch-plane.md#class-use-and-placement).

## 3. Stage the new runtime namespaces

A per-app class (`namespace: "{app}-runtime"`) now names each app's namespace after
the app's namespace and name, plus a hash: app `gofer` in namespace `gofer` moves
from `gofer-runtime` to `gofer-gofer-runtime-<hash>`, and the app-less pool from
`aei-runtime` to `aei-runtime-pool`. AEI does not reuse the old namespaces. If you
added anything to one (egress NetworkPolicies, a ServiceAccount the class names,
RBAC or workload identity, pull secrets), create the new namespace and recreate
those in it BEFORE upgrading; the preflight warns for each old namespace it finds.
A cluster with a per-app class also needs TokenReview authentication for dispatch.
Follow the README, "Upgrading from an AEI that named these `<app>-runtime`".

## 4. Pause and migrate durable actors (agent-substrate only)

Skip this without an `agent-substrate` class. Durable actor names are now scoped
by namespace, and a `{session}` actor name by the session's verified owner, so
existing actors are not found under their old names. Follow
[hello-world.md](hello-world.md), "Durable actor-name migration" and "Per-session
actor migration", which pause dispatch to the class across the upgrade. A durable
app image must now be pinned to a `sha256` or `sha512` digest: the controller
verifies the registry's manifest, index and config against it, and refuses a tag.

Stage each durable app's rebuilt runtime (step 7) inside this pause, BEFORE
upgrading the controller, not after. The new controller warms an app's actor as
soon as it starts, even with dispatch paused, and an actor's template is
immutable: an actor warmed from the old digest cannot simply be moved to the new
one afterwards. So, while dispatch is paused, rebuild the runtime on the new SDK,
and switch each durable AgentApp to the new digest and to a new class with a
versioned actor template together, as [hello-world.md](hello-world.md), "Changing
an app image digest", describes. The new class needs its own tenant entry for the
app and `placement.allowUnverified: true` (step 2). If the app's runs request an
identity (an audience, scopes or a delegated subject, as the hello app's
`hello-agent` audience does), it also needs the app's approved `identityGrants`
entry, copied from the old class: grants are per class, and without one every
dispatch to the new class is refused with 403 even though the preflight passes.
Copy only what was approved for that namespace/app; see
[dispatch-plane.md](dispatch-plane.md), "identityGrants".

Version the class's existing actor template by adding a suffix, and keep every
routing token it has: `{app}` becomes `{app}-v2`, and `{app}-{session}` becomes
`{app}-{session}-v2`. Dropping `{session}` would put sessions that had actors of
their own onto one shared actor and snapshot.

Do not retire anything just because the old controller created it. An older
controller that already scopes actor names by namespace computes the same name for
the versioned template as the new one, so the actor it warms before the cutover
can be the very actor serving after it. Retire an actor, its template or its
snapshot path only once you have confirmed both that nothing routes to it (derive
the name the upgraded controller routes each app to, as in hello-world.md,
"Durable actor-name migration", or read it from the ate-api, and compare) and that
its runs have drained. Resume dispatch only after step 8 shows both the new
controller and the new runtime working.

## 5. Check run requirements

An AgentRun whose `requirements.runtimeLifecycle` or
`requirements.statePersistence` its class's provider cannot meet is now failed at
admission (for example `perRun` on a durable class), and unknown values are
rejected. Data-plane dispatch requests that carry requirements are checked the same
way. Fix or drop such requirements before upgrading.

## 6. Upgrade the controller

```sh
make push IMG=<registry>/aei-manager:<tag> PLATFORM=linux/amd64
make deploy KUBECONFIG=<file> IMG=<registry>/aei-manager:<tag>
```

`deploy` runs the preflight, applies the CRDs, RBAC (the controller now reads
namespaces and ServiceAccounts) and the manager, and waits for it. Edits to a
provider class reach new runs without a controller restart from this version on;
runs already going keep the settings they started with.

## 7. Then rebuild the apps' runtimes

Rebuild each app's runtime image on the new `aeiruntime` SDK and redeploy it AFTER
the controller, for apps on pod-shaped classes (k8s-job, agent-sandbox), whose every
run starts from the image the app names then. Durable apps were staged in step 4.
The new runtime caches a session's working set only under the
owner the controller attests, which an older controller does not send (it then
just rebuilds each turn); an older runtime under the new controller still keys its
cache by session alone.

## 8. Verify

```sh
make preflight KUBECONFIG=<file>    # nothing refused
make status KUBECONFIG=<file>
```

Dispatch a run through each app, and check the controller log for
`ClassNotPermitted` or `PlacementNotPermitted` refusals.
