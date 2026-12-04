# hack/aks: an AKS cluster for AEI

AKS is one example of a cluster that satisfies AEI; nothing outside this directory
knows about Azure. `make create-aks` / `make delete-aks` ([aks.mk](aks.mk),
[cluster.sh](cluster.sh)) are the supported path; the top-level
[README](../../README.md#example-an-aks-cluster) describes them.

## Entra ID user credentials

On a cluster whose local accounts are disabled (the default for a new one,
`AKS_DISABLE_LOCAL_ACCOUNTS`), `create-aks` writes a kubeconfig that signs in as your az
account through kubelogin, after giving that account "Azure Kubernetes Service RBAC
Cluster Admin" on the cluster (`AKS_GRANT_CREATOR_ADMIN`). It finds your account's
object id in az's own access token, so it works where conditional access blocks the
Azure CLI from Microsoft Graph. On a cluster with local accounts enabled it writes the
local admin certificate. For a kubeconfig for someone else, or by hand, you need:

- kubelogin (`az aks install-cli`, or your package manager);
- permission to download the user kubeconfig, an Azure role on the cluster resource
  such as "Azure Kubernetes Service Cluster User Role" (Owner and Contributor include
  it); without it, `az aks get-credentials` fails with AuthorizationFailed;
- access inside the cluster, which is separate: membership in one of its admin groups
  (`AKS_ENTRA_ADMIN_GROUPS`, `entraAdminGroups`), or an Azure RBAC role on it such as
  "Azure Kubernetes Service RBAC Cluster Admin".

```sh
KC=~/.kube/aei-aks-aei-user.kubeconfig
KUBECONFIG=$KC az aks get-credentials --subscription <subscription> -g aei -n aei --file $KC
KUBECONFIG=$KC kubelogin convert-kubeconfig --login azurecli --subscription <subscription> --kubeconfig $KC
```

Set `KUBECONFIG` on both: after fetching such a kubeconfig, Azure CLI runs
`kubelogin convert-kubeconfig` itself, without `--kubeconfig` (so the second command
may find nothing left to do), and kubelogin converts whatever `KUBECONFIG` names,
which would otherwise be your own kubeconfig. The `azurecli` login signs kubectl in as
the account az uses for `--subscription` (without it, az's default account), and works
only with AKS-managed Entra ID, not the retired legacy integration. An Azure RBAC role
counts only on a cluster that authorizes with Azure RBAC (`aadProfile.enableAzureRbac`);
on one that uses Kubernetes RBAC, access comes from an admin group or a Kubernetes
binding. These are the commands `create-aks` runs.

Disabling local accounts on an existing cluster (`az aks update --disable-local-accounts`)
does not revoke an admin certificate already issued: it kept working, as
`system:masters`, until `az aks rotate-certs` (about 20 minutes; it replaces the
cluster CA, so every kubeconfig must be fetched again, and restarts the nodes).

## Hardening, as tested

What the defaults do, and what was checked on AKS 1.36 (westus2, 2026-12) with a
Pod Sandboxing pool:

| Setting | When it applies | Checked |
|---|---|---|
| Azure CNI overlay + Cilium (`AKS_CILIUM`) | creation | NetworkPolicy enforced for Kata pods, ingress and egress, Kata to Kata and Kata to runc pods |
| Encryption at host (`AKS_ENCRYPTION_AT_HOST`) | when each pool is created (no update path) | both pools, together with Kata; needs the subscription feature `Microsoft.Compute/EncryptionAtHost` |
| Trusted Launch (`AKS_SYSTEM_TRUSTED_LAUNCH`) | system pool creation | refused on a Kata pool (`TrustedLaunchIncompatibleWithConfig`), so never set there |
| Local accounts off (`AKS_DISABLE_LOCAL_ACCOUNTS`) | creation (an update exists; see above for what it leaves valid) | admin credentials refused; Entra sign-in through kubelogin works |
| User-assigned control-plane identity (`AKS_IDENTITY_NAME`) | creation (a live cluster can switch, in about 6 minutes, no node replaced) | required by KMS: AKS refuses KMS with a system-assigned identity |
| Standard tier, image cleaner (`AKS_TIER`, `AKS_IMAGE_CLEANER_HOURS`) | every run | about 7 minutes, no node replaced |
| Maintenance windows (`AKS_MAINTENANCE_*`) | every run | seconds |
| Key Vault KMS (`AKS_KMS`) | every run, once | about 7 minutes; Secrets still read and write |
| Authorized IP ranges (`AKS_API_AUTHORIZED_IP_RANGES`) | every run, when set | about 2 minutes. A range from an IP-echo site locked out a machine whose secure-access client tunnels Azure traffic (the API server saw another address); `az aks command invoke` still worked |

Changed after that test, in review, and so far checked only with a stubbed az and
kubectl and `AKS_DRY_RUN` (not yet on a live cluster). `make test-aks` runs the
offline regression tests ([cluster_test.sh](cluster_test.sh)) for the delete, role
and KMS decisions below:

- KMS encrypts a Secret only when it is written. So when create-aks turns KMS on (now
  after the kubeconfig works, not before), it first records `state=pending` in the
  ConfigMap `kube-system/aei-kms-secrets-migrated`, then rewrites every Secret and
  records `state=done`. A run that stopped in between leaves `pending`, and the next
  run finishes it; turning KMS on again later starts a new `pending`. Each Secret is
  rewritten with a raw GET and a raw PUT of the same object (`kubectl get --raw` into
  `kubectl replace --raw`), which keeps its `last-applied-configuration` annotation as
  it is (plain `kubectl replace` regenerates it) and keeps the resourceVersion check.
  This needs read and update on Secrets in every namespace. A failed write keeps the
  rewrite `pending` unless a read of its own shows that Secret was deleted meanwhile. A
  `pending` rewrite is resumed on its own only for the key it was recorded with. On a
  cluster whose KMS was turned on some other way, create-aks rewrites nothing unless
  `AKS_KMS_REWRITE_SECRETS=true`. If the ConfigMap cannot be read (no access to
  kube-system), a run that asked for no KMS work says so and goes on; one with
  `AKS_KMS=true` or `AKS_KMS_REWRITE_SECRETS=true` stops.
- A window that already matches the `AKS_MAINTENANCE_*` settings is left alone.
  `az aks maintenanceconfiguration update` rebuilds the whole window from what it is
  given, so a window that differs keeps its effective date (`startDate`, passed as
  `--start-date`) and its blackout dates (`notAllowedDates`, which have no flag, so the
  window is then updated from a file).
- Every Azure role assignment checks its principal and its scope first (az reads an
  empty `--scope` as the whole subscription); the KMS state and the KMS key are acted on
  only when Azure answers clearly (an existing key is never given a new version); a
  soft-deleted vault is recovered only if it was deleted from this resource group, and
  back into it.
- On a reused cluster with local accounts disabled, create-aks stops before changing
  anything if the cluster has no AKS-managed Entra ID, and assigns no Azure role if it
  authorizes with Kubernetes RBAC (where such a role gives nothing).
- The kubeconfig's kubelogin entry names the subscription (`--subscription`), so kubectl
  gets its token from the account the role was given to; the Key Vault key commands
  name it too.
- The `Microsoft.Compute/EncryptionAtHost` feature is required only when a pool will be
  created.
- `AKS_TIER` takes `standard`, `free`, or empty (leave it). Premium is refused, and so is
  setting a tier on a Premium cluster: entering or leaving Premium also changes the
  support plan, which create-aks does not manage.
- `delete-aks` checks every cluster in the subscription that the delete leaves in
  place, and keeps the Key Vault and the identity, even when create-aks made them,
  while any such cluster uses them. A cluster's current key does not show a vault it
  used before moving to another key, though its older Secrets may still need that
  vault's key. So create-aks records on each vault every cluster it gives the vault to
  (tag `aei-kms-clusters`), and `delete-aks` keeps a vault whose record names any
  cluster that stays (or names none at all). An existing vault with no record, reused
  by a cluster, is recorded as `*` (shared, users unknown), never as that cluster
  alone. A failed listing of the group's vaults stops the delete (az lists them with
  `--resource-type vault`; without it, az 2.93 answers a listing error with an empty
  list). When the whole group would go and a
  cluster outside it uses, or is recorded on, a vault or identity in it, `delete-aks`
  deletes nothing. A cluster given a vault by hand, and since moved off it, cannot be
  seen; neither can clusters in other subscriptions.
- az's warnings and errors are kept apart from the values passed on (the KMS key id,
  each Secret's JSON).

Also seen there, and worth knowing for AEI's runs:

- With no NetworkPolicy, a Kata pod reaches the node's instance metadata endpoint
  (169.254.169.254) and gets an ARM token for every managed identity on its node,
  chosen by client id: the kubelet identity (AcrPull on the attached registry) and
  the add-on identities. A NetworkPolicy blocks it, but with Cilium an `ipBlock` of
  `0.0.0.0/0` covers only addresses outside the cluster, so a policy that should
  allow everything else needs a separate rule for pods (`namespaceSelector: {}`).
- AKS's own IMDS restriction (preview, `az aks update --enable-imds-restriction` with
  the aks-preview extension; API field `networkProfile.podLinkLocalAccess`) is not
  used: AKS refuses it while Defender for Containers' security agent extension
  (`azuresecuritylinuxagent`) is installed, which a subscription's Defender policy
  does on its own.
- The wireserver (168.63.129.16) is already blocked for pods by AKS.
- A Kata VM gets its memory from the pod's memory limit: about 470 MiB of guest
  memory with no limit, about 975 MiB with a 1 GiB limit.

## Bicep instead of the script (prototype)

[main.bicep](main.bicep) declares the Azure resources `create-aks` created before the
hardening above, with the defaults it had then; it has none of that hardening yet
(no Cilium, encryption at host, Trusted Launch, user-assigned identity, disabled local
accounts, tier, image cleaner, maintenance windows or KMS):

- the AKS cluster: system pool (`Standard_D2s_v7`, Azure Linux) and Kata pool
  (`workloadRuntime: KataVmIsolation`, `Standard_D4s_v7`, autoscaling 1-3, taint
  `aei.dev/agent-runs=true:NoSchedule`), upgrade channels `stable` / `NodeImage`,
  system-assigned identity, no SSH key, Microsoft Entra ID with Azure RBAC
  (`entraId`, `entraAdminGroups`; added after the check below, and not deployed from
  this file since);
- a Basic container registry, and AcrPull on it for the kubelet identity (what
  `--attach-acr` does);
- only when `publicIpName` is set: a Standard static IPv4 public IP (with
  `publicIpDnsLabel`, a DNS name), and Network Contributor on it for the cluster
  identity.

Each resource carries the `aei-created-by=make-create-aks` tag, so `make delete-aks`
removes them as it does the script's. Parameters are named after the `AKS_*`
variables (see the `@description` of each). The file names no subscription, tenant
or secret; pass real values with `-p` on the command line, and do not commit a
`.bicepparam` file that holds them.

**Redeploying a cluster made before `entraId` existed:** the template now turns
Microsoft Entra ID on by default, and on an existing cluster that cannot be undone.
For a cluster without Entra ID that should stay that way, pass `-p entraId=false` on
every deployment; `what-if` shows the change (an `aadProfile` added) if you forget.

```sh
az group create -n aei -l westus2 --tags aei-created-by=make-create-aks
az deployment group what-if -g aei -f hack/aks/main.bicep -p publicIpName=aei-ip   # preview
az deployment group create  -g aei -f hack/aks/main.bicep -p publicIpName=aei-ip   # bills
az aks get-credentials -g aei -n aei --admin --file ~/.kube/aei-aks-aei.kubeconfig
```

`--admin` is the cluster's local admin certificate, which `create-aks` writes too.
Without it, on a cluster with Entra ID (`entraId`, the default), you get a kubeconfig
for your Entra identity instead: see [Entra ID user credentials](#entra-id-user-credentials)
for what that needs, and set `KUBECONFIG` on that command as shown there.

How the two compare:

| | `make create-aks` (script) | `main.bicep` |
|---|---|---|
| Resource group | creates it, tagged | must exist; create it yourself (tagged, so `delete-aks` removes the whole group) |
| Preview | `AKS_DRY_RUN=1` prints az commands | `what-if` asks Azure for the diff; exact for a new group, but on a live cluster it lists every server-side default the template omits as a "Delete" (a redeploy does not actually remove them) |
| Re-run on an existing cluster | reuses an existing pool as it is (counts, taints) | re-applies every declared setting. With the same parameters it changes nothing, and an autoscaled pool keeps its current count; a redeploy with other pool settings changes the live pools (not tested) |
| Busy cluster | waits and retries for up to 20 minutes | a deployment (and `what-if`) is refused at preflight with OperationNotAllowed; re-run it once the other operation ends |
| Order of operations | create cluster, add Kata pool, `az aks update` (attach registry, reconcile), retry while the cluster is busy | one deployment; Azure orders the resources |
| Registry name default | `aei` + sha256 of subscription/group/cluster | `aei` + `uniqueString(group, cluster)`; pass `acrName` to match, or `AKS_ACR_NAME` to `delete-aks` when it keeps the group |
| Existing registry (`AKS_ATTACH_ACR`) | yes | not modelled (`createAcr=false` and assign AcrPull yourself) |
| Preflight (az version, provider registration, subscription shown) | yes | no; a missing provider fails the deployment |
| kubeconfig, Kata smoke pod, StorageClass report, next-step commands | yes | no; run them after the deployment |

Either way, the role assignments need Owner or User Access Administrator on the
resource group.

What has been checked (2026-11-15, westus2, defaults plus `publicIpName` and
`publicIpDnsLabel`):

- `az bicep build` and `az bicep lint` pass; `what-if` against a group that did not
  exist yet listed exactly the resources above.
- The deployment succeeded first time, in one step. The cluster has both pools as
  declared (the Kata pool with `KataVmIsolation`, autoscaling 1-3 and its taint) and
  the `stable` / `NodeImage` channels.
- The `kata-vm-isolation` RuntimeClass was there without the `az aks update` the
  script runs after adding the pool. A pod with only that RuntimeClass and the
  toleration ran on the Kata pool in a Kata VM (guest kernel differs from the node's),
  from an image in the new registry, pulled with no pull secret (AcrPull works).
- A LoadBalancer Service with the two annotations got the static address (the
  Network Contributor assignment works).
- Minutes after creation, the subscription's Azure Policy installed the Defender
  extension; while it did, `what-if` and a redeploy were refused (the busy-cluster
  row above).
- A redeploy with the same parameters succeeded in about two minutes with no change
  and no node replaced. After the autoscaler had grown the Kata pool to two nodes
  for 25 Kata pods, another redeploy (the template says `count: 1`) left both nodes
  and every pod as they were.

Not tested: redeploying with different pool settings (VM size, taints), which AKS
may refuse on an existing pool or apply by replacing nodes.

Why keep the script: the steps Bicep cannot do (preflight, kubeconfig, the smoke pod,
the printed `make deploy` command) are most of `create-aks`, and its reuse-as-is
behavior is safer for a cluster that may have agents running. Bicep is a good fit if
the cluster should be managed declaratively, for example from CI with `what-if` on
every change; `cluster.sh` could then deploy `main.bicep` and keep only its
before-and-after steps.
