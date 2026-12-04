#!/usr/bin/env bash
# Create (or delete) an AKS cluster that satisfies AEI. AKS is ONE example of such a
# cluster, the way kind is for the dev loop: AEI itself needs only a kubeconfig, and
# nothing in the standard depends on Azure.
#
#   cluster.sh create   resource group + AKS cluster with two node pools + (optional)
#                       container registry; writes a kubeconfig FILE and prints the
#                       `make push / deploy` commands to run next. Idempotent: every
#                       step is skipped when its resource already exists.
#   cluster.sh delete   remove what `create` made. Prints the plan and stops unless
#                       AKS_CONFIRM_DELETE=<resource group> is set.
#
# WHAT "satisfies AEI" means here: a cluster the controller can run on, a registry
# its nodes can pull from, and a RuntimeClass for the 'isolated' provider class. On
# AKS that RuntimeClass is 'kata-vm-isolation' (Pod Sandboxing: each pod in its own
# Kata VM). AKS ships the RuntimeClass on every cluster, with a node selector of its
# own, so its pods run only on nodes of a pool created with --workload-runtime
# KataVmIsolation (and stay Pending if there is none). Such a pool needs the Azure
# Linux OS SKU and a Generation 2 VM size with nested virtualization
# (https://learn.microsoft.com/azure/aks/use-pod-sandboxing; its examples use the
# Dsv3 series, the default here is the current Dsv7 series, which has both).
#
# The cluster keeps itself current, with the two channels AKS Automatic presets, on
# an ordinary (Standard) cluster: Kubernetes upgrades on the 'stable' channel and
# node OS images on the 'NodeImage' channel. The AKS Automatic SKU itself is not
# used: it manages the node pools for you, which rules out choosing a Kata pool.
#
# So the cluster has two pools: a small system pool (controller, add-ons), and a
# Kata pool for agent runs.
#
# Every setting is an environment variable (make passes its command-line variables
# through), with the defaults below. AKS_DRY_RUN=1 prints the Azure commands instead
# of running them and assumes nothing exists yet, so it shows the full sequence.
#
# Requires: az 2.80.0 or later (for --workload-runtime) and kubectl. Works under
# macOS's bash 3.2.
set -o errexit -o nounset -o pipefail

AKS_RESOURCE_GROUP="${AKS_RESOURCE_GROUP:-aei}"
AKS_CLUSTER="${AKS_CLUSTER:-aei}"
AKS_LOCATION="${AKS_LOCATION:-westus2}"
# Subscription name or id. Empty means the az CLI's current default; either way the
# resolved id is shown first and pinned on every command.
AKS_SUBSCRIPTION="${AKS_SUBSCRIPTION:-}"
# The version to CREATE with; empty leaves it to AKS's default. Pod Sandboxing needs
# 1.27 or later. It is a starting point, not a pin, unless the channel below is none.
AKS_KUBERNETES_VERSION="${AKS_KUBERNETES_VERSION:-}"
# Automatic upgrades, applied at creation and re-applied on every run.
#   Kubernetes: stable (latest patch of minor N-1) | patch | rapid | node-image | none
#   Node OS:    NodeImage (a fresh node image, about weekly) | SecurityPatch | Unmanaged | None
# 'none' / 'None' turn them off. Upgrades reimage nodes, which ends any run on them;
# an AKS planned-maintenance window (not set here) controls when.
AKS_AUTO_UPGRADE_CHANNEL="${AKS_AUTO_UPGRADE_CHANNEL:-stable}"
AKS_NODE_OS_UPGRADE_CHANNEL="${AKS_NODE_OS_UPGRADE_CHANNEL:-NodeImage}"
# Microsoft Entra ID for the cluster's API: people sign in with Entra identities, and
# Azure RBAC authorizes their Kubernetes requests. Many organizations' Azure Policy
# refuses an AKS cluster without it (RequestDisallowedByPolicy, citing
# Azure_KubernetesService_AuthN_Enabled_Microsoft_Entra_ID).
#   AKS_ENTRA_ID=true (the default) | false
#   AKS_ENTRA_ADMIN_GROUPS=<group object id>[,<id>...]   Entra groups made cluster
#                          admins. Empty: none; the admin kubeconfig (below) needs
#                          no group, and people can be given an Azure RBAC role.
# Applied when the cluster is CREATED. A reused cluster keeps what it has: turning
# Entra ID on cannot be undone, so create-aks never does it on its own.
AKS_ENTRA_ID="${AKS_ENTRA_ID:-true}"
AKS_ENTRA_ADMIN_GROUPS="${AKS_ENTRA_ADMIN_GROUPS:-}"
# Local accounts (the cluster's static admin certificate). With them disabled, the
# only way in is an Entra identity with a role on the cluster, so a leaked kubeconfig
# expires with its Entra token. Disabling them needs AKS_ENTRA_ID=true, and kubelogin
# on your PATH (https://azure.github.io/kubelogin/): create-aks then gives YOU the
# "Azure Kubernetes Service RBAC Cluster Admin" role on the cluster (by object id,
# from your az token, so it needs no Microsoft Graph access) and writes a kubeconfig
# that signs in as your az account through kubelogin.
#   AKS_DISABLE_LOCAL_ACCOUNTS=true (the default) | false
#   AKS_GRANT_CREATOR_ADMIN=true (the default) | false   the role above; false when
#                          AKS_ENTRA_ADMIN_GROUPS (or another role) already covers you
# Applied when the cluster is CREATED. A reused cluster keeps what it has: disabling
# them later leaves every admin certificate already issued valid until the cluster's
# certificates are rotated (az aks rotate-certs, which replaces the cluster CA and
# restarts nodes), so create-aks only says how.
AKS_DISABLE_LOCAL_ACCOUNTS="${AKS_DISABLE_LOCAL_ACCOUNTS:-true}"
AKS_GRANT_CREATOR_ADMIN="${AKS_GRANT_CREATOR_ADMIN:-true}"

# Networking: Azure CNI in overlay mode with the Cilium dataplane, which is also the
# cluster's NetworkPolicy engine. Without one, AKS accepts NetworkPolicies (AEI ships
# some) but nothing enforces them. Cilium enforces them for Kata pods too, ingress
# and egress (checked on AKS 1.36). AKS_CILIUM=false leaves networking to AKS's
# default, which has no policy engine. Applied at creation only.
AKS_CILIUM="${AKS_CILIUM:-true}"
# Encryption at host: the VMs' temporary disks and disk caches are encrypted too
# (OS and data disks always are). Both pools. It needs the subscription feature
# Microsoft.Compute/EncryptionAtHost registered once (create-aks checks, and says
# how). Applied when each pool is created; an existing pool keeps what it has.
AKS_ENCRYPTION_AT_HOST="${AKS_ENCRYPTION_AT_HOST:-true}"
# Trusted Launch (Secure Boot and vTPM) for the SYSTEM pool. Not for the Kata pool:
# AKS refuses it on a Pod Sandboxing pool (TrustedLaunchIncompatibleWithConfig).
# Applied when the pool is created.
AKS_SYSTEM_TRUSTED_LAUNCH="${AKS_SYSTEM_TRUSTED_LAUNCH:-true}"
# The cluster's control-plane identity: a user-assigned managed identity created in
# the resource group (tagged, so delete-aks removes it), named below. Key Vault KMS
# (below) requires a user-assigned identity. A reused cluster keeps its identity.
AKS_IDENTITY_NAME="${AKS_IDENTITY_NAME:-${AKS_CLUSTER}-identity}"
# Pricing tier: standard (a financially backed API server SLA, and the tier AKS
# recommends for production) | free. Re-applied on every run; changing it restarts
# nothing. Empty leaves it as it is. Premium is not offered: entering or leaving it
# also changes the cluster's support plan (AKSLongTermSupport), which create-aks
# does not manage, so a reused Premium cluster needs AKS_TIER= (empty).
AKS_TIER="${AKS_TIER-standard}"
# Image cleaner: removes unused images with known vulnerabilities from the nodes,
# every this many hours. Re-applied on every run. Empty leaves it as it is.
AKS_IMAGE_CLEANER_HOURS="${AKS_IMAGE_CLEANER_HOURS-168}"
# Planned maintenance: when the two upgrade channels above may act (an upgrade
# reimages nodes, which ends any run on them). Weekly windows of
# AKS_MAINTENANCE_DURATION hours (at least 4) on AKS_MAINTENANCE_DAY, starting at
# the two times below, at AKS_MAINTENANCE_UTC_OFFSET. Re-applied on every run.
# AKS_MAINTENANCE_DAY= (empty) leaves the cluster's windows as they are.
AKS_MAINTENANCE_DAY="${AKS_MAINTENANCE_DAY-Sunday}"
AKS_MAINTENANCE_UPGRADE_START="${AKS_MAINTENANCE_UPGRADE_START:-06:00}"
AKS_MAINTENANCE_NODE_OS_START="${AKS_MAINTENANCE_NODE_OS_START:-10:00}"
AKS_MAINTENANCE_DURATION="${AKS_MAINTENANCE_DURATION:-4}"
AKS_MAINTENANCE_UTC_OFFSET="${AKS_MAINTENANCE_UTC_OFFSET:-+00:00}"
# Key Vault KMS: Kubernetes Secrets are encrypted in etcd with a key in an Azure Key
# Vault created in the resource group (RBAC authorization, tagged). Off by default.
#   AKS_KMS=true | false (the default)
#   AKS_KMS_KEY_VAULT=<name>   default: derived, like the registry's
#   AKS_KMS_RETENTION_DAYS=90  how long a deleted vault (and its key) can be
#                              recovered; delete-aks leaves it soft-deleted that long,
#                              and its name taken, unless you purge it
# The key is created once and never rotated by create-aks. Losing it loses every
# Secret, so do not purge the vault while the cluster lives. Needs a user-assigned
# cluster identity (the default above); a reused cluster with a system-assigned one
# is refused before anything changes.
AKS_KMS="${AKS_KMS:-false}"
AKS_KMS_KEY_VAULT="${AKS_KMS_KEY_VAULT:-}"
AKS_KMS_RETENTION_DAYS="${AKS_KMS_RETENTION_DAYS:-90}"
# Turning KMS on encrypts only what is written from then on, so after create-aks turns
# it on, it rewrites every Secret in the cluster, unchanged (which needs read and
# update on Secrets in every namespace). On a cluster whose KMS was turned on some other
# way it does not, unless this is true.
AKS_KMS_REWRITE_SECRETS="${AKS_KMS_REWRITE_SECRETS:-false}"
# API server authorized IP ranges: only these CIDRs (comma-separated) reach the
# public API server. Empty (the default): any address, with Entra ID deciding who
# gets in. Re-applied on every run when set; never cleared by create-aks. CAUTION:
# use the address Azure sees, which a VPN or a secure-access client (one that
# tunnels traffic to Azure) can make different from the one an IP-echo site reports;
# a wrong range locks kubectl out, while `az aks command invoke` still works.
AKS_API_AUTHORIZED_IP_RANGES="${AKS_API_AUTHORIZED_IP_RANGES:-}"

# System pool: the AEI controller and cluster add-ons. No agent run needs to land here.
AKS_SYSTEM_POOL="${AKS_SYSTEM_POOL:-system}"
AKS_SYSTEM_NODE_COUNT="${AKS_SYSTEM_NODE_COUNT:-1}"
AKS_SYSTEM_VM_SIZE="${AKS_SYSTEM_VM_SIZE:-Standard_D2s_v7}"

# Kata pool: where isolated runs execute. The VM size must be Generation 2 with
# nested virtualization. Pool names are at most 12 lowercase alphanumerics.
AKS_KATA_POOL="${AKS_KATA_POOL:-kata}"
# The pool starts at AKS_KATA_NODE_COUNT nodes and the cluster autoscaler then keeps
# it between AKS_KATA_MIN_COUNT and AKS_KATA_MAX_COUNT: it adds a node when a run's
# pod cannot be scheduled, and removes one that has stayed underused (it does not
# evict a running Sandbox pod to do so). AKS_KATA_AUTOSCALE=false makes it a fixed
# pool of AKS_KATA_NODE_COUNT.
#
# AKS_KATA_MIN_COUNT=0 lets the pool empty out when nothing runs: a node comes back
# for the next Kata pod in about two minutes. It only reaches zero when nothing but
# agent runs and DaemonSets is on it. The AKS_KATA_TAINT below arranges that by
# keeping every pod without the toleration (the AEI controller, an app) on the
# system pool; with AKS_KATA_TAINT= (no taint) such pods can hold a node. The default
# stays at 1, so a run does not wait for a node to start.
#
# What "cannot be scheduled" means for AEI: its runtime pods set no resource
# requests, so the scheduler counts only the RuntimeClass's fixed 600Mi of memory
# per pod. A Standard_D4s_v7 node therefore takes about 18 runs before the next one
# waits for a new node, and CPU is not counted at all.
#
# These apply when the pool is CREATED. An existing pool is reused as it is.
AKS_KATA_NODE_COUNT="${AKS_KATA_NODE_COUNT:-1}"
AKS_KATA_AUTOSCALE="${AKS_KATA_AUTOSCALE:-true}"
AKS_KATA_MIN_COUNT="${AKS_KATA_MIN_COUNT:-1}"
AKS_KATA_MAX_COUNT="${AKS_KATA_MAX_COUNT:-3}"
AKS_KATA_VM_SIZE="${AKS_KATA_VM_SIZE:-Standard_D4s_v7}"
# The taint put on the Kata pool's nodes when the pool is created, reserving them
# for agent runs: pods without a matching toleration (the AEI controller, add-ons,
# anything else) stay on the system pool, so the Kata pool holds only runs. The
# printed `make deploy` command passes it as RUNTIME_TOLERATIONS, which makes the
# 'isolated' class's runs tolerate it. Format: key=value:Effect, as for
# `az aks nodepool add --node-taints` (the kubernetes.azure.com/ prefix is reserved
# by AKS). Empty means no taint: any pod may then land on the Kata pool.
# Applied at creation only; an existing pool keeps the taints it has.
AKS_KATA_TAINT="${AKS_KATA_TAINT-aei.dev/agent-runs=true:NoSchedule}"
# The RuntimeClass AKS provides for Pod Sandboxing; passed to AEI as ISOLATION_CLASS.
AKS_RUNTIME_CLASS="${AKS_RUNTIME_CLASS:-kata-vm-isolation}"

# Where the cluster's credentials go. Always a file of its own, replaced whole on
# every run; never merged into ~/.kube/config. On a cluster with local accounts
# disabled (the default above) it signs in as your az account through kubelogin; on
# one with them enabled it holds the cluster's local admin certificate, which needs
# no kubelogin and no role on the cluster. See "Entra ID user credentials" in
# hack/aks/README.md.
AKS_KUBECONFIG="${AKS_KUBECONFIG:-${HOME}/.kube/aei-aks-${AKS_CLUSTER}.kubeconfig}"

# Registry. By default an Azure Container Registry is created in the resource group
# and attached to the cluster (the kubelet identity gets AcrPull, so no pull secrets).
#   AKS_CREATE_ACR=false   no registry: bring your own and make it pullable yourself.
#   AKS_ATTACH_ACR=<name or resource id>   attach an existing registry instead.
#   AKS_ACR_NAME=<name>    name for the created registry (globally unique, 5-50
#                          lowercase alphanumerics). Default: derived, see below.
AKS_CREATE_ACR="${AKS_CREATE_ACR:-true}"
AKS_ATTACH_ACR="${AKS_ATTACH_ACR:-}"
AKS_ACR_NAME="${AKS_ACR_NAME:-}"
AKS_ACR_SKU="${AKS_ACR_SKU:-Basic}"

# A static public IP for an app on the cluster (optional; AEI itself needs none). An
# app that must be reachable at an address that does not change, one you can give to
# a DNS record, an OAuth app's callback or a webhook, puts it on a Service of type
# LoadBalancer; `create` prints the two annotations that do that.
#   AKS_PUBLIC_IP=<name>           create (or reuse) a Standard, static IPv4 address
#                                  with this name. Empty (the default): none.
#   AKS_PUBLIC_IP_DNS_LABEL=<label>  also give it the DNS name
#                                  <label>.<location>.cloudapp.azure.com, known before
#                                  the address is (the label must be unique in the
#                                  region). Applied at creation only.
# The address lives in AKS_RESOURCE_GROUP, not in the cluster's managed node resource
# group, so it is not tied to any one Service: deleting and re-creating the Service
# (a redeploy) keeps it. delete-aks removes it with the rest. The cluster's identity
# is given Network Contributor on that one address, which the cloud provider needs to
# use an address outside the node resource group.
AKS_PUBLIC_IP="${AKS_PUBLIC_IP:-}"
AKS_PUBLIC_IP_DNS_LABEL="${AKS_PUBLIC_IP_DNS_LABEL:-}"

AKS_DRY_RUN="${AKS_DRY_RUN:-}"
AKS_CONFIRM_DELETE="${AKS_CONFIRM_DELETE:-}"

# Ownership marker. `create` puts it on each resource IT creates and on nothing it
# merely reuses; `delete` removes only resources that carry it.
OWNER_TAG_KEY="aei-created-by"
OWNER_TAG_VALUE="make-create-aks"
OWNER_TAG="${OWNER_TAG_KEY}=${OWNER_TAG_VALUE}"

die() { echo "ERROR: $*" >&2; exit 1; }
say() { echo "==> $*"; }
dry() { [ -n "${AKS_DRY_RUN}" ]; }
lower() { printf '%s' "$1" | tr '[:upper:]' '[:lower:]'; }

# run executes a command that CHANGES something, echoing it first. Under
# AKS_DRY_RUN it only echoes. Read-only queries call az directly.
run() {
	printf '+'
	printf ' %q' "$@"
	printf '\n'
	dry || "$@"
}

# run_when_idle is run for a change to an existing cluster. AKS takes one change at a
# time per cluster and refuses the next while another is in progress, as
# OperationNotAllowed or EtagMismatch ("Another operation is in progress"); the other
# one need not be ours: a subscription's Azure Policy
# (deployIfNotExists) can install an add-on or extension on a new cluster a few
# minutes after it is created. So on that error it waits and tries again, for up to
# 20 minutes; any other error fails at once.
run_when_idle() {
	printf '+'
	printf ' %q' "$@"
	printf '\n'
	dry && return 0
	local attempt out lower
	for attempt in $(seq 1 40); do
		if out="$("$@" 2>&1)"; then
			[ -z "${out}" ] || printf '%s\n' "${out}"
			return 0
		fi
		# Matched in lower case: AKS words the same refusal several ways.
		lower="$(printf '%s' "${out}" | tr '[:upper:]' '[:lower:]')"
		case "${lower}" in
			*operationnotallowed*|*etagmismatch*|*"another operation"*|*"in progress"*|*"in-progress"*)
				echo "    the cluster is busy with another operation; retrying in 30s (${attempt}/40):"
				printf '%s\n' "${out}" | grep -m1 -E "Message:|ERROR:" | cut -c1-200 | sed 's/^/      /'
				sleep 30 ;;
			*)
				printf '%s\n' "${out}" >&2
				return 1 ;;
		esac
	done
	printf '%s\n' "${out}" >&2
	die "the cluster stayed busy for 20 minutes; re-run create-aks once its other operation has finished"
}

SUB=""
SUB_NAME=""

# preflight: the tools exist, az is logged in, and the subscription is resolved and
# shown before anything is created or deleted.
preflight() {
	command -v az >/dev/null 2>&1 || die "the Azure CLI (az) is not installed: https://learn.microsoft.com/cli/azure/install-azure-cli"
	command -v kubectl >/dev/null 2>&1 || die "kubectl is not installed"

	local acct
	# ${arr[@]+...} keeps an empty array legal under nounset on bash 3.2.
	local sub_arg=()
	[ -z "${AKS_SUBSCRIPTION}" ] || sub_arg=(--subscription "${AKS_SUBSCRIPTION}")
	if acct="$(az account show ${sub_arg[@]+"${sub_arg[@]}"} --query '[id,name,tenantId,user.name]' -o tsv 2>/dev/null)" && [ -n "${acct}" ]; then
		SUB="$(printf '%s\n' "${acct}" | sed -n 1p)"
		SUB_NAME="$(printf '%s\n' "${acct}" | sed -n 2p)"
		say "subscription: ${SUB_NAME} (${SUB})"
		echo "    tenant: $(printf '%s\n' "${acct}" | sed -n 3p)   signed in as: $(printf '%s\n' "${acct}" | sed -n 4p)"
	elif dry; then
		SUB="<subscription-id>"
		say "subscription: not resolved (az is not logged in, or cannot see AKS_SUBSCRIPTION); dry run continues with a placeholder"
	elif [ -n "${AKS_SUBSCRIPTION}" ]; then
		die "az cannot use subscription '${AKS_SUBSCRIPTION}'. Run 'az login', then 'az account list -o table' to see what is available."
	else
		die "az is not logged in. Run 'az login' (and 'az account set --subscription <id>' or pass AKS_SUBSCRIPTION=<id> to choose a subscription)."
	fi
}

# require_kata_flag: --workload-runtime moved from the aks-preview extension into
# the core CLI in 2.80.0. The check is for the flag, not a version number. The
# advice is to upgrade, not to add the extension: the extension tracks the newest
# core CLI, and on an old one `az aks create` crashes inside it.
require_kata_flag() {
	local help
	help="$(az aks nodepool add --help 2>/dev/null || true)"
	case "${help}" in
		*--workload-runtime*) return 0 ;;
	esac
	local msg="this az CLI has no 'az aks nodepool add --workload-runtime' (needed for the Kata pool). Upgrade the Azure CLI to 2.80.0 or later ('az upgrade', or your package manager)."
	if dry; then echo "WARNING: ${msg}"; else die "${msg}"; fi
}

# require_provider: a subscription must have a resource provider registered before
# anything of that type can be created in it, and a subscription that has never held
# a registry (or a cluster) has not. Registering is a one-time change to the
# subscription, so it is left to its owner: this only checks, before anything is
# created, and says what to run.
require_provider() {
	dry && return 0
	local state
	state="$(az provider show --subscription "${SUB}" --namespace "$1" --query registrationState -o tsv 2>/dev/null || true)"
	[ "${state}" = Registered ] || die "subscription ${SUB} has not registered the $1 resource provider (state: ${state:-unknown}), which $2 needs. Register it once, then re-run:
  az provider register --subscription ${SUB} --namespace $1 --wait${3:+
$3}"
}

# require_feature: like require_provider, for a subscription feature flag (e.g.
# Microsoft.Compute/EncryptionAtHost). Registering is again left to the owner.
require_feature() {
	dry && return 0
	local state
	state="$(az feature show --subscription "${SUB}" --namespace "$1" --name "$2" --query properties.state -o tsv 2>/dev/null || true)"
	[ "${state}" = Registered ] || die "subscription ${SUB} has not registered the feature $1/$2 (state: ${state:-unknown}), which $3 needs. Register it once (it can take a few minutes), then re-run:
  az feature register --subscription ${SUB} --namespace $1 --name $2
  az provider register --subscription ${SUB} --namespace $1${4:+
$4}"
}

# name_hash: names that must be unique across Azure (registry, Key Vault) are derived
# from a hash that is stable for this subscription + group + cluster (re-runs find the
# same resource) and unlikely to collide with anyone else's.
name_hash() {
	local sum
	if command -v sha256sum >/dev/null 2>&1; then
		sum="$(printf '%s' "${SUB}/${AKS_RESOURCE_GROUP}/${AKS_CLUSTER}" | sha256sum)"
	else
		sum="$(printf '%s' "${SUB}/${AKS_RESOURCE_GROUP}/${AKS_CLUSTER}" | shasum -a 256)"
	fi
	echo "${sum:0:12}"
}
default_acr_name() { echo "aei$(name_hash)"; }
default_kv_name()  { echo "aeikv$(name_hash)"; }

# creator_identity sets CREATOR_OID and CREATOR_TYPE to the object id and kind of the
# identity az is signed in as. The object id is read from az's own ARM access token
# (its oid claim; the token is never printed), not from Microsoft Graph, which some
# tenants' conditional access blocks for the Azure CLI.
CREATOR_OID=""
CREATOR_TYPE=""
creator_identity() {
	[ -z "${CREATOR_OID}" ] || return 0
	if dry; then CREATOR_OID="<your object id>"; CREATOR_TYPE=User; return 0; fi
	local payload claims
	payload="$(az account get-access-token --subscription "${SUB}" --query accessToken -o tsv | cut -d. -f2 | tr '_-' '/+')" \
		|| die "could not get an access token from az to read your object id"
	case $(( ${#payload} % 4 )) in 2) payload="${payload}==" ;; 3) payload="${payload}=" ;; esac
	claims="$(printf '%s' "${payload}" | base64 --decode 2>/dev/null || printf '%s' "${payload}" | base64 -D 2>/dev/null || true)"
	CREATOR_OID="$(printf '%s' "${claims}" | tr ',{}' '\n\n\n' | sed -n 's/^ *"oid" *: *"\([0-9a-fA-F-]*\)".*$/\1/p' | head -1)"
	[ -n "${CREATOR_OID}" ] || die "could not read your object id from az's access token"
	case "$(az account show --subscription "${SUB}" --query user.type -o tsv 2>/dev/null)" in
		servicePrincipal) CREATOR_TYPE=ServicePrincipal ;;
		*) CREATOR_TYPE=User ;;
	esac
}

# ensure_role <object id> <User|ServicePrincipal> <role> <scope> <who, for messages>
# assigns the role once. It names the principal by object id and never resolves it
# through Microsoft Graph. A principal created moments ago can take a minute to be
# visible to role assignment, so it retries. Both the principal and the scope are
# checked first: az reads an empty --scope as the whole subscription, so a failed
# lookup must never reach it. Every scope here is a resource in AKS_RESOURCE_GROUP.
ensure_role() {
	if ! dry; then
		case "$1" in
			*[!0-9a-fA-F-]*|"") die "refusing to assign '$3': '$1' is not an object id (for $5); nothing was assigned" ;;
		esac
		case "$(lower "$4")" in
			"$(lower "/subscriptions/${SUB}/resourceGroups/${AKS_RESOURCE_GROUP}/providers/")"?*) ;;
			*) die "refusing to assign '$3' to $5: scope '$4' is not a resource in resource group ${AKS_RESOURCE_GROUP} (a failed lookup?); nothing was assigned" ;;
		esac
	fi
	if dry; then
		run az role assignment create --subscription "${SUB}" --assignee-object-id "$1" --assignee-principal-type "$2" \
			--role "$3" --scope "$4" --output none
		return 0
	fi
	if [ -n "$(az role assignment list --subscription "${SUB}" --assignee-object-id "$1" --fill-principal-name false \
		--scope "$4" --role "$3" --query '[].id' -o tsv 2>/dev/null)" ]; then
		echo "    $5 already has '$3' there"
		return 0
	fi
	local i
	for i in 1 2 3 4 5 6; do
		if run az role assignment create --subscription "${SUB}" --assignee-object-id "$1" --assignee-principal-type "$2" \
			--role "$3" --scope "$4" --output none; then
			return 0
		fi
		[ "${i}" != 6 ] || die "could not give $5 the role '$3' on $4 (assigning roles needs Owner or User Access Administrator)"
		echo "    retrying in 20s"
		sleep 20
	done
}

# cluster_id and cluster_principal: the cluster's resource id, and the object id of
# its control-plane identity, system-assigned or user-assigned.
cluster_id() {
	if dry; then echo "<cluster id>"; return 0; fi
	az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" --query id -o tsv
}
cluster_principal() {
	if dry; then echo "<cluster identity>"; return 0; fi
	az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" \
		--query "identity.principalId || values(identity.userAssignedIdentities || \`{}\`)[0].principalId" -o tsv
}

# resource_tag prints the ownership tag's value on a resource, or nothing.
group_tag()   { az group show --subscription "${SUB}" -n "${AKS_RESOURCE_GROUP}" --query "tags.\"${OWNER_TAG_KEY}\"" -o tsv 2>/dev/null || true; }
cluster_tag() { az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" --query "tags.\"${OWNER_TAG_KEY}\"" -o tsv 2>/dev/null || true; }
acr_tag()     { az acr show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "$1" --query "tags.\"${OWNER_TAG_KEY}\"" -o tsv 2>/dev/null || true; }
ip_tag()      { az network public-ip show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "$1" --query "tags.\"${OWNER_TAG_KEY}\"" -o tsv 2>/dev/null || true; }
identity_tag() { az identity show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "$1" --query "tags.\"${OWNER_TAG_KEY}\"" -o tsv 2>/dev/null || true; }
kv_tag()      { az keyvault show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "$1" --query "tags.\"${OWNER_TAG_KEY}\"" -o tsv 2>/dev/null || true; }

# KV_USERS_TAG on a Key Vault create-aks uses for KMS lists every cluster it gave
# the vault to ("<group>/<cluster>", lower case, space-separated; "*" once that no
# longer fits in a tag). A cluster that later moves to a key elsewhere still needs
# this vault's key for the Secrets written under it until they are rewritten, and
# its current key id no longer shows that, so delete-aks goes by this list.
KV_USERS_TAG=aei-kms-clusters
kv_user_entry() { lower "${AKS_RESOURCE_GROUP}/${AKS_CLUSTER}"; }
kms_record_user() {
	dry && return 0
	local users entry new
	entry="$(kv_user_entry)"
	users="$(az keyvault show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "$1" --query "tags.\"${KV_USERS_TAG}\" || ''" -o tsv)" \
		|| die "could not read which clusters use Key Vault '$1'; KMS was left as it is"
	case " ${users} " in *" ${entry} "*|" * ") return 0 ;; esac
	if [ -z "${users}" ]; then
		# A vault create-aks creates records its first cluster as it is created, so an
		# existing one with no record has users nobody wrote down (one made before the
		# record existed, or by hand). Recording only this cluster would make it look
		# safe to delete with this cluster; "*" keeps it "used by others" for good.
		new="*"
		echo "    the vault does not record which clusters used it before; recording it as shared (tag ${KV_USERS_TAG}=*)"
	else
		new="${users} ${entry}"
		[ "${#new}" -le 256 ] || new="*"
		echo "    recording on the vault that cluster '${AKS_CLUSTER}' uses it (tag ${KV_USERS_TAG})"
	fi
	run az tag update --subscription "${SUB}" --resource-id "$2" --operation Merge --tags "${KV_USERS_TAG}=${new}" --output none
}

# azure_has runs an `az ... show` and answers only what Azure confirms: the resource
# is there (exit 0), or Azure reports it missing (exit 3: ResourceNotFound, or
# ResourceGroupNotFound). Any other failure (throttling, a 5xx, the network) stops
# the run instead of being taken as "absent", which would create, or keep, on a
# wrong answer. Under AKS_DRY_RUN nothing is asked and everything is absent.
azure_has() {
	dry && return 1
	local out rc=0
	out="$("$@" -o none 2>&1)" || rc=$?
	case "${rc}" in
		0) return 0 ;;
		3) return 1 ;;
	esac
	printf '%s\n' "${out}" >&2
	die "could not tell whether it exists ('$*' failed with exit ${rc}, not 'not found'); stopping here. Re-run once Azure answers."
}
group_exists()   { azure_has az group show --subscription "${SUB}" -n "${AKS_RESOURCE_GROUP}"; }
cluster_exists() { azure_has az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}"; }
acr_exists()     { azure_has az acr show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "$1"; }
ip_exists()      { azure_has az network public-ip show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "$1"; }
identity_exists() { azure_has az identity show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "$1"; }
kv_exists()      { azure_has az keyvault show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "$1"; }

# public_ip creates (or reuses) AKS_PUBLIC_IP and lets the cluster use it. The role
# goes to the cluster's own (control plane) identity, which is what the cloud
# provider's load balancer code acts as, and is scoped to the one address.
public_ip() {
	[ -n "${AKS_PUBLIC_IP}" ] || return 0
	say "static public IP '${AKS_PUBLIC_IP}'${AKS_PUBLIC_IP_DNS_LABEL:+ (DNS label '${AKS_PUBLIC_IP_DNS_LABEL}')}"
	if ip_exists "${AKS_PUBLIC_IP}"; then
		echo "    exists; reusing"
	else
		local dns=()
		[ -z "${AKS_PUBLIC_IP_DNS_LABEL}" ] || dns=(--dns-name "${AKS_PUBLIC_IP_DNS_LABEL}")
		run az network public-ip create --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" \
			--name "${AKS_PUBLIC_IP}" --location "${AKS_LOCATION}" --sku Standard --version IPv4 \
			--allocation-method Static ${dns[@]+"${dns[@]}"} --tags "${OWNER_TAG}" --output none
	fi
	local principal ip_id="<public IP id>"
	principal="$(cluster_principal)"
	dry || ip_id="$(az network public-ip show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_PUBLIC_IP}" --query id -o tsv)"
	[ -n "${principal}" ] || die "cluster '${AKS_CLUSTER}' has no managed identity to give the public IP to"
	ensure_role "${principal}" ServicePrincipal "Network Contributor" "${ip_id}" "the cluster identity"
}

# maintenance sets (or updates) the two AKS-managed planned-maintenance windows, one
# per upgrade channel, from the AKS_MAINTENANCE_* settings. A window that already
# matches is left alone. `az aks maintenanceconfiguration update` replaces the whole
# window from what it is given, so the window's effective date (startDate) and any
# blackout dates (notAllowedDates) are read first and passed on: the date as
# --start-date, the blackout dates (which have no flag) in a file that holds the
# whole window.
maintenance() {
	[ -n "${AKS_MAINTENANCE_DAY}" ] || return 0
	say "maintenance windows: weekly on ${AKS_MAINTENANCE_DAY}, ${AKS_MAINTENANCE_DURATION}h from ${AKS_MAINTENANCE_UPGRADE_START} (Kubernetes) and ${AKS_MAINTENANCE_NODE_OS_START} (node OS), UTC${AKS_MAINTENANCE_UTC_OFFSET}"
	local pair name start want current dates since cfg since_json
	local since_arg=()
	for pair in "aksManagedAutoUpgradeSchedule ${AKS_MAINTENANCE_UPGRADE_START}" "aksManagedNodeOSUpgradeSchedule ${AKS_MAINTENANCE_NODE_OS_START}"; do
		name="${pair% *}"
		start="${pair#* }"
		want="${AKS_MAINTENANCE_DAY} 1 ${start} ${AKS_MAINTENANCE_DURATION} ${AKS_MAINTENANCE_UTC_OFFSET}"
		current=""
		dry || current="$(az aks maintenanceconfiguration list --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" \
			--cluster-name "${AKS_CLUSTER}" -o tsv --query "[?name=='${name}'].join(' ', [
				maintenanceWindow.schedule.weekly.dayOfWeek || '-', to_string(maintenanceWindow.schedule.weekly.intervalWeeks || \`0\`),
				maintenanceWindow.startTime || '-', to_string(maintenanceWindow.durationHours || \`0\`), maintenanceWindow.utcOffset || '-'])")" \
			|| die "could not read the cluster's maintenance windows; they were left as they are"
		if [ -z "${current}" ]; then
			run_when_idle az aks maintenanceconfiguration add --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" \
				--cluster-name "${AKS_CLUSTER}" --name "${name}" --schedule-type Weekly --day-of-week "${AKS_MAINTENANCE_DAY}" \
				--interval-weeks 1 --start-time "${start}" --duration "${AKS_MAINTENANCE_DURATION}" \
				--utc-offset "${AKS_MAINTENANCE_UTC_OFFSET}" --output none
			continue
		fi
		if [ "${current}" = "${want}" ]; then
			echo "    ${name}: already so; left as it is"
			continue
		fi
		since="$(az aks maintenanceconfiguration list --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" \
			--cluster-name "${AKS_CLUSTER}" -o tsv --query "[?name=='${name}'] | [0].maintenanceWindow.startDate || ''")" \
			|| die "could not read the effective date of maintenance window ${name}; it was left as it is"
		dates="$(az aks maintenanceconfiguration list --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" \
			--cluster-name "${AKS_CLUSTER}" -o json --query "[?name=='${name}'] | [0].maintenanceWindow.notAllowedDates || \`[]\`")" \
			|| die "could not read the blackout dates of maintenance window ${name}; it was left as it is"
		case "${since}" in
			"") since_arg=(); since_json="" ;;
			[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]) since_arg=(--start-date "${since}"); since_json=", \"startDate\": \"${since}\""
				echo "    ${name} takes effect on ${since}; that is kept" ;;
			*) die "unexpected effective date '${since}' on maintenance window ${name}; it was left as it is" ;;
		esac
		if [ "$(printf '%s' "${dates}" | tr -d ' \t\n')" = "[]" ]; then
			run_when_idle az aks maintenanceconfiguration update --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" \
				--cluster-name "${AKS_CLUSTER}" --name "${name}" --schedule-type Weekly --day-of-week "${AKS_MAINTENANCE_DAY}" \
				--interval-weeks 1 --start-time "${start}" --duration "${AKS_MAINTENANCE_DURATION}" \
				--utc-offset "${AKS_MAINTENANCE_UTC_OFFSET}" ${since_arg[@]+"${since_arg[@]}"} --output none
		else
			echo "    ${name} has blackout dates; they are kept"
			cfg="$(mktemp "${TMPDIR:-/tmp}/aei-maintenance.XXXXXX")"
			printf '{"properties": {"maintenanceWindow": {"schedule": {"weekly": {"intervalWeeks": 1, "dayOfWeek": "%s"}}, "startTime": "%s", "durationHours": %s, "utcOffset": "%s"%s, "notAllowedDates": %s}}}\n' \
				"${AKS_MAINTENANCE_DAY}" "${start}" "${AKS_MAINTENANCE_DURATION}" "${AKS_MAINTENANCE_UTC_OFFSET}" "${since_json}" "${dates}" >"${cfg}"
			run_when_idle az aks maintenanceconfiguration update --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" \
				--cluster-name "${AKS_CLUSTER}" --name "${name}" --config-file "${cfg}" --output none \
				|| { rm -f "${cfg}"; die "could not update maintenance window ${name}"; }
			rm -f "${cfg}"
		fi
	done
}

# kms turns on Key Vault KMS (AKS_KMS=true): a vault and key in the resource group,
# the roles that let you create the key and the cluster use it, then the cluster
# setting. A cluster that already has KMS keeps its key: create-aks never changes or
# rotates it. Turning KMS on encrypts only what is written from then on; kms_migrate
# rewrites the Secrets written before. Both run once the kubeconfig works, since
# kms_mark records the pending rewrite in the cluster.
kms() {
	[ "${AKS_KMS}" = true ] || return 0
	local kv="${AKS_KMS_KEY_VAULT:-$(default_kv_name)}" key=etcd-kms
	say "Key Vault KMS (vault '${kv}', key '${key}')"
	if ! dry; then
		# Only an explicit answer counts: a failed read must not pass for "off" and
		# lead to replacing a key the cluster already uses.
		local on
		on="$(az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" \
			--query "to_string(securityProfile.azureKeyVaultKms.enabled == \`true\`)" -o tsv)" \
			|| die "could not read whether cluster '${AKS_CLUSTER}' has KMS on; KMS was left as it is"
		case "${on}" in
			true)
				echo "    already on; left as it is (key $(az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" \
					--query securityProfile.azureKeyVaultKms.keyId -o tsv | sed 's#^https://##; s#/keys/#: #; s#/[^/]*$##'))"
				return 0 ;;
			false) ;;
			*) die "unexpected answer reading whether cluster '${AKS_CLUSTER}' has KMS on: '${on}'; KMS was left as it is" ;;
		esac
	fi
	if kv_exists "${kv}"; then
		echo "    vault exists; reusing"
	else
		# A delete-aks within the retention period leaves the vault soft-deleted, with
		# the name taken; recovering it brings back the same vault and key. Only a vault
		# deleted from THIS resource group is recovered (into it): a vault name is global,
		# and a deleted vault of the same name from elsewhere is someone else's.
		local deleted="" d_id="" d_loc=""
		dry || deleted="$(az keyvault list-deleted --subscription "${SUB}" --resource-type vault \
			--query "[?name=='${kv}'].[properties.vaultId, properties.location]" -o tsv)" \
			|| die "could not list the subscription's deleted Key Vaults (to find a recoverable '${kv}'); KMS was left as it is"
		if [ -n "${deleted}" ]; then
			d_id="$(printf '%s\n' "${deleted}" | sed -n 1p | cut -f1)"
			d_loc="$(printf '%s\n' "${deleted}" | sed -n 1p | cut -f2)"
			[ "$(lower "${d_id}")" = "$(lower "/subscriptions/${SUB}/resourceGroups/${AKS_RESOURCE_GROUP}/providers/Microsoft.KeyVault/vaults/${kv}")" ] \
				|| die "the Key Vault name '${kv}' is held by a deleted vault from elsewhere (${d_id}), which create-aks does not recover. KMS was left as it is. Choose another name (AKS_KMS_KEY_VAULT=<name>), or purge that vault if it is yours and no longer needed."
			echo "    a vault of this name deleted from this resource group is still recoverable; recovering it"
			run az keyvault recover --subscription "${SUB}" --name "${kv}" --resource-group "${AKS_RESOURCE_GROUP}" \
				--location "${d_loc}" --output none
		else
			run az keyvault create --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" --name "${kv}" \
				--location "${AKS_LOCATION}" --enable-rbac-authorization true --retention-days "${AKS_KMS_RETENTION_DAYS}" \
				--tags "${OWNER_TAG}" "${KV_USERS_TAG}=$(kv_user_entry)" --output none
		fi
	fi
	local kv_id="<key vault id>" kid="<key id>" principal
	dry || kv_id="$(az keyvault show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${kv}" --query id -o tsv)"
	kms_record_user "${kv}" "${kv_id}"
	principal="$(cluster_principal)" || die "could not read the identity of cluster '${AKS_CLUSTER}'; KMS was left as it is"
	creator_identity
	# Creating a key in an RBAC vault needs a data-plane role, which an owner of the
	# subscription does not have by default.
	ensure_role "${CREATOR_OID}" "${CREATOR_TYPE}" "Key Vault Crypto Officer" "${kv_id}" "your az account"
	ensure_role "${principal}" ServicePrincipal "Key Vault Crypto User" "${kv_id}" "the cluster identity"
	if dry; then
		run az keyvault key create --subscription "${SUB}" --vault-name "${kv}" --name "${key}" --kty RSA --size 2048 --output none
	else
		# The key is created only when Key Vault says it is not there (KeyNotFound):
		# creating a key that exists adds a version. Until the new role assignment
		# reaches the vault's data plane (a few minutes), both calls are Forbidden.
		# az's diagnostics go to a file of their own: only stdout is the key id.
		local i out rc err msg
		err="$(mktemp "${TMPDIR:-/tmp}/aei-kms.XXXXXX")"
		for i in $(seq 1 20); do
			rc=0
			out="$(az keyvault key show --subscription "${SUB}" --vault-name "${kv}" --name "${key}" --query key.kid -o tsv 2>"${err}")" || rc=$?
			msg="$(cat "${err}")"
			if [ "${rc}" = 0 ]; then kid="${out}"; break; fi
			case "${rc} ${msg}" in
				"3 "*|*KeyNotFound*)
					printf '+ az keyvault key create --subscription %s --vault-name %s --name %s --kty RSA --size 2048\n' "${SUB}" "${kv}" "${key}"
					rc=0
					out="$(az keyvault key create --subscription "${SUB}" --vault-name "${kv}" --name "${key}" --kty RSA --size 2048 \
						--query key.kid -o tsv 2>"${err}")" || rc=$?
					msg="$(cat "${err}")"
					if [ "${rc}" = 0 ]; then kid="${out}"; break; fi ;;
			esac
			[ "${i}" != 20 ] || { rm -f "${err}"; printf '%s\n' "${msg}" >&2; die "could not read or create key '${key}' in vault '${kv}'; re-run in a few minutes (a new role can take that long to reach the vault)"; }
			case "${msg}" in
				*Forbidden*) echo "    waiting for the role to reach the vault; retrying in 30s" ;;
				*) echo "    Key Vault did not answer as expected; retrying in 30s:"; printf '%s\n' "${msg}" | grep -m1 -E "ERROR|Code:|Message:" | cut -c1-200 | sed 's/^/      /' || true ;;
			esac
			sleep 30
		done
		rm -f "${err}"
		case "$(lower "${kid}")" in
			"https://$(lower "${kv}").vault."*"/keys/${key}/"?*) ;;
			*) die "Key Vault answered with '${kid}', not a key id for '${key}' in vault '${kv}'; KMS was left as it is" ;;
		esac
	fi
	# Recorded before KMS goes on, so a run that stops after this is known, by the next
	# run, to owe the Secrets their rewrite (kms_migrate).
	kms_mark pending "${kid}"
	run_when_idle az aks update --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" --name "${AKS_CLUSTER}" \
		--enable-azure-keyvault-kms --azure-keyvault-kms-key-id "${kid}" \
		--azure-keyvault-kms-key-vault-network-access Public --output none
}

# KMS encrypts a Secret when it is written, so Secrets written before KMS was turned
# on stay as they were until rewritten, which turning it on does not do
# (https://learn.microsoft.com/azure/aks/use-kms-etcd-encryption). create-aks owes
# that rewrite only for KMS it turned on itself: kms records "pending" in the
# ConfigMap kube-system/aei-kms-secrets-migrated before it turns KMS on, and
# kms_migrate rewrites the Secrets and records "done". A run that stopped in between
# leaves "pending", and the next run finishes the rewrite. A cluster whose KMS was
# turned on some other way is left alone unless AKS_KMS_REWRITE_SECRETS=true.
KMS_MARKER=aei-kms-secrets-migrated
kms_mark() {
	if dry; then
		echo "+ kubectl apply: ConfigMap kube-system/${KMS_MARKER} state=$1 keyId=$2"
		return 0
	fi
	kc create configmap -n kube-system "${KMS_MARKER}" --from-literal=state="$1" --from-literal=keyId="$2" \
		--dry-run=client -o yaml | kc apply -f - >/dev/null \
		|| die "could not record state '$1' in ConfigMap kube-system/${KMS_MARKER}"
}

# kms_migrate rewrites each Secret exactly as the API server holds it: a raw GET and a
# raw PUT of that same object. kubectl replace would not do: it regenerates a Secret's
# last-applied-configuration annotation from the live object, so a later
# `kubectl apply` of the original manifest could delete data it never managed. The
# object carries its resourceVersion, so a Secret changed in between is refused
# (Conflict) and read again, never overwritten with old data.
kms_migrate() {
	if dry; then
		[ "${AKS_KMS}" = true ] || [ "${AKS_KMS_REWRITE_SECRETS}" = true ] || return 0
		say "rewriting every Secret, so each is encrypted with the KMS key"
		echo "+ kubectl get --raw /api/v1/namespaces/<namespace>/secrets/<name> | kubectl replace --raw <same> -f -   (each Secret)"
		kms_mark done "<key id>"
		return 0
	fi
	local kid state="" marked="" out rc=0 err requested=""
	# Asked for KMS work explicitly: failing to check is then an error, not a note.
	[ "${AKS_KMS}" != true ] && [ "${AKS_KMS_REWRITE_SECRETS}" != true ] || requested=1
	kid="$(az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" \
		--query "securityProfile.azureKeyVaultKms.enabled == \`true\` && securityProfile.azureKeyVaultKms.keyId || ''" -o tsv)" \
		|| die "could not read the KMS key of cluster '${AKS_CLUSTER}', to tell whether its Secrets need rewriting; re-run create-aks"
	[ -n "${kid}" ] || return 0
	# The marker is read from stdout alone (kubectl's warnings go elsewhere), and
	# --ignore-not-found makes an absent marker an empty answer, not an error to parse.
	err="$(mktemp "${TMPDIR:-/tmp}/aei-kms.XXXXXX")"
	out="$(kc get configmap -n kube-system "${KMS_MARKER}" --ignore-not-found -o jsonpath='{.data.state} {.data.keyId}' 2>"${err}")" || rc=$?
	if [ "${rc}" != 0 ]; then
		sed 's/^/    /' "${err}" >&2
		rm -f "${err}"
		[ -z "${requested}" ] || die "could not read ConfigMap kube-system/${KMS_MARKER}, so cannot tell whether a rewrite of the Secrets is pending (reading it needs access to kube-system)"
		say "Secrets: could not read ConfigMap kube-system/${KMS_MARKER} (above), so whether create-aks owes them a rewrite was not checked; nothing was rewritten"
		return 0
	fi
	rm -f "${err}"
	case "${out}" in
		""|" ") state="" ;;
		"pending https://"*|"done https://"*) state="${out%% *}"; marked="${out#* }" ;;
		*)
			[ -z "${requested}" ] || die "ConfigMap kube-system/${KMS_MARKER} holds '${out}', which create-aks did not write; nothing was rewritten"
			say "Secrets: ConfigMap kube-system/${KMS_MARKER} holds '${out}', which create-aks did not write; nothing was rewritten"
			return 0 ;;
	esac
	if [ "${AKS_KMS_REWRITE_SECRETS}" != true ]; then
		case "${state}" in
			pending)
				# Resumed only for the key create-aks was turning on: another key was
				# turned on some other way, and the rewrite is then the operator's call.
				if [ "${marked}" != "${kid}" ]; then
					say "Secrets: a rewrite was pending for another KMS key than the cluster now uses, so it is not resumed on its own (AKS_KMS_REWRITE_SECRETS=true rewrites them for the current key)"
					return 0
				fi ;;
			done)
				if [ "${marked}" = "${kid}" ]; then
					say "Secrets: already rewritten for the current KMS key (ConfigMap kube-system/${KMS_MARKER})"
				else
					say "Secrets: the KMS key changed after create-aks last rewrote them; they are not rewritten again on their own (AKS_KMS_REWRITE_SECRETS=true does it)"
				fi
				return 0 ;;
			*)
				say "Secrets: KMS is on, but create-aks did not turn it on, so it does not rewrite them on its own (AKS_KMS_REWRITE_SECRETS=true does it)"
				return 0 ;;
		esac
	fi
	say "rewriting every Secret, so each is encrypted with the KMS key (it encrypts only what is written)"
	kms_mark pending "${kid}"
	local list ns name path obj try err n=0 failed=0
	list="$(kc get secrets --all-namespaces -o jsonpath='{range .items[*]}{.metadata.namespace}{" "}{.metadata.name}{"\n"}{end}')" \
		|| die "could not list the cluster's Secrets; re-run create-aks to rewrite them"
	err="$(mktemp "${TMPDIR:-/tmp}/aei-kms.XXXXXX")"
	while read -r ns name; do
		[ -n "${name}" ] || continue
		path="/api/v1/namespaces/${ns}/secrets/${name}"
		for try in 1 2 3 4 5; do
			if obj="$(kc get --raw "${path}" 2>"${err}")" \
				&& printf '%s\n' "${obj}" | kc replace --raw "${path}" -f - >/dev/null 2>"${err}"; then
				n=$((n + 1))
				break
			fi
			# Skipped only when a read of its own says this Secret is gone (deleted
			# meanwhile): an error that merely mentions "NotFound" (an admission
			# webhook's, say) is a failed write, and the rewrite stays pending.
			if out="$(kc get secret -n "${ns}" "${name}" --ignore-not-found -o name 2>/dev/null)" && [ -z "${out}" ]; then
				break
			fi
			if [ "${try}" = 5 ]; then
				echo "    could not rewrite Secret ${ns}/${name}: $(head -1 "${err}" | cut -c1-200)"
				failed=$((failed + 1))
			else
				sleep 2
			fi
		done
	done <<< "${list}"
	rm -f "${err}"
	[ "${failed}" = 0 ] || die "${failed} Secret(s) could not be rewritten (${n} were). Re-run create-aks: the rewrite stays pending until a run finishes it."
	kms_mark done "${kid}"
	echo "    rewrote ${n} Secrets; recorded in ConfigMap kube-system/${KMS_MARKER}"
}

# public_ip_field prints one field of AKS_PUBLIC_IP: ipAddress or dnsSettings.fqdn.
public_ip_field() {
	if dry; then
		case "$1" in
			ipAddress) echo "<address>" ;;
			*) [ -z "${AKS_PUBLIC_IP_DNS_LABEL}" ] || echo "${AKS_PUBLIC_IP_DNS_LABEL}.${AKS_LOCATION}.cloudapp.azure.com" ;;
		esac
		return 0
	fi
	az network public-ip show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_PUBLIC_IP}" \
		--query "$1" -o tsv 2>/dev/null || true
}

kc() { kubectl --kubeconfig "${AKS_KUBECONFIG}" "$@"; }

# The taints on the Kata pool as it really is: AKS_KATA_TAINT for a pool this run
# creates, the pool's own for one it reuses. Comma-separated key=value:Effect.
POOL_TAINTS=""

# tolerations_yaml prints pod-spec tolerations matching POOL_TAINTS, indented for
# the smoke pod, or nothing when the pool has no taints.
tolerations_yaml() {
	[ -n "${POOL_TAINTS}" ] || return 0
	echo "  tolerations:"
	local t kv effect
	local IFS=,
	for t in ${POOL_TAINTS}; do
		kv="${t%%:*}"
		effect=""
		case "${t}" in *:*) effect="${t##*:}" ;; esac
		case "${kv}" in
			*=*) printf '    - {key: "%s", operator: Equal, value: "%s"' "${kv%%=*}" "${kv#*=}" ;;
			*)   printf '    - {key: "%s", operator: Exists' "${kv}" ;;
		esac
		if [ -n "${effect}" ]; then printf ', effect: %s' "${effect}"; fi
		printf '}\n'
	done
}

create() {
	preflight
	require_kata_flag
	case "${AKS_KUBECONFIG}" in
		"${HOME}/.kube/config") die "AKS_KUBECONFIG is your default kubeconfig; this file is replaced whole, so choose another path" ;;
	esac
	local flag
	for flag in AKS_ENTRA_ID AKS_DISABLE_LOCAL_ACCOUNTS AKS_GRANT_CREATOR_ADMIN AKS_CILIUM AKS_ENCRYPTION_AT_HOST \
		AKS_SYSTEM_TRUSTED_LAUNCH AKS_KMS AKS_KMS_REWRITE_SECRETS; do
		case "$(eval echo "\${${flag}}")" in true|false) ;; *) die "${flag} must be true or false (got '$(eval echo "\${${flag}}")')" ;; esac
	done
	case "${AKS_TIER}" in
		""|free|standard) ;;
		*) die "AKS_TIER must be standard, free, or empty to leave the tier as it is (got '${AKS_TIER}'). Premium is not offered: it also needs a support plan change that create-aks does not make." ;;
	esac
	# For an existing cluster, read up front, before anything changes: whether it has
	# Entra ID (aadProfile is present for either integration, AKS-managed or the
	# retired legacy one), whether that is AKS-managed and authorizes with Azure RBAC,
	# whether its local accounts are disabled (which decides the kind of kubeconfig
	# this writes), its tier, and its identity type (KMS needs UserAssigned).
	local exists="" cluster_entra="${AKS_ENTRA_ID}" cluster_local_disabled="${AKS_DISABLE_LOCAL_ACCOUNTS}"
	local cluster_managed=true cluster_azure_rbac="${AKS_ENTRA_ID}" cluster_tier="" cluster_identity=UserAssigned
	local state="" admin_groups="${AKS_ENTRA_ADMIN_GROUPS}"
	if cluster_exists; then
		exists=1
		state="$(az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" \
			--query "join(' ', [to_string(aadProfile != null), to_string(disableLocalAccounts == \`true\`),
				to_string(aadProfile.managed == \`true\`), to_string(aadProfile.enableAzureRbac == \`true\`),
				sku.tier || 'None', identity.type || 'None'])" -o tsv)" \
			|| die "could not read the settings of cluster '${AKS_CLUSTER}' (az aks show failed above); nothing was changed"
		read -r cluster_entra cluster_local_disabled cluster_managed cluster_azure_rbac cluster_tier cluster_identity <<< "${state}"
		for flag in "${cluster_entra}" "${cluster_local_disabled}" "${cluster_managed}" "${cluster_azure_rbac}"; do
			case "${flag}" in true|false) ;; *) die "unexpected answer reading the settings of cluster '${AKS_CLUSTER}': '${state}'; nothing was changed" ;; esac
		done
		[ -n "${cluster_identity}" ] || die "unexpected answer reading the settings of cluster '${AKS_CLUSTER}': '${state}'; nothing was changed"
		admin_groups="$(az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" \
			--query "join(',', aadProfile.adminGroupObjectIDs || \`[]\`)" -o tsv)" \
			|| die "could not read the admin groups of cluster '${AKS_CLUSTER}'; nothing was changed"
		if [ "$(lower "${cluster_tier}")" = premium ] && [ -n "${AKS_TIER}" ]; then
			die "cluster '${AKS_CLUSTER}' is on the Premium tier. Leaving it also needs its support plan changed, which create-aks does not do, so it does not set the tier on it. Nothing was changed. Re-run with AKS_TIER= (empty) to leave the tier as it is."
		fi
	elif [ "${AKS_DISABLE_LOCAL_ACCOUNTS}" = true ] && [ "${AKS_ENTRA_ID}" != true ]; then
		die "AKS_DISABLE_LOCAL_ACCOUNTS=true needs AKS_ENTRA_ID=true: without local accounts, Entra ID is the only way in. Nothing was changed."
	fi
	# Without local accounts, the kubeconfig signs in as your az account through
	# AKS-managed Entra ID, and the role create-aks gives that account is an Azure RBAC
	# role, which counts only on a cluster that authorizes with Azure RBAC.
	local grant_admin="${AKS_GRANT_CREATOR_ADMIN}"
	if [ "${cluster_local_disabled}" = true ]; then
		if [ "${cluster_entra}" != true ] || [ "${cluster_managed}" != true ]; then
			die "cluster '${AKS_CLUSTER}' has local accounts disabled and no AKS-managed Entra ID ($( [ "${cluster_entra}" = true ] && echo "the retired legacy integration" || echo "no Entra ID" )), so neither kind of kubeconfig create-aks writes could sign in. Nothing was changed."
		fi
		if [ "${cluster_azure_rbac}" != true ]; then
			grant_admin=false
			echo "NOTE: cluster '${AKS_CLUSTER}' authorizes with Kubernetes RBAC, not Azure RBAC, so an Azure role would give"
			echo "      your az account nothing there, and none is assigned (AKS_GRANT_CREATOR_ADMIN is ignored). The kubeconfig"
			echo "      works only if your account is in an admin group (${admin_groups:-none set}) or has a Kubernetes binding."
		fi
	fi
	# A kubeconfig for a cluster without local accounts signs in through kubelogin.
	if [ "${cluster_local_disabled}" = true ] && ! command -v kubelogin >/dev/null 2>&1; then
		local msg="kubelogin is not on your PATH, and the kubeconfig for a cluster with local accounts disabled needs it (az aks install-cli, or your package manager: https://azure.github.io/kubelogin/install.html). Or AKS_DISABLE_LOCAL_ACCOUNTS=false for a new cluster."
		if dry; then echo "WARNING: ${msg}"; else die "${msg} Nothing was changed."; fi
	fi
	if [ "${AKS_KMS}" = true ] && [ "${cluster_identity}" != UserAssigned ]; then
		die "AKS_KMS=true needs a user-assigned cluster identity, and cluster '${AKS_CLUSTER}' has '${cluster_identity}'. Nothing was changed. To switch it (no node is replaced; it took about six minutes in a test):
  az identity create --subscription ${SUB} -g ${AKS_RESOURCE_GROUP} -n ${AKS_IDENTITY_NAME} --tags ${OWNER_TAG}
  az aks update --subscription ${SUB} -g ${AKS_RESOURCE_GROUP} -n ${AKS_CLUSTER} --enable-managed-identity --assign-identity <that identity's id>"
	fi

	local acr="" acr_create=""
	if [ -n "${AKS_ATTACH_ACR}" ]; then
		acr="${AKS_ATTACH_ACR}"
	elif [ "${AKS_CREATE_ACR}" = true ]; then
		acr="${AKS_ACR_NAME:-$(default_acr_name)}"
		acr_create=1
	fi

	if [ "${AKS_KATA_AUTOSCALE}" = true ]; then
		[ "${AKS_KATA_MIN_COUNT}" -ge 0 ] 2>/dev/null || die "AKS_KATA_MIN_COUNT must be a number, 0 or more (got '${AKS_KATA_MIN_COUNT}')"
		[ "${AKS_KATA_MAX_COUNT}" -ge "${AKS_KATA_MIN_COUNT}" ] 2>/dev/null || die "AKS_KATA_MAX_COUNT (${AKS_KATA_MAX_COUNT}) must be at least AKS_KATA_MIN_COUNT (${AKS_KATA_MIN_COUNT})"
		{ [ "${AKS_KATA_NODE_COUNT}" -ge "${AKS_KATA_MIN_COUNT}" ] && [ "${AKS_KATA_NODE_COUNT}" -le "${AKS_KATA_MAX_COUNT}" ]; } 2>/dev/null \
			|| die "AKS_KATA_NODE_COUNT (${AKS_KATA_NODE_COUNT}) must be between AKS_KATA_MIN_COUNT (${AKS_KATA_MIN_COUNT}) and AKS_KATA_MAX_COUNT (${AKS_KATA_MAX_COUNT})"
	fi

	require_provider Microsoft.ContainerService "an AKS cluster"
	[ -z "${acr_create}" ] || require_provider Microsoft.ContainerRegistry "the container registry" \
		"Or skip the registry (AKS_CREATE_ACR=false), or attach one you already have (AKS_ATTACH_ACR=<registry>)."
	[ "${AKS_KMS}" != true ] || require_provider Microsoft.KeyVault "the Key Vault for KMS (AKS_KMS=true)"
	# Needed only when a pool will be created: a reused cluster has its system pool, and
	# a reused Kata pool keeps what it has.
	local pool_to_create=1
	if [ -n "${exists}" ] && azure_has az aks nodepool show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" \
		--cluster-name "${AKS_CLUSTER}" -n "${AKS_KATA_POOL}"; then
		pool_to_create=""
	fi
	[ "${AKS_ENCRYPTION_AT_HOST}" != true ] || [ -z "${pool_to_create}" ] || require_feature Microsoft.Compute EncryptionAtHost \
		"encryption at host (AKS_ENCRYPTION_AT_HOST=true)" "Or AKS_ENCRYPTION_AT_HOST=false."

	say "resource group '${AKS_RESOURCE_GROUP}' (${AKS_LOCATION})"
	if group_exists; then
		if [ "$(group_tag)" = "${OWNER_TAG_VALUE}" ]; then
			echo "    exists (created by create-aks); reusing"
		else
			echo "    exists; reusing. create-aks did not create it, so delete-aks will keep it."
		fi
	else
		run az group create --subscription "${SUB}" --name "${AKS_RESOURCE_GROUP}" --location "${AKS_LOCATION}" \
			--tags "${OWNER_TAG}" --output none
	fi

	if [ -n "${acr_create}" ]; then
		say "container registry '${acr}' (${AKS_ACR_SKU})"
		if acr_exists "${acr}"; then
			echo "    exists; reusing"
		else
			run az acr create --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" --name "${acr}" \
				--location "${AKS_LOCATION}" --sku "${AKS_ACR_SKU}" --tags "${OWNER_TAG}" --output none
		fi
	fi

	local entra=() entra_desc=", Entra ID off"
	if [ "${AKS_ENTRA_ID}" = true ]; then
		entra=(--enable-aad --enable-azure-rbac)
		entra_desc=", Entra ID with Azure RBAC"
		if [ -n "${AKS_ENTRA_ADMIN_GROUPS}" ]; then
			entra=(--enable-aad --enable-azure-rbac --aad-admin-group-object-ids "${AKS_ENTRA_ADMIN_GROUPS}")
			entra_desc="${entra_desc} (admin groups ${AKS_ENTRA_ADMIN_GROUPS})"
		fi
	fi
	# Creation-only settings, shown only for a cluster this run creates.
	local hardening=() hardening_desc=""
	if [ "${AKS_DISABLE_LOCAL_ACCOUNTS}" = true ]; then hardening+=(--disable-local-accounts); hardening_desc="${hardening_desc}, local accounts off"; fi
	if [ "${AKS_CILIUM}" = true ]; then
		hardening+=(--network-plugin azure --network-plugin-mode overlay --network-dataplane cilium)
		hardening_desc="${hardening_desc}, Azure CNI overlay + Cilium"
	fi
	local system_pool=() system_desc=""
	if [ "${AKS_ENCRYPTION_AT_HOST}" = true ]; then system_pool+=(--enable-encryption-at-host); system_desc=", encryption at host"; fi
	if [ "${AKS_SYSTEM_TRUSTED_LAUNCH}" = true ]; then system_pool+=(--enable-secure-boot --enable-vtpm); system_desc="${system_desc}, Trusted Launch"; fi
	say "AKS cluster '${AKS_CLUSTER}': system pool '${AKS_SYSTEM_POOL}' = ${AKS_SYSTEM_NODE_COUNT} x ${AKS_SYSTEM_VM_SIZE}${system_desc}${entra_desc}${hardening_desc}"
	if [ -n "${exists}" ]; then
		if [ "${cluster_entra}" = true ]; then
			echo "    exists (Entra ID on, local accounts $( [ "${cluster_local_disabled}" = true ] && echo off || echo on ), ${cluster_identity} identity); reusing"
		else
			echo "    exists (Entra ID off); reusing as it is"
			if [ "${AKS_ENTRA_ID}" = true ]; then
				echo "    NOTE: create-aks does not turn Entra ID on for an existing cluster: it cannot be undone. To do it"
				echo "    yourself: az aks update --subscription ${SUB} -g ${AKS_RESOURCE_GROUP} -n ${AKS_CLUSTER} --enable-aad --enable-azure-rbac"
				echo "    If an Azure Policy here requires Entra ID, the 'az aks update' below may be refused until you do."
			fi
		fi
		if [ "${AKS_DISABLE_LOCAL_ACCOUNTS}" = true ] && [ "${cluster_local_disabled}" != true ]; then
			echo "    NOTE: its local accounts stay on: create-aks applies AKS_DISABLE_LOCAL_ACCOUNTS only to a new cluster."
			echo "    Admin certificates already issued stay valid after disabling them, until the cluster's certificates"
			echo "    are rotated (that replaces the cluster CA, so every kubeconfig must be fetched again, and restarts"
			echo "    the nodes). To do both yourself, once you have an Entra identity with a role on the cluster:"
			echo "      az aks update --subscription ${SUB} -g ${AKS_RESOURCE_GROUP} -n ${AKS_CLUSTER} --disable-local-accounts"
			echo "      az aks rotate-certs --subscription ${SUB} -g ${AKS_RESOURCE_GROUP} -n ${AKS_CLUSTER}"
		fi
	else
		# The control-plane identity, user-assigned so that KMS can use it.
		say "control-plane identity '${AKS_IDENTITY_NAME}'"
		local identity_id="<identity id>"
		if identity_exists "${AKS_IDENTITY_NAME}"; then
			echo "    exists; reusing"
		else
			run az identity create --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" --name "${AKS_IDENTITY_NAME}" \
				--location "${AKS_LOCATION}" --tags "${OWNER_TAG}" --output none
		fi
		dry || identity_id="$(az identity show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_IDENTITY_NAME}" --query id -o tsv)"
		local version=()
		[ -z "${AKS_KUBERNETES_VERSION}" ] || version=(--kubernetes-version "${AKS_KUBERNETES_VERSION}")
		local tier=()
		[ -z "${AKS_TIER}" ] || tier=(--tier "${AKS_TIER}")
		local cleaner=()
		[ -z "${AKS_IMAGE_CLEANER_HOURS}" ] || cleaner=(--enable-image-cleaner --image-cleaner-interval-hours "${AKS_IMAGE_CLEANER_HOURS}")
		local ranges=()
		[ -z "${AKS_API_AUTHORIZED_IP_RANGES}" ] || ranges=(--api-server-authorized-ip-ranges "${AKS_API_AUTHORIZED_IP_RANGES}")
		# --no-ssh-key: nothing here needs node SSH, and it keeps az from writing a
		# key pair into ~/.ssh.
		run az aks create --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" --name "${AKS_CLUSTER}" \
			--location "${AKS_LOCATION}" ${version[@]+"${version[@]}"} ${tier[@]+"${tier[@]}"} \
			--nodepool-name "${AKS_SYSTEM_POOL}" --node-count "${AKS_SYSTEM_NODE_COUNT}" \
			--node-vm-size "${AKS_SYSTEM_VM_SIZE}" --os-sku AzureLinux ${system_pool[@]+"${system_pool[@]}"} \
			--auto-upgrade-channel "${AKS_AUTO_UPGRADE_CHANNEL}" \
			--node-os-upgrade-channel "${AKS_NODE_OS_UPGRADE_CHANNEL}" \
			--enable-managed-identity --assign-identity "${identity_id}" --no-ssh-key \
			${entra[@]+"${entra[@]}"} ${hardening[@]+"${hardening[@]}"} ${cleaner[@]+"${cleaner[@]}"} \
			${ranges[@]+"${ranges[@]}"} --tags "${OWNER_TAG}" --output none
	fi

	local scaling=() sizing="${AKS_KATA_NODE_COUNT} x ${AKS_KATA_VM_SIZE}, fixed size"
	if [ "${AKS_KATA_AUTOSCALE}" = true ]; then
		scaling=(--enable-cluster-autoscaler --min-count "${AKS_KATA_MIN_COUNT}" --max-count "${AKS_KATA_MAX_COUNT}")
		sizing="${AKS_KATA_NODE_COUNT} x ${AKS_KATA_VM_SIZE}, autoscaling ${AKS_KATA_MIN_COUNT}-${AKS_KATA_MAX_COUNT}"
	fi
	local taint=()
	[ -z "${AKS_KATA_TAINT}" ] || taint=(--node-taints "${AKS_KATA_TAINT}")
	# Encryption at host, as on the system pool. Never Trusted Launch: AKS refuses it
	# on a Pod Sandboxing pool.
	local kata_pool=() kata_desc=""
	if [ "${AKS_ENCRYPTION_AT_HOST}" = true ]; then kata_pool=(--enable-encryption-at-host); kata_desc=", encryption at host"; fi
	say "Kata pool '${AKS_KATA_POOL}'"
	local pool_runtime=""
	dry || pool_runtime="$(az aks nodepool show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" --cluster-name "${AKS_CLUSTER}" \
		-n "${AKS_KATA_POOL}" --query workloadRuntime -o tsv 2>/dev/null || true)"
	case "${pool_runtime}" in
		KataVmIsolation|KataMshvVmIsolation)
			# Reused as it is: resizing, re-scaling or re-tainting a pool that may be
			# running agents is not something a re-run should do on its own. The pool
			# keeps its own taints, and everything after this point (the smoke pod,
			# the printed deploy command) follows what the pool actually has.
			POOL_TAINTS="$(az aks nodepool show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" --cluster-name "${AKS_CLUSTER}" \
				-n "${AKS_KATA_POOL}" --query "join(',', nodeTaints || \`[]\`)" -o tsv 2>/dev/null || true)"
			echo "    exists; reusing as it is: $(az aks nodepool show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" \
				--cluster-name "${AKS_CLUSTER}" -n "${AKS_KATA_POOL}" -o tsv \
				--query "join('', ['count=', to_string(count), ', autoscaling=', to_string(enableAutoScaling), ', min=', to_string(minCount), ', max=', to_string(maxCount)])" 2>/dev/null || true), taints=${POOL_TAINTS:-none}" ;;
		"")
			# The requested settings are shown only here: a reused pool keeps its own.
			echo "    creating: ${sizing} (KataVmIsolation, AzureLinux${kata_desc}), taint '${AKS_KATA_TAINT:-none}'"
			run_when_idle az aks nodepool add --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" \
				--cluster-name "${AKS_CLUSTER}" --name "${AKS_KATA_POOL}" --mode User \
				--node-count "${AKS_KATA_NODE_COUNT}" ${scaling[@]+"${scaling[@]}"} \
				--node-vm-size "${AKS_KATA_VM_SIZE}" \
				--os-sku AzureLinux --workload-runtime KataVmIsolation ${kata_pool[@]+"${kata_pool[@]}"} \
				${taint[@]+"${taint[@]}"} --output none
			POOL_TAINTS="${AKS_KATA_TAINT}" ;;
		*)
			die "node pool '${AKS_KATA_POOL}' exists with workload runtime '${pool_runtime}', not KataVmIsolation. Pick another AKS_KATA_POOL." ;;
	esac

	# The AKS docs call for an `az aks update` after adding a Kata pool, so the
	# cluster reconciles and installs the RuntimeClass. Setting the upgrade channels,
	# the tier, the image cleaner and any authorized IP ranges (so a reused cluster
	# gets them too) and attaching the registry are `az aks update` as well, so one
	# call does them all; none of them restarts a node. --attach-acr creates a role
	# assignment, which needs Owner (or User Access Administrator) on the registry.
	local attach=() reconcile=()
	[ -z "${AKS_TIER}" ] || reconcile+=(--tier "${AKS_TIER}")
	[ -z "${AKS_IMAGE_CLEANER_HOURS}" ] || reconcile+=(--enable-image-cleaner --image-cleaner-interval-hours "${AKS_IMAGE_CLEANER_HOURS}")
	[ -z "${AKS_API_AUTHORIZED_IP_RANGES}" ] || reconcile+=(--api-server-authorized-ip-ranges "${AKS_API_AUTHORIZED_IP_RANGES}")
	local reconcile_desc="upgrade channels ${AKS_AUTO_UPGRADE_CHANNEL}/${AKS_NODE_OS_UPGRADE_CHANNEL}, tier ${AKS_TIER:-left as it is}${AKS_IMAGE_CLEANER_HOURS:+, image cleaner every ${AKS_IMAGE_CLEANER_HOURS}h}${AKS_API_AUTHORIZED_IP_RANGES:+, API server reachable only from ${AKS_API_AUTHORIZED_IP_RANGES}}"
	if [ -n "${acr}" ]; then
		attach=(--attach-acr "${acr}")
		say "reconciling the cluster: ${reconcile_desc}, registry '${acr}'"
	else
		say "reconciling the cluster: ${reconcile_desc} (no registry: AKS_CREATE_ACR=${AKS_CREATE_ACR})"
	fi
	run_when_idle az aks update --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" --name "${AKS_CLUSTER}" \
		--auto-upgrade-channel "${AKS_AUTO_UPGRADE_CHANNEL}" \
		--node-os-upgrade-channel "${AKS_NODE_OS_UPGRADE_CHANNEL}" \
		${reconcile[@]+"${reconcile[@]}"} ${attach[@]+"${attach[@]}"} --output none

	maintenance
	public_ip

	# Without local accounts the kubeconfig signs in as your az account, which then
	# needs a role on the cluster: give it the cluster-admin one (by object id).
	local entra_kubeconfig=""
	[ "${cluster_local_disabled}" != true ] || entra_kubeconfig=1
	if [ -n "${entra_kubeconfig}" ] && [ "${grant_admin}" = true ]; then
		say "giving your az account 'Azure Kubernetes Service RBAC Cluster Admin' on the cluster (AKS_GRANT_CREATOR_ADMIN)"
		creator_identity
		local cid
		cid="$(cluster_id)" || die "could not read the id of cluster '${AKS_CLUSTER}'; no role was assigned"
		ensure_role "${CREATOR_OID}" "${CREATOR_TYPE}" "Azure Kubernetes Service RBAC Cluster Admin" "${cid}" "your az account"
	fi

	# Credentials go to a fresh temporary file that then replaces the target, so a
	# stale or unrelated file at that path is never merged into.
	if [ -n "${entra_kubeconfig}" ]; then
		say "writing kubeconfig to ${AKS_KUBECONFIG} (signs in as your az account through kubelogin)"
	else
		say "writing kubeconfig to ${AKS_KUBECONFIG} (the cluster's local admin certificate)"
	fi
	local tmp="${AKS_KUBECONFIG}.tmp.$$"
	case "${tmp}" in /*) ;; *) tmp="${PWD}/${tmp}" ;; esac
	run mkdir -p "$(dirname "${tmp}")"
	run rm -f "${tmp}"
	# KUBECONFIG names the temporary file too, not only --file: Azure CLI (2.93) runs
	# `kubelogin convert-kubeconfig` on its own, with no --kubeconfig, when what it
	# fetched signs in through kubelogin, and kubelogin then converts whatever KUBECONFIG
	# names. Nothing here should reach the caller's own kubeconfig.
	if [ -n "${entra_kubeconfig}" ]; then
		run env KUBECONFIG="${tmp}" az aks get-credentials --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" \
			--name "${AKS_CLUSTER}" --file "${tmp}" --only-show-errors --output none
		# --login azurecli: kubectl gets its token from az's signed-in account (works
		# with AKS-managed Entra ID, and where conditional access blocks other flows).
		# --subscription: the token comes from the account az uses for THIS subscription
		# (the one granted the role above), not whichever account az defaults to.
		run env KUBECONFIG="${tmp}" kubelogin convert-kubeconfig --login azurecli --subscription "${SUB}" --kubeconfig "${tmp}"
	else
		run env KUBECONFIG="${tmp}" az aks get-credentials --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" \
			--name "${AKS_CLUSTER}" --admin --file "${tmp}" --only-show-errors --output none
	fi
	run chmod 600 "${tmp}"
	run mv -f "${tmp}" "${AKS_KUBECONFIG}"

	local login_server="<registry>"
	if [ -n "${acr}" ]; then
		if dry; then
			login_server="${acr##*/}.azurecr.io"
		else
			login_server="$(az acr show --subscription "${SUB}" --name "${acr}" --query loginServer -o tsv 2>/dev/null || true)"
			[ -n "${login_server}" ] || login_server="${acr##*/}.azurecr.io"
		fi
	fi

	dry || verify
	kms
	kms_migrate
	dry || security_summary
	next_steps "${acr}" "${login_server}" "${entra_kubeconfig}"
}

# verify checks what AEI's isolated class depends on: the RuntimeClass exists, and
# a pod shaped like AEI's runtime pods (the RuntimeClass, the pool's tolerations,
# and nothing else) runs on a Kata node. It also reports whether the RuntimeClass
# steers pods there itself.
verify() {
	# A role assignment made moments ago (the cluster-admin one above) can take a few
	# minutes to reach the cluster's authorizer.
	local i
	for i in $(seq 1 30); do
		[ "$(kc auth can-i get nodes 2>/dev/null)" = yes ] && break
		[ "${i}" != 30 ] || die "the kubeconfig ${AKS_KUBECONFIG} still cannot read nodes after 5 minutes. If it signs in through kubelogin, your az account needs a role on the cluster (AKS_GRANT_CREATOR_ADMIN, AKS_ENTRA_ADMIN_GROUPS, or an Azure RBAC role such as 'Azure Kubernetes Service RBAC Cluster Admin')."
		[ "${i}" != 1 ] || echo "    waiting for access to the cluster (a new role assignment can take a few minutes)"
		sleep 10
	done

	say "waiting for nodes"
	kc wait --for=condition=Ready nodes --all --timeout=300s

	say "checking RuntimeClass '${AKS_RUNTIME_CLASS}'"
	local i
	for i in $(seq 1 60); do
		kc get runtimeclass "${AKS_RUNTIME_CLASS}" >/dev/null 2>&1 && break
		[ "${i}" != 60 ] || die "RuntimeClass '${AKS_RUNTIME_CLASS}' did not appear. Present: $(kc get runtimeclass -o name | tr '\n' ' ')"
		sleep 5
	done
	local selector
	selector="$(kc get runtimeclass "${AKS_RUNTIME_CLASS}" -o jsonpath='{.scheduling.nodeSelector}')"
	if [ -n "${selector}" ]; then
		echo "    scheduling.nodeSelector: ${selector}"
		echo "    The RuntimeClass places its pods on Kata nodes; AEI runs need no node selector."
	else
		echo "    WARNING: the RuntimeClass has no scheduling.nodeSelector. AEI's runtime pods carry"
		echo "    none either, so an isolated run may be scheduled onto the '${AKS_SYSTEM_POOL}' pool and fail to start."
	fi

	say "smoke: a pod with only runtimeClassName: ${AKS_RUNTIME_CLASS}${POOL_TAINTS:+ and a toleration for ${POOL_TAINTS}}"
	kc -n default delete pod aei-kata-smoke --ignore-not-found >/dev/null 2>&1 || true
	kc -n default apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: aei-kata-smoke
spec:
  runtimeClassName: ${AKS_RUNTIME_CLASS}
$(tolerations_yaml)
  restartPolicy: Never
  containers:
    - name: smoke
      image: mcr.microsoft.com/aks/fundamental/base-ubuntu:v0.0.11
      command: ["uname", "-r"]
EOF
	if kc -n default wait --for=jsonpath='{.status.phase}'=Succeeded pod/aei-kata-smoke --timeout=300s >/dev/null 2>&1; then
		local node pool
		node="$(kc -n default get pod aei-kata-smoke -o jsonpath='{.spec.nodeName}')"
		pool="$(kc get node "${node}" -o jsonpath='{.metadata.labels.kubernetes\.azure\.com/agentpool}')"
		echo "    ran on node ${node} (pool '${pool}'); guest kernel $(kc -n default logs aei-kata-smoke 2>/dev/null || true), node kernel $(kc get node "${node}" -o jsonpath='{.status.nodeInfo.kernelVersion}')"
		[ "${pool}" = "${AKS_KATA_POOL}" ] || echo "    WARNING: that is not the Kata pool '${AKS_KATA_POOL}'."
		kc -n default delete pod aei-kata-smoke --ignore-not-found >/dev/null 2>&1 || true
	else
		echo "ERROR: the smoke pod did not run under ${AKS_RUNTIME_CLASS}. Inspect, then delete it:" >&2
		echo "  kubectl --kubeconfig ${AKS_KUBECONFIG} -n default describe pod aei-kata-smoke" >&2
		exit 1
	fi

	# Not something AEI uses; reported for apps that keep data on a volume. AKS ships
	# Azure Disk StorageClasses: 'default' (the default; Standard SSD, like
	# managed-csi) and managed-csi-premium. A disk attaches to one node at a time, so
	# a claim on it is ReadWriteOnce.
	say "default StorageClass (for apps' PersistentVolumeClaims)"
	kc get storageclass -o jsonpath='{range .items[?(@.metadata.annotations.storageclass\.kubernetes\.io/is-default-class=="true")]}    {.metadata.name}: {.provisioner}, {.parameters.skuname}, reclaim {.reclaimPolicy}, binding {.volumeBindingMode}{"\n"}{end}'

	# AEI ships NetworkPolicies: one keeps runtime pods off its dispatch port
	# (controller/config/manager/networkpolicy.yaml), others guard runtime namespaces.
	# AKS enforces NetworkPolicy only when the cluster has a policy engine (Cilium with
	# AKS_CILIUM=true, the default). Report it rather than change a cluster's
	# networking: the engine is a creation-time choice.
	say "network policy engine (enforces AEI's NetworkPolicies)"
	local policy=""
	policy="$(az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" \
		--query networkProfile.networkPolicy -o tsv 2>/dev/null || true)"
	case "${policy}" in
		""|none)
			echo "    ${policy:-unknown}. AEI's NetworkPolicies are accepted but NOT enforced here: runtime pods can"
			echo "    connect to the dispatch port (8081), where only the TokenReview for the aei-dispatch"
			echo "    audience refuses them, and reach the node's instance metadata endpoint. For the"
			echo "    network-layer restriction too, create the cluster with a policy engine (AKS_CILIUM=true):"
			echo "    https://learn.microsoft.com/azure/aks/use-network-policies" ;;
		cilium)
			echo "    cilium (it enforces NetworkPolicy for Kata pods too)" ;;
		*)
			echo "    ${policy}" ;;
	esac
}

# security_summary: what the cluster actually has, whatever this run asked for (a
# reused cluster keeps its creation-time settings).
security_summary() {
	say "security settings"
	az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" -o tsv --query "join('', [
		'    tier ', sku.tier, ', Entra ID ', to_string(aadProfile != null), ', local accounts ',
		(disableLocalAccounts == \`true\` && 'off' || 'on'), ', identity ', identity.type,
		', KMS ', to_string(securityProfile.azureKeyVaultKms.enabled == \`true\`),
		', image cleaner ', to_string(securityProfile.imageCleaner.enabled == \`true\`),
		', authorized IP ranges ', to_string(length(apiServerAccessProfile.authorizedIpRanges || \`[]\`))])" 2>/dev/null || true
	az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" -o tsv --query "agentPoolProfiles[].join('', [
		'    pool ', name, ': encryption at host ', to_string(enableEncryptionAtHost == \`true\`),
		', Secure Boot ', to_string(securityProfile.enableSecureBoot == \`true\`),
		', vTPM ', to_string(securityProfile.enableVtpm == \`true\`)])" 2>/dev/null || true
}

next_steps() {
	local acr="$1" login_server="$2"
	local img="${login_server}/aei-manager:\$(git rev-parse --short HEAD)"
	echo
	say "AKS cluster '${AKS_CLUSTER}' is ready${AKS_DRY_RUN:+ (dry run: nothing was created)}. Kubeconfig: ${AKS_KUBECONFIG}"
	if [ -n "${3:-}" ]; then
		echo "    It signs in as your az account through kubelogin (kubelogin and an az login are needed to use it)."
		echo "    For someone else, see \"Entra ID user credentials\" in hack/aks/README.md."
	fi
	echo
	echo "Next, install AEI on it (the same commands as for any cluster):"
	echo
	if [ -n "${acr}" ]; then
		echo "  az acr login --name ${acr##*/}"
	else
		echo "  # no registry was attached: push to one this cluster's nodes can pull from"
	fi
	echo "  make push IMG=${img} PLATFORM=linux/amd64"
	echo "  make install-agent-sandbox KUBECONFIG=${AKS_KUBECONFIG}"
	echo "  make deploy KUBECONFIG=${AKS_KUBECONFIG} IMG=${img} PROVIDERS=agent-sandbox ISOLATION_CLASS=${AKS_RUNTIME_CLASS}${POOL_TAINTS:+ RUNTIME_TOLERATIONS=${POOL_TAINTS}}"
	echo "  make public-key KUBECONFIG=${AKS_KUBECONFIG}"
	if [ -n "${AKS_PUBLIC_IP}" ]; then
		local addr fqdn
		addr="$(public_ip_field ipAddress)"
		fqdn="$(public_ip_field dnsSettings.fqdn)"
		echo
		echo "Static public IP '${AKS_PUBLIC_IP}': ${addr}${fqdn:+ (${fqdn})}. A Service of type LoadBalancer"
		echo "gets it with these two annotations:"
		echo "  service.beta.kubernetes.io/azure-load-balancer-resource-group: ${AKS_RESOURCE_GROUP}"
		echo "  service.beta.kubernetes.io/azure-pip-name: ${AKS_PUBLIC_IP}"
		echo "To limit who can connect, add service.beta.kubernetes.io/azure-allowed-ip-ranges (CIDRs)"
		echo "and/or .../azure-allowed-service-tags (service tags). Do not combine a service tag with"
		echo "spec.loadBalancerSourceRanges: kube-proxy enforces that list too and drops the tagged sources."
	fi
	echo
	echo "The cluster bills while it exists. Remove it with:"
	echo "  make delete-aks AKS_SUBSCRIPTION=${SUB} AKS_RESOURCE_GROUP=${AKS_RESOURCE_GROUP} AKS_CLUSTER=${AKS_CLUSTER}${AKS_PUBLIC_IP:+ AKS_PUBLIC_IP=${AKS_PUBLIC_IP}} AKS_CONFIRM_DELETE=${AKS_RESOURCE_GROUP}"
}

# delete removes only what carries the ownership tag. If `create` made the resource
# group, the whole group goes (and everything in it is listed first). If the group
# was there already, only the tagged cluster and registry in it are deleted and the
# group is left alone. Nothing happens without AKS_CONFIRM_DELETE=<resource group>.
delete() {
	preflight
	dry || group_exists || {
		echo "resource group '${AKS_RESOURCE_GROUP}' does not exist in this subscription; nothing to delete"
		return 0
	}

	local acr="${AKS_ACR_NAME:-$(default_acr_name)}" kv="${AKS_KMS_KEY_VAULT:-$(default_kv_name)}"
	local own_group="" own_cluster="" own_acr="" own_ip="" own_identity="" own_kv=""
	if dry; then
		own_group=1
	else
		[ "$(group_tag)" != "${OWNER_TAG_VALUE}" ] || own_group=1
		[ "$(cluster_tag)" != "${OWNER_TAG_VALUE}" ] || own_cluster=1
		[ "$(acr_tag "${acr}")" != "${OWNER_TAG_VALUE}" ] || own_acr=1
		[ -z "${AKS_PUBLIC_IP}" ] || [ "$(ip_tag "${AKS_PUBLIC_IP}")" != "${OWNER_TAG_VALUE}" ] || own_ip=1
		[ "$(identity_tag "${AKS_IDENTITY_NAME}")" != "${OWNER_TAG_VALUE}" ] || own_identity=1
		[ "$(kv_tag "${kv}")" != "${OWNER_TAG_VALUE}" ] || own_kv=1
	fi
	# The ownership tag is not enough for the vault and the identity: any cluster this
	# delete leaves in place may use them (its KMS key, its control-plane or kubelet
	# identity), for instance a second cluster in a group create-aks did not create, or
	# one that a run with AKS_KMS=true reused. Deleting the vault from under it would
	# lose its Secrets. So every cluster in the subscription is checked, except those
	# this delete removes (the whole group's, or just AKS_CLUSTER), and whatever one of
	# them uses is kept (in a group create-aks did not create) or stops the delete (in
	# one it did, since the whole group goes). Clusters in other subscriptions cannot
	# be seen from here.
	local keep_kv="" keep_identity="" users_kv="" users_identity=""
	if ! dry && [ -n "${own_group}${own_kv}${own_identity}" ]; then
		set -f # the lists below are split on spaces, and one may hold a literal "*"
		local all line cid refs gone_prefix gone_id kv_l id_l group_l vaults_l v
		all="$(az aks list --subscription "${SUB}" -o tsv --query "[].join(' ', [id,
			securityProfile.azureKeyVaultKms.keyId || '-', join(' ', keys(identity.userAssignedIdentities || \`{}\`)),
			identityProfile.kubeletidentity.resourceId || '-'])")" \
			|| die "could not list the subscription's clusters, so cannot tell whether one still uses the Key Vault or identity; nothing was deleted"
		group_l="$(lower "/subscriptions/${SUB}/resourceGroups/${AKS_RESOURCE_GROUP}/")"
		gone_prefix=""; gone_id=""
		if [ -n "${own_group}" ]; then gone_prefix="${group_l}"
		elif [ -n "${own_cluster}" ]; then gone_id="${group_l}providers/microsoft.containerservice/managedclusters/$(lower "${AKS_CLUSTER}")"
		fi
		kv_l="$(lower "${kv}")"
		id_l="${group_l}providers/microsoft.managedidentity/userassignedidentities/$(lower "${AKS_IDENTITY_NAME}")"
		vaults_l=""
		local users entry vname vusers
		entry="$(kv_user_entry)"
		if [ -n "${own_group}" ]; then
			# --resource-type vault: without it, az (2.93) lists vaults and managed HSMs
			# together and turns any listing error into an empty, successful answer.
			users="$(az keyvault list --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" --resource-type vault \
				--query "[].join(' ', [name, tags.\"${KV_USERS_TAG}\" || ''])" -o tsv)" \
				|| die "could not list the Key Vaults in '${AKS_RESOURCE_GROUP}'; nothing was deleted"
			while read -r vname vusers; do
				[ -n "${vname}" ] || continue
				vaults_l="${vaults_l} $(lower "${vname}")"
				# A cluster outside the group that create-aks ever gave this vault to.
				for v in ${vusers}; do
					case "${v}" in
						"$(lower "${AKS_RESOURCE_GROUP}")/"*) ;;
						*) users_kv="${users_kv} ${v}" ;;
					esac
				done
			done <<< "${users}"
		elif [ -n "${own_kv}" ]; then
			# Kept unless every cluster create-aks gave it to is the one deleted here.
			users="$(az keyvault show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${kv}" \
				--query "tags.\"${KV_USERS_TAG}\" || ''" -o tsv)" \
				|| die "could not read which clusters use Key Vault '${kv}'; nothing was deleted"
			if [ -z "${users}" ]; then
				keep_kv=" unknown (the vault does not record them)"
			else
				for v in ${users}; do
					[ -n "${own_cluster}" ] && [ "${v}" = "${entry}" ] && continue
					[ "${v}" != "*" ] || v="(more than the vault's tag could list)"
					keep_kv="${keep_kv} ${v}"
				done
			fi
		fi
		while read -r cid refs; do
			[ -n "${cid}" ] || continue
			cid="$(lower "${cid}")"
			if [ -n "${gone_prefix}" ]; then case "${cid}" in "${gone_prefix}"*) continue ;; esac; fi
			[ "${cid}" != "${gone_id}" ] || continue
			refs=" $(lower "${refs}") "
			if [ -n "${own_group}" ]; then
				# The whole group goes: any identity or vault in it that this cluster uses.
				case "${refs}" in *" ${group_l}providers/microsoft.managedidentity/"*) users_identity="${users_identity} ${cid##*/}" ;; esac
				for v in ${vaults_l}; do
					case "${refs}" in *" https://${v}.vault."*) users_kv="${users_kv} ${cid##*/}" ;; esac
				done
			else
				case "${refs}" in *" https://${kv_l}.vault."*) [ -z "${own_kv}" ] || keep_kv="${keep_kv} ${cid##*/}" ;; esac
				case "${refs}" in *" ${id_l} "*) [ -z "${own_identity}" ] || keep_identity="${keep_identity} ${cid##*/}" ;; esac
			fi
		done <<< "${all}"
		if [ -n "${users_kv}${users_identity}" ]; then
			die "cluster(s)${users_kv}${users_identity} outside resource group '${AKS_RESOURCE_GROUP}' use, or were given by create-aks (and may still need), a Key Vault or managed identity in it, and the whole group would be deleted. Nothing was deleted."
		fi
		[ -z "${keep_kv}" ] || own_kv=""
		[ -z "${keep_identity}" ] || own_identity=""
		set +f
	fi

	say "delete plan for resource group '${AKS_RESOURCE_GROUP}'"
	if [ -n "${own_group}" ]; then
		echo "    ${AKS_DRY_RUN:+(dry run: assuming) }The group was created by create-aks: the WHOLE GROUP is deleted, with everything in it:"
		dry || az resource list --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" --query '[].[type,name]' -o tsv 2>/dev/null | sed 's/^/      - /' || true
		echo "    (and the cluster's managed node resource group, which Azure removes with the cluster)"
	else
		echo "    The group was NOT created by create-aks (no ${OWNER_TAG} tag): it is kept."
		if [ -n "${own_cluster}" ]; then echo "      - delete AKS cluster '${AKS_CLUSTER}'"; else echo "      - keep AKS cluster '${AKS_CLUSTER}' (absent, or not created by create-aks)"; fi
		if [ -n "${own_acr}" ]; then echo "      - delete container registry '${acr}'"; else echo "      - keep container registry '${acr}' (absent, or not created by create-aks)"; fi
		if [ -n "${own_ip}" ]; then echo "      - delete public IP '${AKS_PUBLIC_IP}'"
		elif [ -n "${AKS_PUBLIC_IP}" ]; then echo "      - keep public IP '${AKS_PUBLIC_IP}' (absent, or not created by create-aks)"; fi
		if [ -n "${own_identity}" ]; then echo "      - delete managed identity '${AKS_IDENTITY_NAME}'"
		elif [ -n "${keep_identity}" ]; then echo "      - keep managed identity '${AKS_IDENTITY_NAME}': cluster(s)${keep_identity}, which stay, use it"; fi
		if [ -n "${own_kv}" ]; then echo "      - delete Key Vault '${kv}'"
		elif [ -n "${keep_kv}" ]; then
			echo "      - keep Key Vault '${kv}': other clusters use it, or were given it by create-aks:${keep_kv}."
			echo "        Their Secrets may be encrypted with a key in it (KMS), even after a move to another key,"
			echo "        until they are rewritten."
			echo "        Once no cluster needs it: az keyvault delete --subscription ${SUB} --name ${kv}"
		fi
	fi
	# A deleted Key Vault (and the KMS key in it) stays recoverable, and its name taken,
	# for its retention period; create-aks recovers it if run again in that time.
	local vaults=""
	if [ -n "${own_group}" ]; then
		dry || vaults="$(az keyvault list --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" --resource-type vault \
			--query "[?tags.\"${OWNER_TAG_KEY}\"=='${OWNER_TAG_VALUE}'].name" -o tsv 2>/dev/null | tr '\n' ' ' || true)"
	elif [ -n "${own_kv}" ]; then
		vaults="${kv} "
	fi
	if [ -n "${vaults}" ]; then
		echo "    Key Vault ${vaults}stays soft-deleted for its retention period (AKS_KMS_RETENTION_DAYS when created),"
		echo "    its name taken. To free it sooner, after this delete (the key is then gone for good):"
		echo "      az keyvault purge --subscription ${SUB} --name <vault>"
	fi
	local kubeconfig_ours="" kc_user="" server
	# Ours only when it is what create writes for THIS cluster and holds nothing else:
	# one cluster, one context and one user entry; the user named as az names this
	# group's and cluster's credentials (clusterAdmin_<group>_<cluster>, or clusterUser_
	# in a file written before create-aks fetched admin credentials); the context using
	# that user; the current context the cluster's (<cluster>-admin, or <cluster>); and
	# the API server this cluster's. Names alone do not pin it: the same group and
	# cluster names in another subscription give an identical file (default path
	# included) but for the server. The server is read here, before anything is
	# deleted; if the cluster is already gone it cannot be checked, and the file is
	# kept. A file with more in it is someone's merged kubeconfig, and is kept.
	if [ -f "${AKS_KUBECONFIG}" ] \
		&& [ "$(grep -c '^- cluster:' "${AKS_KUBECONFIG}")" = 1 ] \
		&& [ "$(grep -c '^- context:' "${AKS_KUBECONFIG}")" = 1 ] \
		&& [ "$(grep -c '^- name:' "${AKS_KUBECONFIG}")" = 1 ]; then
		kc_user="$(sed -n 's/^- name: //p' "${AKS_KUBECONFIG}")"
		case "${kc_user}" in
			"clusterAdmin_${AKS_RESOURCE_GROUP}_${AKS_CLUSTER}"|"clusterUser_${AKS_RESOURCE_GROUP}_${AKS_CLUSTER}")
				if grep -qxF "    user: ${kc_user}" "${AKS_KUBECONFIG}" \
					&& grep -qxF -e "current-context: ${AKS_CLUSTER}-admin" -e "current-context: ${AKS_CLUSTER}" "${AKS_KUBECONFIG}"; then
					if dry; then
						kubeconfig_ours=1
					else
						# Public and private API server names; tsv prints an absent one as None.
						for server in $(az aks show --subscription "${SUB}" -g "${AKS_RESOURCE_GROUP}" -n "${AKS_CLUSTER}" \
							--query '[fqdn, privateFqdn]' -o tsv 2>/dev/null || true); do
							[ "${server}" != None ] || continue
							! grep -qxF "    server: https://${server}:443" "${AKS_KUBECONFIG}" || kubeconfig_ours=1
						done
					fi
				fi ;;
		esac
	fi
	if [ -n "${kubeconfig_ours}" ]; then
		echo "    The kubeconfig file ${AKS_KUBECONFIG} is removed${AKS_DRY_RUN:+ (dry run: its API server is not checked)}."
	elif [ -f "${AKS_KUBECONFIG}" ]; then
		echo "    The kubeconfig file ${AKS_KUBECONFIG} is kept: it is not one create-aks wrote for this cluster alone (or the cluster is gone, so its API server cannot be checked)."
	fi

	if [ -z "${own_group}${own_cluster}${own_acr}${own_ip}${own_identity}${own_kv}${kubeconfig_ours}" ]; then
		echo "nothing here was created by create-aks; nothing to delete"
		return 0
	fi
	if ! dry && [ "${AKS_CONFIRM_DELETE}" != "${AKS_RESOURCE_GROUP}" ]; then
		echo
		echo "Nothing deleted. To carry out this plan, repeat the command with AKS_CONFIRM_DELETE=${AKS_RESOURCE_GROUP}"
		exit 1
	fi

	if [ -n "${own_group}" ]; then
		run az group delete --subscription "${SUB}" --name "${AKS_RESOURCE_GROUP}" --yes
	else
		[ -z "${own_cluster}" ] || run az aks delete --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" --name "${AKS_CLUSTER}" --yes
		[ -z "${own_acr}" ] || run az acr delete --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" --name "${acr}" --yes
		# After the cluster: its load balancer holds the address until the cluster is gone.
		[ -z "${own_ip}" ] || run az network public-ip delete --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" --name "${AKS_PUBLIC_IP}"
		# After the cluster, which uses both.
		[ -z "${own_kv}" ] || run az keyvault delete --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" --name "${kv}"
		[ -z "${own_identity}" ] || run az identity delete --subscription "${SUB}" --resource-group "${AKS_RESOURCE_GROUP}" --name "${AKS_IDENTITY_NAME}"
	fi
	[ -z "${kubeconfig_ours}" ] || run rm -f "${AKS_KUBECONFIG}"
	say "deleted${AKS_DRY_RUN:+ (dry run: nothing was deleted)}"
}

# Run as a command (make create-aks / delete-aks). Sourced (hack/aks/cluster_test.sh),
# it only defines the functions.
if [ "${BASH_SOURCE[0]}" = "$0" ]; then
	case "${1:-}" in
		create) create ;;
		delete) delete ;;
		*) echo "usage: $0 create|delete   (settings are AKS_* environment variables; see the header)" >&2; exit 2 ;;
	esac
fi
