#!/usr/bin/env bash
# Offline regression tests for cluster.sh. Each case sources the script in a subshell
# with az and kubectl replaced by shell functions that answer from canned data, so
# nothing reaches Azure or a cluster. They cover the decisions where a wrong or missing
# answer could delete or grant too much: role scopes, what delete-aks keeps, and when
# the KMS Secret rewrite counts as finished.
#
#   make test-aks        (or: bash hack/aks/cluster_test.sh)
#
# Works under macOS's bash 3.2.
set -o nounset -o pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SUB_ID=11111111-2222-3333-4444-555555555555
GROUP_ID="/subscriptions/${SUB_ID}/resourcegroups/rg"
PASSED=0
FAILED=0

# setup runs inside each case's subshell, after cluster.sh is sourced.
setup() {
	SUB="${SUB_ID}"
	AKS_RESOURCE_GROUP=rg AKS_CLUSTER=a AKS_IDENTITY_NAME=a-identity AKS_KMS_KEY_VAULT=myvault
	AKS_KUBECONFIG=/nonexistent
	preflight() { :; }
	sleep() { :; }
	cd "${HERE}" # a directory with files in it, so an unguarded * would glob
}

# cluster <name> <kms key id or -> <user-assigned identity id or -> prints one row of
# the `az aks list` answer delete() reads.
cluster() { echo "${GROUP_ID}/providers/Microsoft.ContainerService/managedClusters/$1 $2 $3 -"; }
identity_id() { echo "${GROUP_ID}/providers/Microsoft.ManagedIdentity/userAssignedIdentities/$1"; }

# az for delete(), from GROUP_TAG, CLUSTER_TAG, USERS (the vault's aei-kms-clusters
# tag), CLUSTERS (az aks list rows) and LIST_DENIED.
delete_az() {
	case "$*" in
		"group show"*"-o none") return 0 ;;
		"group show"*tags*) echo "${GROUP_TAG:-}" ;;
		"aks show"*tags*) echo "${CLUSTER_TAG:-}" ;;
		"acr show"*tags*) echo "" ;;
		"identity show"*tags*) echo make-create-aks ;;
		"keyvault show"*aei-kms-clusters*) echo "${USERS:-}" ;;
		"keyvault show"*tags*) echo make-create-aks ;;
		"aks list"*) printf '%s\n' "${CLUSTERS:-}" ;;
		"keyvault list"*"--resource-type vault"*)
			if [ -n "${LIST_DENIED:-}" ]; then echo "ERROR: (AuthorizationFailed) denied" >&2; return 1; fi
			echo "myvault ${USERS:-}" ;;
		# What az 2.93 does without --resource-type: a listing error becomes an empty,
		# successful answer.
		"keyvault list"*) [ -n "${LIST_DENIED:-}" ] || echo "myvault ${USERS:-}" ;;
		"resource list"*) echo "Microsoft.KeyVault/vaults myvault" ;;
		"aks show"*"[fqdn, privateFqdn]"*) echo None ;;
		*) echo "unexpected: az $*" >&2; return 1 ;;
	esac
}

# run_case <name> <function> <want: output pattern> [<must not appear: pattern>]
run_case() {
	local out
	out="$( ( source "${HERE}/cluster.sh"; setup; "$2" ) 2>&1 )"
	if printf '%s\n' "${out}" | grep -qE -- "$3" \
		&& { [ -z "${4:-}" ] || ! printf '%s\n' "${out}" | grep -qE -- "$4"; }; then
		PASSED=$((PASSED + 1))
		echo "ok   $1"
	else
		FAILED=$((FAILED + 1))
		echo "FAIL $1"
		echo "     want: $3${4:+   and not: $4}"
		printf '%s\n' "${out}" | sed 's/^/     | /'
	fi
}

# --- role scopes -------------------------------------------------------------------

t_role_empty_scope() {
	az() { echo "az called: $*"; }
	ensure_role aaaaaaaa-0000-0000-0000-000000000001 User "Azure Kubernetes Service RBAC Cluster Admin" "" you
}
run_case "an empty role scope is refused before az is called" t_role_empty_scope "refusing to assign" "az called"

t_role_other_group() {
	az() { echo "az called: $*"; }
	ensure_role aaaaaaaa-0000-0000-0000-000000000001 User R "/subscriptions/${SUB}/resourceGroups/other/providers/x/y/z" you
}
run_case "a role scope outside the resource group is refused" t_role_other_group "refusing to assign" "az called"

# --- delete-aks: what it keeps -------------------------------------------------------

t_group_vault_list_denied() {
	GROUP_TAG=make-create-aks LIST_DENIED=1 CLUSTERS="$(cluster a - -)"
	az() { delete_az "$@"; }
	delete
}
run_case "whole-group delete stops when the vault listing fails" t_group_vault_list_denied \
	"could not list the Key Vaults" "WHOLE GROUP is deleted"

t_group_vault_outside_user() {
	GROUP_TAG=make-create-aks USERS="rg/a other/x" CLUSTERS="$(cluster a - -)"
	az() { delete_az "$@"; }
	delete
}
run_case "whole-group delete stops when the vault is recorded for a cluster outside the group" \
	t_group_vault_outside_user "outside resource group 'rg'" "WHOLE GROUP is deleted"

t_group_vault_outside_reference() {
	GROUP_TAG=make-create-aks USERS="rg/a" CLUSTERS="$(cluster a - -)
${GROUP_ID%/rg}/other/providers/Microsoft.ContainerService/managedClusters/x https://myvault.vault.azure.net/keys/k/1 - -"
	az() { delete_az "$@"; }
	delete
}
run_case "whole-group delete stops when a cluster outside the group uses the vault" \
	t_group_vault_outside_reference "outside resource group 'rg'" "WHOLE GROUP is deleted"

t_vault_rotated_sibling() {
	CLUSTER_TAG=make-create-aks USERS="rg/a rg/b"
	CLUSTERS="$(cluster a https://myvault.vault.azure.net/keys/etcd-kms/1 -)
$(cluster b https://othervault.vault.azure.net/keys/k/2 -)"
	az() { delete_az "$@"; }
	delete
}
run_case "a vault recorded for a surviving cluster that moved to another key is kept" \
	t_vault_rotated_sibling "keep Key Vault 'myvault'.*rg/b" "delete Key Vault"

t_vault_only_this_cluster() {
	CLUSTER_TAG=make-create-aks USERS="rg/a" CLUSTERS="$(cluster a https://myvault.vault.azure.net/keys/etcd-kms/1 -)"
	az() { delete_az "$@"; }
	delete
}
run_case "a vault recorded only for the deleted cluster is deleted" t_vault_only_this_cluster "delete Key Vault 'myvault'"

t_vault_unrecorded() {
	CLUSTER_TAG=make-create-aks USERS="" CLUSTERS="$(cluster a - -)"
	az() { delete_az "$@"; }
	delete
}
run_case "a vault that records no clusters is kept" t_vault_unrecorded "keep Key Vault 'myvault'" "delete Key Vault"

t_record_unknown_history() {
	AKS_CLUSTER=b
	az() {
		case "$*" in
			"keyvault show"*aei-kms-clusters*) echo "" ;;
			"tag update"*) echo "tag update: $*" ;;
		esac
	}
	kms_record_user myvault "${GROUP_ID}/providers/Microsoft.KeyVault/vaults/myvault"
}
run_case "reusing a vault with no record marks it shared (*), not used by this cluster alone" \
	t_record_unknown_history "aei-kms-clusters=\\*" "aei-kms-clusters=rg/b"

t_vault_shared_star() {
	AKS_CLUSTER=b AKS_IDENTITY_NAME=b-identity CLUSTER_TAG=make-create-aks USERS="*" CLUSTERS="$(cluster b https://myvault.vault.azure.net/keys/etcd-kms/1 -)"
	az() { delete_az "$@"; }
	delete
}
run_case "deleting the cluster that reused it keeps a vault marked shared (*)" t_vault_shared_star \
	"keep Key Vault 'myvault'" "delete Key Vault"

t_identity_sibling() {
	CLUSTER_TAG=make-create-aks USERS="rg/a" CLUSTERS="$(cluster a - "$(identity_id a-identity)")
$(cluster b - "$(identity_id a-identity)")"
	az() { delete_az "$@"; }
	delete
}
run_case "an identity a surviving cluster uses is kept" t_identity_sibling "keep managed identity 'a-identity'" "delete managed identity"

# --- KMS Secret rewrite ---------------------------------------------------------------

t_rewrite_rejected() {
	AKS_KMS=false AKS_KMS_REWRITE_SECRETS=false
	local key=https://myvault.vault.azure.net/keys/etcd-kms/1
	az() { case "$*" in "aks show"*keyId*) echo "${key}" ;; esac; }
	kubectl() {
		shift 2 # --kubeconfig <file>
		case "$*" in
			"get configmap -n kube-system aei-kms-secrets-migrated --ignore-not-found"*)
				echo "Warning: throttled" >&2; printf 'pending %s' "${key}" ;;
			"get secrets --all-namespaces"*) echo "agents guarded" ;;
			"get --raw "*) echo '{}' ;;
			"replace --raw "*) cat >/dev/null; echo "admission webhook denied: PolicyNotFound" >&2; return 1 ;;
			"get secret -n agents guarded --ignore-not-found -o name") echo secret/guarded ;;
			"create configmap"*) echo "marker: $*" ;;
			"apply -f -") cat ;;
		esac
	}
	kms_migrate
}
run_case "a rejected Secret write (mentioning NotFound) keeps the rewrite pending" t_rewrite_rejected \
	"could not be rewritten" "state=done"

t_rewrite_other_key() {
	AKS_KMS=false AKS_KMS_REWRITE_SECRETS=false
	az() { case "$*" in "aks show"*keyId*) echo https://othervault.vault.azure.net/keys/k/2 ;; esac; }
	kubectl() {
		shift 2
		case "$*" in
			"get configmap"*) printf 'pending https://myvault.vault.azure.net/keys/etcd-kms/1' ;;
			*) echo "kubectl called: $*" ;;
		esac
	}
	kms_migrate
}
run_case "a rewrite pending for another key is not resumed on its own" t_rewrite_other_key \
	"not resumed on its own" "kubectl called"

echo
echo "${PASSED} passed, ${FAILED} failed"
[ "${FAILED}" = 0 ]
