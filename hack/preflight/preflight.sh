#!/usr/bin/env bash
# The cluster read behind `make preflight` (and the gate in `make deploy` and
# `make dev-up`): read everything the provider-class policy check needs, then run
# controller/cmd/aei-preflight over it. Read-only.
#
# It passes without a check only when the AgentProviderClass CRD is confirmed
# absent (a fresh install). Any read it cannot complete fails it: a CRD lookup
# that errors, or an inventory kubectl reports as failed, even when kubectl printed
# a JSON list of what it could read, since a partial list could leave out exactly
# what would be refused.
#
# Environment: KUBECTL (kubectl and its cluster-selection flags, as one string, the
# way the Makefile builds it), PREFLIGHT_CMD (the checker; default `go -C controller
# run ./cmd/aei-preflight`), PREFLIGHT_MANAGER_NAMESPACE (default aei-system), and
# the cluster the fixes it prints must target: PREFLIGHT_KUBECONFIG and
# PREFLIGHT_CONTEXT (its current context, resolved here, when empty),
# PREFLIGHT_CONTEXT alone (a context of the default kubeconfig), or
# PREFLIGHT_KIND_CLUSTER; and PREFLIGHT_KUBECTL_BIN, the kubectl executable those
# fixes must run when it is not the default.
set -euo pipefail
# kubectl and its flags, split once into an array, so a context added below stays
# one argument whatever it holds.
read -r -a kubectl <<<"${KUBECTL:-kubectl}"
CHECK=${PREFLIGHT_CMD:-go -C controller run ./cmd/aei-preflight}
crd=agentproviderclasses.agents.x-k8s.io
context=${PREFLIGHT_CONTEXT:-}

# A kubeconfig given without a context means its current context, which can change
# after this runs. Resolve it once, read through it, and name it in the fixes, so a
# fix copied later acts on the cluster that was checked.
if [ -n "${PREFLIGHT_KUBECONFIG:-}" ] && [ -z "$context" ]; then
	if ! context=$("${kubectl[@]}" config current-context) || [ -z "$context" ]; then
		echo "preflight: could not tell the current context of $PREFLIGHT_KUBECONFIG, so the cluster was NOT" >&2
		echo "  checked. Name one with KUBE_CONTEXT=<context> and re-run." >&2
		exit 1
	fi
	kubectl+=(--context "$context")
fi

if ! found=$("${kubectl[@]}" get crd "$crd" --ignore-not-found -o name); then
	echo "preflight: could not read CRD $crd, so the cluster was NOT checked." >&2
	echo "  Fix access to the cluster (preflight needs get on customresourcedefinitions) and re-run." >&2
	exit 1
fi
if [ -z "$found" ]; then
	echo "preflight: the cluster has no AEI CRDs, so there is nothing to check (a fresh install)."
	exit 0
fi

inventory=$(mktemp)
trap 'rm -f "$inventory"' EXIT
# Group-qualified, so another API group's agentapps or agentruns cannot stand in.
resources=agentproviderclasses.agents.x-k8s.io,agentapps.agents.x-k8s.io,agentruns.agents.x-k8s.io,namespaces
if ! "${kubectl[@]}" get "$resources" -A -o json >"$inventory"; then
	echo "preflight: could not read every provider class, AgentApp, AgentRun and namespace, so the" >&2
	echo "  cluster was NOT checked: what it could not read may be what the new controller refuses." >&2
	echo "  Preflight needs list on all four, cluster-wide. Fix that and re-run." >&2
	exit 1
fi

# CHECK is a command line (default: go and its arguments), split on purpose.
# shellcheck disable=SC2086
$CHECK -manager-namespace "${PREFLIGHT_MANAGER_NAMESPACE:-aei-system}" \
	-kubeconfig "${PREFLIGHT_KUBECONFIG:-}" -context "$context" \
	-kind-cluster "${PREFLIGHT_KIND_CLUSTER:-}" -kubectl-bin "${PREFLIGHT_KUBECTL_BIN:-}" <"$inventory"
