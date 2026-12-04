#!/usr/bin/env bash
# install.sh applies upstream agent-sandbox's install manifest ($1, a URL or file)
# for `make install-agent-sandbox`, with the Pod Security labels of its namespace,
# agent-sandbox-system, set first and kept:
#
#   - Upstream's controller meets the "baseline" profile, not "restricted" (no
#     runAsNonRoot or seccomp). Upstream's manifest makes the namespace without
#     labels, so on a cluster whose default level is "restricted" the controller
#     would be refused. So the namespace is read first, created only if missing, and
#     labelled enforce=baseline (audit=restricted) before anything else is applied.
#   - An enforce label already there is kept, but "restricted" stops here: the
#     controller could never start, and quietly lowering an admin's label is worse.
#   - Applying upstream's unlabelled Namespace can still delete labels that an
#     earlier client-side `kubectl apply` set (they are in its last-applied
#     configuration and missing from the new one). So the Pod Security labels read
#     before the apply are put back right after it, before the rollout is awaited.
#
# Env: KUBECTL (command plus flags, word-split; default "kubectl").
set -euo pipefail

manifest=${1:?usage: install.sh MANIFEST}
KUBECTL=${KUBECTL:-kubectl}
ns=agent-sandbox-system
psa=pod-security.kubernetes.io

# labels prints the namespace's six Pod Security labels, "|"-separated (label values
# cannot contain "|").
labels() {
	# KUBECTL is deliberately unquoted: it carries --context/--kubeconfig flags.
	$KUBECTL get namespace "$ns" -o jsonpath='{.metadata.labels.pod-security\.kubernetes\.io/enforce}|{.metadata.labels.pod-security\.kubernetes\.io/enforce-version}|{.metadata.labels.pod-security\.kubernetes\.io/audit}|{.metadata.labels.pod-security\.kubernetes\.io/audit-version}|{.metadata.labels.pod-security\.kubernetes\.io/warn}|{.metadata.labels.pod-security\.kubernetes\.io/warn-version}'
}
keys=(enforce enforce-version audit audit-version warn warn-version)

found=$($KUBECTL get namespace "$ns" --ignore-not-found -o name)
if [ -z "$found" ]; then
	$KUBECTL create namespace "$ns"
fi

IFS='|' read -r -a before <<<"$(labels)|"
case "${before[0]:-}" in
"")
	add=("$psa/enforce=baseline")
	[ -n "${before[2]:-}" ] || add+=("$psa/audit=restricted")
	$KUBECTL label namespace "$ns" "${add[@]}"
	IFS='|' read -r -a before <<<"$(labels)|"
	;;
restricted)
	echo "ERROR: namespace $ns enforces Pod Security \"restricted\", which upstream's agent-sandbox" >&2
	echo "  controller does not meet (it meets \"baseline\"). Label it baseline, then re-run:" >&2
	echo "  kubectl label namespace $ns --overwrite $psa/enforce=baseline" >&2
	exit 1
	;;
*)
	echo "namespace $ns keeps its own Pod Security label enforce=${before[0]}"
	;;
esac

$KUBECTL apply -f "$manifest"

IFS='|' read -r -a after <<<"$(labels)|"
restore=()
for i in "${!keys[@]}"; do
	if [ -n "${before[$i]:-}" ] && [ "${before[$i]}" != "${after[$i]:-}" ]; then
		restore+=("$psa/${keys[$i]}=${before[$i]}")
	fi
done
if [ "${#restore[@]}" -gt 0 ]; then
	echo "upstream's manifest changed namespace $ns's Pod Security labels; putting back: ${restore[*]}"
	$KUBECTL label namespace "$ns" --overwrite "${restore[@]}"
fi
