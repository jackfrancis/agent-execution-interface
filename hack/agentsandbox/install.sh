#!/usr/bin/env bash
# install.sh applies upstream agent-sandbox's install manifest ($1, a URL or file)
# for `make install-agent-sandbox`, with its namespace, agent-sandbox-system,
# handled here instead of by the manifest:
#
#   - Upstream's controller meets the Pod Security "baseline" profile, not
#     "restricted" (no runAsNonRoot or seccomp). Upstream's manifest makes the
#     namespace without labels, so on a cluster whose default level is "restricted"
#     the controller would be refused. So the namespace is read first, created only
#     if missing, and labelled enforce=baseline (audit=restricted) before anything
#     else is applied.
#   - An enforce label already there is kept, but "restricted" stops here: the
#     controller could never start, and quietly lowering an admin's label is worse.
#   - The manifest is applied WITHOUT its Namespace (FILTER, hack/agentsandbox), so
#     the apply cannot touch the namespace's labels: applying an unlabelled Namespace
#     can delete labels an earlier client-side `kubectl apply` set.
#
# The manifest is fetched and filtered in full before anything is applied.
#
# Env: KUBECTL (command plus flags, word-split; default "kubectl"), FILTER (default
# "go run ./hack/agentsandbox").
set -euo pipefail

manifest=${1:?usage: install.sh MANIFEST}
KUBECTL=${KUBECTL:-kubectl}
FILTER=${FILTER:-go run ./hack/agentsandbox}
ns=agent-sandbox-system
psa=pod-security.kubernetes.io

case "$manifest" in
http://* | https://*) bundle=$(curl -fsSL --retry 3 "$manifest") ;;
*) bundle=$(cat "$manifest") ;;
esac
# FILTER is deliberately unquoted: it carries arguments.
filtered=$(printf '%s\n' "$bundle" | $FILTER)

# KUBECTL is deliberately unquoted: it carries --context/--kubeconfig flags.
found=$($KUBECTL get namespace "$ns" --ignore-not-found -o name)
if [ -z "$found" ]; then
	$KUBECTL create namespace "$ns"
fi

labels=$($KUBECTL get namespace "$ns" -o jsonpath='{.metadata.labels.pod-security\.kubernetes\.io/enforce}|{.metadata.labels.pod-security\.kubernetes\.io/audit}')
IFS='|' read -r enforce audit <<<"$labels|"
case "$enforce" in
"")
	add=("$psa/enforce=baseline")
	[ -n "$audit" ] || add+=("$psa/audit=restricted")
	$KUBECTL label namespace "$ns" "${add[@]}"
	;;
restricted)
	echo "ERROR: namespace $ns enforces Pod Security \"restricted\", which upstream's agent-sandbox" >&2
	echo "  controller does not meet (it meets \"baseline\"). Label it baseline, then re-run:" >&2
	echo "  kubectl label namespace $ns --overwrite $psa/enforce=baseline" >&2
	exit 1
	;;
*)
	echo "namespace $ns keeps its own Pod Security label enforce=$enforce"
	;;
esac

printf '%s\n' "$filtered" | $KUBECTL apply -f -
