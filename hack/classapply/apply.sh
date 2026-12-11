#!/usr/bin/env bash
# apply.sh NAME [MANIFEST|-] installs the AgentProviderClass NAME from MANIFEST (a
# file, or "-" for stdin, the default) without taking over the class: it creates the
# class when there is none, and otherwise merge-patches it with exactly the fields
# the manifest sets. A field the manifest leaves out (any parameter it does not
# name) is never touched, however it was written: by `kubectl patch`, `kubectl
# edit`, or an administrator's own `kubectl apply`. (A client-side `kubectl apply`
# of the sample would delete a field that is in the class's last-applied
# configuration but not in the sample.)
#
# The class's policy (spec.placement, spec.tenants, spec.identityGrants) belongs
# to the administrator: a manifest's policy is a default for a new class only, and
# is left out of the patch, so a re-install never changes who may use an existing
# class or where, whatever the manifest says (a sample's placement opt-in included).
#
# Env: KUBECTL (command plus flags, word-split; default "kubectl").
set -euo pipefail

usage="usage: apply.sh NAME [MANIFEST|-]"
name=${1:-}
src=${2:--}
KUBECTL=${KUBECTL:-kubectl}
[ -n "$name" ] || { echo "$usage" >&2; exit 2; }
subdomain='^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$'
if [ "${#name}" -gt 253 ] || ! [[ $name =~ $subdomain ]]; then
	echo "classapply: '$name' is not an AgentProviderClass name" >&2; exit 2
fi
manifest=$(cat -- "$src")

# KUBECTL is deliberately unquoted: it carries flags.
if [ -z "$($KUBECTL get agentproviderclasses.agents.x-k8s.io --ignore-not-found -o name -- "$name")" ]; then
	if out=$(printf '%s\n' "$manifest" | $KUBECTL create -f - 2>&1); then
		printf '%s\n' "$out"
		exit 0
	fi
	case $out in
	*AlreadyExists* | *"already exists"*) ;; # created meanwhile: patch it below
	*) printf '%s\n' "$out" >&2; exit 1 ;;
	esac
fi
# Drop the policy fields locally (no request to the API server): a merge patch's
# null removes a field, and is a no-op for one the manifest does not set.
patch=$(printf '%s\n' "$manifest" |
	$KUBECTL patch --local -f - --type=merge -o json -p '{"spec":{"placement":null,"tenants":null,"identityGrants":null}}')
printf '%s\n' "$patch" | $KUBECTL patch agentproviderclasses.agents.x-k8s.io --type=merge --patch-file=/dev/stdin -- "$name"
