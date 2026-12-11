#!/usr/bin/env bash
# allow.sh CLASS NAMESPACE [APP] lets NAMESPACE/APP use the AgentProviderClass
# CLASS: it adds the entry to the class's spec.tenants unless it is already there.
# An empty APP means declarative AgentRuns in NAMESPACE (they have no app); "*" as
# NAMESPACE or APP matches any. It only ever adds, so it never drops a tenant an
# administrator listed, and it is safe to re-run.
#
# The arguments are checked against the CRD's own patterns before use, so nothing
# from them can reach the patch as anything but a name.
#
# Env: KUBECTL (command plus flags, word-split; default "kubectl").
set -euo pipefail

usage="usage: allow.sh CLASS NAMESPACE [APP]"
class=${1:-}
ns=${2:-}
app=${3:-}
KUBECTL=${KUBECTL:-kubectl}

[ -n "$class" ] && [ -n "$ns" ] || { echo "$usage" >&2; exit 2; }
subdomain='^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$'
label='^[a-z0-9]([-a-z0-9]*[a-z0-9])?$'
if [ "${#class}" -gt 253 ] || ! [[ $class =~ $subdomain ]]; then
	echo "allow-tenant: class '$class' is not an AgentProviderClass name" >&2; exit 2
fi
if [ "$ns" != "*" ] && { [ "${#ns}" -gt 63 ] || ! [[ $ns =~ $label ]]; }; then
	echo "allow-tenant: namespace '$ns' is not a namespace name or '*'" >&2; exit 2
fi
if [ -n "$app" ] && [ "$app" != "*" ] && { [ "${#app}" -gt 253 ] || ! [[ $app =~ $subdomain ]]; }; then
	echo "allow-tenant: app '$app' is not an AgentApp name or '*'" >&2; exit 2
fi
who="$ns/${app:-<declarative AgentRuns>}"

# KUBECTL is deliberately unquoted: it carries flags. One read gives the version and
# the list together, so the version below is the one the list was read at.
read=$($KUBECTL get agentproviderclasses.agents.x-k8s.io -o jsonpath='{.metadata.resourceVersion}{"\n"}{range .spec.tenants[*]}{.namespace}{"/"}{.app}{"\n"}{end}' -- "$class")
rv=$(printf '%s\n' "$read" | head -n 1)
listed=$(printf '%s\n' "$read" | tail -n +2)
[[ $rv =~ ^[0-9A-Za-z._-]+$ ]] || { echo "allow-tenant: unexpected resourceVersion '$rv' on class '$class'" >&2; exit 1; }
if [ -n "$listed" ] && printf '%s\n' "$listed" | grep -Fxq -- "$ns/$app"; then
	echo "class '$class' already allows $who"
	exit 0
fi
entry="{\"namespace\":\"$ns\",\"app\":\"$app\"}"
if [ -z "$listed" ]; then
	# No list yet: create it, but only if the class is unchanged since it was read,
	# so a list another writer added meanwhile is never replaced.
	patch="[{\"op\":\"test\",\"path\":\"/metadata/resourceVersion\",\"value\":\"$rv\"},{\"op\":\"add\",\"path\":\"/spec/tenants\",\"value\":[$entry]}]"
else
	patch="[{\"op\":\"add\",\"path\":\"/spec/tenants/-\",\"value\":$entry}]"
fi
$KUBECTL patch agentproviderclasses.agents.x-k8s.io --type=json -p "$patch" -- "$class" >/dev/null
# A CRD from before spec.tenants existed prunes the field without an error, which
# would report a grant the class does not have; read it back to be sure.
kept=$($KUBECTL get agentproviderclasses.agents.x-k8s.io -o jsonpath='{range .spec.tenants[*]}{.namespace}{"/"}{.app}{"\n"}{end}' -- "$class")
if ! printf '%s\n' "$kept" | grep -Fxq -- "$ns/$app"; then
	echo "allow-tenant: class '$class' did not keep the new spec.tenants entry: this cluster's" >&2
	echo "  AgentProviderClass CRD predates tenants. Install the current CRDs (make install), then re-run." >&2
	exit 1
fi
echo "class '$class' now allows $who"
