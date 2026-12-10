#!/usr/bin/env bash
# apply.sh applies the 'isolated' (agent-sandbox) AgentProviderClass for `make`:
# the sample manifest at $1, rendered by hack/isolatedclass with the live class's
# settings and any ISOLATION_CLASS / RUNTIME_* given in the environment (make passes
# command-line variables through). Values are read and written as data, never as
# shell source.
#
# It reads the live class once. NotFound means a first install (the sample's
# defaults); any other failure stops it before applying, because applying the
# sample without the live settings would reset them (a read-only root made
# writable, limits dropped).
#
# Env: KUBECTL (command plus flags, word-split; default "kubectl"), RENDER (default
# "go run ./hack/isolatedclass"), CLASS_APPLY (default hack/classapply/apply.sh),
# KIND_CLUSTER (only for a hint).
set -euo pipefail

sample=${1:?usage: apply.sh SAMPLE}
KUBECTL=${KUBECTL:-kubectl}
RENDER=${RENDER:-go run ./hack/isolatedclass}
CLASS_APPLY=${CLASS_APPLY:-$(dirname -- "$0")/../classapply/apply.sh}

# KUBECTL and RENDER are deliberately unquoted: they carry flags.
if ! live=$($KUBECTL get agentproviderclasses.agents.x-k8s.io isolated --request-timeout=10s --ignore-not-found -o json); then
	echo "ERROR: could not read the live 'isolated' AgentProviderClass, so it was not re-applied:" >&2
	echo "  applying the sample without its current settings would reset them. Retry once the cluster answers." >&2
	exit 1
fi
manifest=$(printf '%s' "$live" | $RENDER "$sample")
# Create the class, or merge-patch only the fields the manifest sets (never its
# placement, tenants or identity grants), so an administrator's policy is kept
# however it was written.
printf '%s\n' "$manifest" | KUBECTL="$KUBECTL" "$CLASS_APPLY" isolated -

# The class asks for its isolation class, which resolves to a pod RuntimeClass. If the
# cluster has no such handler the provider fails every dispatch (by design: it will
# not run unisolated under an isolated class), so say so up front.
iso=$($KUBECTL get agentproviderclasses.agents.x-k8s.io isolated --request-timeout=10s -o jsonpath='{.spec.defaultIsolationClass}')
# The name comes from the cluster: check it is a RuntimeClass name (a DNS subdomain)
# and end kubectl's options before it, so it cannot be read as a flag.
name='^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$'
if [ "${#iso}" -gt 253 ] || ! [[ $iso =~ $name ]]; then
	echo "WARNING: the 'isolated' class's defaultIsolationClass is not a RuntimeClass name, so its runs will FAIL at dispatch."
elif ! $KUBECTL get runtimeclass -- "$iso" >/dev/null 2>&1; then
	echo "WARNING: the 'isolated' class sets defaultIsolationClass: $iso, but no such RuntimeClass"
	echo "  exists, so its runs will FAIL at dispatch until one is installed:"
	echo "    make install-gvisor KIND_CLUSTER=${KIND_CLUSTER:-<cluster>}   (kind only; elsewhere install a '$iso' RuntimeClass yourself)"
fi
