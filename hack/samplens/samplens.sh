#!/usr/bin/env bash
# samplens.sh ensure NAMESPACE NAMESPACE_MANIFEST POLICIES_MANIFEST
# samplens.sh delete NAMESPACE
#
# Manages a sample's runtime namespace without adopting one it did not create. The
# namespace manifest creates NAMESPACE labeled app.kubernetes.io/managed-by=aei-samples.
#
#   ensure creates the namespace if it is missing. If it already exists, it must
#          carry that label, or nothing is changed and ensure fails: an
#          administrator's namespace of the same name is not relabeled, and no
#          namespace-wide policy is added to it. Then it applies the policies.
#   delete deletes the namespace only if it carries the label, so it never removes
#          an administrator's namespace (or the workloads in it).
#
# Env: KUBECTL (command plus flags, word-split; default "kubectl").
set -euo pipefail

KUBECTL=${KUBECTL:-kubectl}
owner_key=app.kubernetes.io/managed-by
owner=aei-samples
label='^[a-z0-9]([-a-z0-9]*[a-z0-9])?$'

owner_of() { # prints the namespace's owner label, empty if none; fails if it is missing
	$KUBECTL get namespace -o "jsonpath={.metadata.labels.app\.kubernetes\.io/managed-by}" -- "$1"
}

case ${1:-} in
ensure)
	use="usage: samplens.sh ensure NAMESPACE NAMESPACE_MANIFEST POLICIES_MANIFEST"
	ns=${2:?$use}
	ns_file=${3:?$use}
	policies=${4:?$use}
	[[ $ns =~ $label ]] || { echo "samplens: '$ns' is not a namespace name" >&2; exit 2; }
	# KUBECTL is deliberately unquoted: it carries flags. Create, never apply: it
	# fails on a namespace that already exists instead of relabeling it.
	if out=$($KUBECTL create -f "$ns_file" 2>&1); then
		printf '%s\n' "$out"
	else
		case $out in
		*AlreadyExists* | *"already exists"*) ;;
		*) printf '%s\n' "$out" >&2; exit 1 ;;
		esac
	fi
	# Whether just created or already there, it must be the samples' own.
	if [ "$(owner_of "$ns")" != "$owner" ]; then
		echo "samplens: namespace '$ns' already exists and was not created by the AEI samples (no $owner_key=$owner label), so it was left unchanged." >&2
		echo "  Point the class's namespace parameter at another namespace, or, if this one is meant for AEI runs," >&2
		echo "  hand it over with: kubectl label namespace $ns $owner_key=$owner" >&2
		exit 1
	fi
	$KUBECTL apply -f "$policies"
	;;
delete)
	ns=${2:?usage: samplens.sh delete NAMESPACE}
	[[ $ns =~ $label ]] || { echo "samplens: '$ns' is not a namespace name" >&2; exit 2; }
	# Delete by name and label together, so a namespace without the label is never
	# selected.
	if ! out=$($KUBECTL delete namespace --ignore-not-found -l "$owner_key=$owner" --field-selector "metadata.name=$ns" 2>&1); then
		printf '%s\n' "$out" >&2
		exit 1
	fi
	if [ -n "$out" ] && ! printf '%s' "$out" | grep -q "No resources found"; then
		printf '%s\n' "$out"
	elif [ -n "$($KUBECTL get namespace --ignore-not-found -o name -- "$ns")" ]; then
		echo "left namespace '$ns' in place: it was not created by the AEI samples"
	fi
	;;
*)
	echo "usage: samplens.sh ensure NAMESPACE NAMESPACE_MANIFEST POLICIES_MANIFEST | delete NAMESPACE" >&2
	exit 2
	;;
esac
