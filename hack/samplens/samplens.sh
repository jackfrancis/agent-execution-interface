#!/usr/bin/env bash
# samplens.sh ensure NAMESPACE_MANIFEST POLICIES_MANIFEST CLASS_MANIFEST
# samplens.sh delete NAMESPACE_MANIFEST
#
# Manages a sample's runtime namespace without adopting one it did not create. The
# namespace manifest creates the namespace labeled
# app.kubernetes.io/managed-by=aei-samples, with a Pod Security enforce level. The
# namespace's name is read from that manifest, never passed separately, so the
# namespace checked is always the one the manifests target.
#
#   ensure first checks that the policies and the class's namespace parameter all
#          target the namespace manifest's namespace, and stops before creating
#          anything if they do not. It creates the namespace if it is missing. If
#          it already exists, it must carry the owner label, or nothing is changed
#          and ensure fails: an administrator's namespace of the same name is not
#          relabeled, and no namespace-wide policy is added to it. It must also
#          enforce the manifest's Pod Security level (a namespace handed over with
#          only the owner label does not), or ensure fails before the class is
#          installed. Then it applies the policies.
#   delete deletes the namespace only if it carries the owner label, so it never
#          removes an administrator's namespace (or the workloads in it). The
#          delete is conditional on the UID and resourceVersion it saw, so a
#          namespace whose ownership changes in between is left in place. It
#          returns once that namespace is gone (Kubernetes first empties it,
#          Terminating), so a re-install that follows never lands in it.
#
# Env: KUBECTL (command plus flags, word-split; default "kubectl");
#      SAMPLENS_WAIT_SECONDS (how long delete waits for the namespace to go,
#      default 300); SAMPLENS_POLL_SECONDS (between checks, default 2).
set -euo pipefail

KUBECTL=${KUBECTL:-kubectl}
owner_key=app.kubernetes.io/managed-by
owner=aei-samples
psa_key=pod-security.kubernetes.io/enforce
label='^[a-z0-9]([-a-z0-9]*[a-z0-9])?$'

die() { echo "samplens: $*" >&2; exit 1; }

# fields FILE JSONPATH prints JSONPATH of each object in FILE, one per line, each
# prefixed with "=" so an object without it still shows as a line. It runs locally:
# a local patch with an empty patch makes no request to the API server. KUBECTL is
# deliberately unquoted throughout: it carries flags.
fields() {
	$KUBECTL patch --local -f "$1" --type=merge -p '{}' -o "jsonpath=={$2}{\"\\n\"}"
}

# field FILE JSONPATH prints JSONPATH of the one object in FILE.
field() {
	local v
	v=$(fields "$1" "$2")
	printf '%s' "${v#=}"
}

# namespace_of FILE prints the name of the one Namespace FILE creates.
namespace_of() {
	local kinds name
	kinds=$(fields "$1" .kind)
	[ "$kinds" = =Namespace ] || die "$1 must hold exactly one Namespace (found: ${kinds//$'\n'/ })"
	name=$(field "$1" .metadata.name)
	[[ $name =~ $label ]] || die "'$name' in $1 is not a namespace name"
	printf '%s' "$name"
}

case ${1:-} in
ensure)
	use="usage: samplens.sh ensure NAMESPACE_MANIFEST POLICIES_MANIFEST CLASS_MANIFEST"
	ns_file=${2:?$use}
	policies=${3:?$use}
	class=${4:?$use}
	ns=$(namespace_of "$ns_file")
	psa=$(field "$ns_file" ".metadata.labels.pod-security\.kubernetes\.io/enforce")
	[ -n "$psa" ] || die "$ns_file sets no $psa_key label"
	# Every manifest must target the same namespace, or the one checked here is not
	# the one the policies and runs land in.
	targets=$(fields "$policies" .metadata.namespace)
	while IFS= read -r target; do
		[ "$target" = "=$ns" ] || die "$policies targets namespace '${target#=}', not '$ns' from $ns_file; nothing was changed"
	done <<<"$targets"
	target=$(field "$class" .spec.parameters.namespace)
	[ "$target" = "$ns" ] || die "$class places runs in namespace '$target', not '$ns' from $ns_file; nothing was changed"

	# Create, never apply: it fails on a namespace that already exists instead of
	# relabeling it.
	if out=$($KUBECTL create -f "$ns_file" 2>&1); then
		printf '%s\n' "$out"
	else
		case $out in
		*AlreadyExists* | *"already exists"*) ;;
		*) printf '%s\n' "$out" >&2; exit 1 ;;
		esac
	fi
	# Whether just created or already there, it must be the samples' own, and
	# enforce the Pod Security level the run pods are built for.
	live=$($KUBECTL get namespace -o "jsonpath={.metadata.labels.app\.kubernetes\.io/managed-by}/{.metadata.labels.pod-security\.kubernetes\.io/enforce}/{.status.phase}" -- "$ns")
	IFS=/ read -r live_owner live_psa live_phase <<<"$live"
	if [ "${live_owner:-}" != "$owner" ]; then
		echo "samplens: namespace '$ns' already exists and was not created by the AEI samples (no $owner_key=$owner label), so it was left unchanged." >&2
		echo "  Point the class's namespace parameter at another namespace, or, if this one is meant for AEI runs," >&2
		echo "  hand it over with: kubectl label namespace $ns $owner_key=$owner $psa_key=$psa" >&2
		exit 1
	fi
	if [ "${live_phase:-}" = Terminating ]; then
		die "namespace '$ns' is being deleted; wait for it to go (make samples-delete waits), then re-run"
	fi
	if [ "${live_psa:-}" != "$psa" ]; then
		echo "samplens: namespace '$ns' does not enforce Pod Security level '$psa' ($psa_key=${live_psa:-}), so the sample class was not installed." >&2
		echo "  Set it with: kubectl label --overwrite namespace $ns $psa_key=$psa" >&2
		exit 1
	fi
	$KUBECTL apply -f "$policies"
	;;
delete)
	ns_file=${2:?usage: samplens.sh delete NAMESPACE_MANIFEST}
	ns=$(namespace_of "$ns_file")
	live=$($KUBECTL get namespace --ignore-not-found -o "jsonpath={.metadata.uid} {.metadata.resourceVersion} {.metadata.labels.app\.kubernetes\.io/managed-by}" -- "$ns")
	[ -n "$live" ] || exit 0 # already gone
	read -r uid rv label_value <<<"$live"
	if [ "${label_value:-}" != "$owner" ]; then
		echo "left namespace '$ns' in place: it was not created by the AEI samples"
		exit 0
	fi
	# The API server deletes it only if it is still the namespace just seen, with
	# the owner label; a namespace recreated or relabeled since is left alone.
	body=$(printf '{"kind":"DeleteOptions","apiVersion":"v1","preconditions":{"uid":"%s","resourceVersion":"%s"}}' "$uid" "$rv")
	if ! out=$(printf '%s\n' "$body" | $KUBECTL delete --raw "/api/v1/namespaces/$ns" -f - 2>&1); then
		case $out in
		*Conflict* | *conflict* | *"Precondition failed"* | *NotFound* | *"not found"*)
			echo "left namespace '$ns' in place: it changed after it was checked; re-run to try again"
			exit 0
			;;
		esac
		printf '%s\n' "$out" >&2
		exit 1
	fi
	# A deleted namespace is Terminating until Kubernetes has removed its
	# contents. Wait until a successful read shows the namespace seen above (by
	# UID) is gone; a failed read proves nothing, so it is retried.
	deadline=$((SECONDS + ${SAMPLENS_WAIT_SECONDS:-300}))
	errf=$(mktemp)
	trap 'rm -f "$errf"' EXIT
	while :; do
		# Only stdout is the UID: a warning on stderr must not read as "gone".
		if now=$($KUBECTL get namespace --ignore-not-found -o "jsonpath={.metadata.uid}" -- "$ns" 2>"$errf"); then
			[ "$now" = "$uid" ] || break
			why="it is still terminating"
		else
			why="it could not be read: $(cat "$errf")"
		fi
		if [ "$SECONDS" -ge "$deadline" ]; then
			die "namespace '$ns' was not confirmed gone after ${SAMPLENS_WAIT_SECONDS:-300}s ($why); check it with: kubectl get namespace $ns -o yaml"
		fi
		sleep "${SAMPLENS_POLL_SECONDS:-2}"
	done
	echo "namespace \"$ns\" deleted"
	;;
*)
	echo "usage: samplens.sh ensure NAMESPACE_MANIFEST POLICIES_MANIFEST CLASS_MANIFEST | delete NAMESPACE_MANIFEST" >&2
	exit 2
	;;
esac
