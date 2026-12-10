package runtimespec

import (
	"context"
	"crypto/sha256"
	"encoding/base32"
	"fmt"
	"os"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// appToken is the placeholder a namespace parameter uses to opt into per-app
// placement: a class whose namespace is e.g. "{app}-runtime" lands each app's runs
// in a runtime namespace of its own, keeping the untrusted runtime out of the app's
// control-plane namespace (where its secrets and web tier live).
const appToken = "{app}"

// PoolNamespace is the shared runtime namespace app-less runs (the declarative
// AgentRun path) land in under a per-app ({app}) placement policy. No app-derived
// name can equal it: those always end in a "-" and a hashSuffixLen-character suffix
// (see Namespace), and its last segment, "pool", is shorter than that.
const PoolNamespace = "aei-runtime-pool"

// hashSuffixLen is the length of the owner hash at the end of every app-derived
// runtime namespace name: 13 base32 characters, 65 bits of SHA-256.
const hashSuffixLen = 13

// maxNSLen is the DNS-1123 label limit a namespace name must fit in.
const maxNSLen = 63

// Namespace resolves the AgentProviderClass namespace parameter for one run — the
// admin's placement policy. It returns the target namespace and whether AEI owns
// (provisions) it:
//
//   - a value containing the {app} token gives each app (each origin namespace and
//     app name pair) its own runtime namespace (managed=true). The token expands to
//     "<origin namespace>-<app>", the whole name is made DNS-1123-safe and cut to
//     leave room for a suffix, and "-<hash>" is appended: hashSuffixLen base32
//     characters of the SHA-256 of the exact, unsanitized template, origin
//     namespace and app.
//     For namespace "gofer", app "gofer" and "{app}-runtime" that is
//     "gofer-gofer-runtime-<hash>". The readable part may coincide for different
//     apps (sanitizing lowercases and collapses characters, and long names are
//     cut); the hash keeps the names apart, and EnsureRuntimeNamespace refuses a
//     namespace another owner holds should two ever collide. An app-less run (the
//     declarative AgentRun path) pools into PoolNamespace (managed=true);
//   - a non-empty literal is used as-is and is admin-owned — AEI does not create or
//     lock it down (managed=false), so an admin can point runs at a namespace they
//     pre-provisioned with their own policy;
//   - an empty parameter falls back to "default" (managed=false).
//
// managed=true is the signal a provider uses to call EnsureRuntimeNamespace (with
// RunOwner(spec)) before placing the workload.
func Namespace(param string, spec aei.RunSpec) (ns string, managed bool) {
	if strings.Contains(param, appToken) {
		if spec.App == "" {
			return PoolNamespace, true // app-less runs pool into a shared runtime namespace
		}
		return appNamespace(param, spec.AppNamespace, spec.App), true
	}
	if param != "" {
		return param, false // admin-owned literal namespace; AEI does not provision it
	}
	return "default", false
}

// BindsOrigin reports whether Namespace places spec in a namespace owned by its
// origin app, which EnsureRuntimeNamespace accepts only for the origin namespace UID
// the run carries (aei.OriginBinder).
func BindsOrigin(param string, spec aei.RunSpec) bool {
	_, managed := Namespace(param, spec)
	o := RunOwner(spec)
	return managed && !o.Pool && o.Namespace != ""
}

// appNamespace is the managed runtime namespace for origin (originNS, app) under
// template param (see Namespace).
func appNamespace(param, originNS, app string) string {
	token := sanitizeNS(originNS)
	if a := sanitizeNS(app); a != "" {
		if token != "" {
			token += "-"
		}
		token += a
	}
	readable := sanitizeNS(strings.ReplaceAll(param, appToken, token))
	if limit := maxNSLen - 1 - hashSuffixLen; len(readable) > limit {
		readable = strings.Trim(readable[:limit], "-")
	}
	if readable == "" {
		readable = "aei"
	}
	return readable + "-" + ownerHash(param, originNS, app)
}

// ownerHash is the namespace suffix for origin (originNS, app) under template param:
// hashSuffixLen lowercase base32 characters of a SHA-256 over all three values, each
// length-prefixed so no two triples share an input. The template is part of it so
// two different templates (say "{app}-internal" and "{app}-external") never resolve
// to one namespace, even once a long origin fills the readable part of both names.
// Classes with the same template share each app's namespace.
func ownerHash(param, originNS, app string) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%d:%s|%d:%s|%d:%s", len(param), param, len(originNS), originNS, len(app), app))
	enc := base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(sum[:])
	return strings.ToLower(enc[:hashSuffixLen])
}

// sanitizeNS makes s a DNS-1123-label-safe namespace name: lowercased, invalid
// characters collapsed to '-', trimmed, and truncated to 63 characters.
func sanitizeNS(s string) string {
	s = nonDNS.ReplaceAllString(strings.ToLower(s), "-")
	s = strings.Trim(s, "-")
	if len(s) > maxNSLen {
		s = strings.Trim(s[:maxNSLen], "-")
	}
	return s
}

// Owner is who a managed runtime namespace belongs to: one origin app (its
// namespace and name, exactly as dispatched, and the UID that namespace had when the
// run was authorized) or, for app-less runs, the pool.
type Owner struct {
	Pool         bool
	Namespace    string // the origin namespace (RunSpec.AppNamespace); empty for the pool
	App          string // the origin app (RunSpec.App); empty for the pool
	NamespaceUID string // RunSpec.AppNamespaceUID; empty for the pool or no Namespace
}

// RunOwner is the owner of the managed namespace Namespace places spec in.
func RunOwner(spec aei.RunSpec) Owner {
	if spec.App == "" {
		return Owner{Pool: true}
	}
	return Owner{Namespace: spec.AppNamespace, App: spec.App, NamespaceUID: spec.AppNamespaceUID}
}

func (o Owner) String() string {
	if o.Pool {
		return "the app-less run pool"
	}
	return fmt.Sprintf("app %q in namespace %q", o.App, o.Namespace)
}

// The ownership marks EnsureRuntimeNamespace puts on a runtime namespace it creates
// and requires on one that already exists. RuntimeOwnerLabel is OwnerKindApp or
// OwnerKindPool. For an app, the RuntimeOriginNamespace, RuntimeOriginApp and
// RuntimeOriginNamespaceUID ANNOTATIONS hold the exact origin namespace, app, and
// the origin namespace's UID, and decide ownership: a namespace deleted and created
// again under the same name (perhaps for another tenant) has a new UID, so its apps
// are not placed in the runtime namespace of the one before it until an admin
// adopts that runtime namespace for them. Labels of the RuntimeOriginNamespace and
// RuntimeOriginApp keys carry the same values where they are valid label values, so
// a namespace can be found (or selected by a NetworkPolicy) by its owner:
//
//	kubectl get ns -l agents.x-k8s.io/runtime-origin-namespace=gofer,agents.x-k8s.io/runtime-origin-app=gofer
//
// Such a label may be absent, but never contradicts its annotation, and a pool
// namespace has none of the origin keys. Anyone who can label or annotate namespaces
// can mark one for any owner, so keep those rights with cluster admins.
const (
	RuntimeOwnerLabel         = "agents.x-k8s.io/runtime-owner"
	RuntimeOriginNamespace    = "agents.x-k8s.io/runtime-origin-namespace"
	RuntimeOriginApp          = "agents.x-k8s.io/runtime-origin-app"
	RuntimeOriginNamespaceUID = "agents.x-k8s.io/runtime-origin-namespace-uid"
	OwnerKindApp              = "app"
	OwnerKindPool             = "pool"
)

// originKeys are the keys that name an app owner, which a pool namespace must not
// carry as a label or an annotation.
var originKeys = []string{RuntimeOriginNamespace, RuntimeOriginApp, RuntimeOriginNamespaceUID}

// ownershipMarks returns the labels and annotations that mark a namespace as o's.
func ownershipMarks(o Owner) (labels, annotations map[string]string) {
	if o.Pool {
		return map[string]string{RuntimeOwnerLabel: OwnerKindPool}, nil
	}
	labels = map[string]string{RuntimeOwnerLabel: OwnerKindApp}
	annotations = map[string]string{RuntimeOriginNamespace: o.Namespace, RuntimeOriginApp: o.App}
	for k, v := range annotations {
		if len(validation.IsValidLabelValue(v)) == 0 {
			labels[k] = v
		}
	}
	if o.NamespaceUID != "" {
		annotations[RuntimeOriginNamespaceUID] = o.NamespaceUID
	}
	return labels, annotations
}

// RuntimeNamespace is the namespace object EnsureRuntimeNamespace creates for owner
// under name: Pod Security "restricted", managed by AEI, egress left to AEI unless
// egress is EgressAdmin, and owner's marks. An admin can create it ahead of the
// first run.
func RuntimeNamespace(name string, owner Owner, egress EgressMode) *corev1.Namespace {
	ownerLabels, annotations := ownershipMarks(owner)
	labels := map[string]string{"app.kubernetes.io/managed-by": "aei"}
	if egress != EgressAdmin {
		labels[EgressOwnerLabel] = EgressOwnerAEI
	}
	for _, m := range []map[string]string{PodSecurityLabels, ownerLabels} {
		for k, v := range m {
			labels[k] = v
		}
	}
	return &corev1.Namespace{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels, Annotations: annotations},
	}
}

// OwnershipProblem says why the existing namespace ns is not o's, or returns "" if
// it is: the check EnsureRuntimeNamespace makes before placing a run there.
func OwnershipProblem(ns *corev1.Namespace, o Owner) string {
	kind := ns.Labels[RuntimeOwnerLabel]
	switch kind {
	case "":
		return "no AEI runtime owner"
	case OwnerKindPool, OwnerKindApp:
	default:
		return fmt.Sprintf("an unknown %s %q", RuntimeOwnerLabel, kind)
	}
	if kind == OwnerKindPool {
		for _, k := range originKeys {
			_, l := ns.Labels[k]
			_, a := ns.Annotations[k]
			if l || a {
				return fmt.Sprintf("%s=%s but also %s, which names an app", RuntimeOwnerLabel, OwnerKindPool, k)
			}
		}
		if !o.Pool {
			return "owner " + Owner{Pool: true}.String()
		}
		return ""
	}
	gotNS, okNS := ns.Annotations[RuntimeOriginNamespace]
	gotApp, okApp := ns.Annotations[RuntimeOriginApp]
	if !okNS || !okApp {
		return fmt.Sprintf("%s=%s but no %s and %s annotations", RuntimeOwnerLabel, OwnerKindApp, RuntimeOriginNamespace, RuntimeOriginApp)
	}
	for k, want := range map[string]string{RuntimeOriginNamespace: gotNS, RuntimeOriginApp: gotApp} {
		if l, ok := ns.Labels[k]; ok && l != want {
			return fmt.Sprintf("label %s=%q, which contradicts its annotation %q", k, l, want)
		}
	}
	owner := Owner{Namespace: gotNS, App: gotApp}
	if o.Pool || owner.Namespace != o.Namespace || owner.App != o.App {
		return "owner " + owner.String()
	}
	if gotUID := ns.Annotations[RuntimeOriginNamespaceUID]; gotUID != o.NamespaceUID {
		if gotUID == "" {
			return fmt.Sprintf("owner %s but no %s annotation, so it cannot be told apart from a namespace of that name since deleted", owner, RuntimeOriginNamespaceUID)
		}
		return fmt.Sprintf("owner %s as it was before namespace %q was deleted and created again (origin UID %s, now %s)", owner, gotNS, gotUID, o.NamespaceUID)
	}
	return ""
}

// protectedNamespaces never hold runs AEI places, whatever their marks say: the
// cluster's own, the shared default, and AEI's control plane.
var protectedNamespaces = map[string]bool{
	"default":         true,
	"kube-system":     true,
	"kube-public":     true,
	"kube-node-lease": true,
	"aei-system":      true,
}

// managerNamespace is the namespace this process runs in (its in-cluster
// ServiceAccount's), or "" outside a cluster. Read once; a variable so tests can
// set it.
var managerNamespace = sync.OnceValue(func() string {
	b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
})

// protectedNamespace reports whether ns must never hold a managed runtime.
func protectedNamespace(ns string) bool {
	if protectedNamespaces[ns] {
		return true
	}
	m := managerNamespace()
	return m != "" && ns == m
}

// denyIngressPolicy is the default-deny-ingress NetworkPolicy name EnsureRuntime-
// Namespace installs in an AEI-managed runtime namespace.
const denyIngressPolicy = "aei-default-deny-ingress"

// egressPolicy is the NetworkPolicy EnsureRuntimeNamespace installs to keep runtime
// pods off the node's instance metadata endpoint.
const egressPolicy = "aei-runtime-egress"

// EgressOwnerLabel, set to EgressOwnerAEI on a runtime namespace, hands that
// namespace's egress to AEI (see EnsureRuntimeNamespace). AEI sets it on a namespace
// it creates for a class whose runtimeEgress is "aei" (the default); an admin sets
// it to hand AEI an existing one:
//
//	kubectl label namespace <app>-runtime agents.x-k8s.io/runtime-egress=aei
const (
	EgressOwnerLabel = "agents.x-k8s.io/runtime-egress"
	EgressOwnerAEI   = "aei"
)

// EgressMode is a class's choice of who owns egress in a runtime namespace AEI
// creates for it: class parameter "runtimeEgress".
type EgressMode string

const (
	// EgressAEI (the default, also the zero value) labels a new namespace
	// EgressOwnerLabel=EgressOwnerAEI, so AEI keeps RuntimeEgressPolicy there.
	EgressAEI EgressMode = "aei"
	// EgressAdmin leaves a new namespace's egress to the admin: no label, and no
	// egress policy from AEI. For a cluster whose own policies (a cluster-wide
	// allowlist, say) already govern runtime egress, which AEI's would widen.
	EgressAdmin EgressMode = "admin"
)

// ParseEgressMode reads class parameter "runtimeEgress": "aei" (or empty) or "admin".
func ParseEgressMode(v string) (EgressMode, error) {
	switch v = strings.TrimSpace(v); v {
	case "", string(EgressAEI):
		return EgressAEI, nil
	case string(EgressAdmin):
		return EgressAdmin, nil
	}
	return "", fmt.Errorf("parameter runtimeEgress: %q is not aei or admin", v)
}

// egressAttempts bounds the re-reads when another dispatch writes AEI's egress
// policy at the same time.
const egressAttempts = 3

// metadataEndpoints are the cloud instance metadata addresses a runtime pod must not
// reach: from there a pod can obtain the NODE's cloud credentials (on AKS, a token
// for every managed identity on the node, the kubelet's AcrPull identity included).
// 169.254.169.254 is Azure's, AWS's and GCP's IPv4 one; fd00:ec2::254 is AWS's IPv6
// one and fd20:ce::254 GCP's (Azure has none on IPv6).
var metadataEndpoints = struct{ v4, v6 []string }{
	v4: []string{"169.254.169.254/32"},
	v6: []string{"fd00:ec2::254/128", "fd20:ce::254/128"},
}

// PodSecurityLabels are the Pod Security Admission labels on a namespace AEI creates
// for runs: every run pod meets the "restricted" profile (see PodShape), so the
// namespace enforces it, and anything else put there is refused.
var PodSecurityLabels = map[string]string{
	"pod-security.kubernetes.io/enforce": "restricted",
	"pod-security.kubernetes.io/warn":    "restricted",
	"pod-security.kubernetes.io/audit":   "restricted",
}

// EnsureRuntimeNamespace makes ns a usable, isolated runtime namespace:
//   - it creates the namespace if missing, labelled to enforce the Pod Security
//     "restricted" profile (PodSecurityLabels) and, when egress is EgressAEI, to
//     leave its egress to AEI (EgressOwnerLabel);
//   - a default-deny-INGRESS NetworkPolicy, so a runtime pod cannot be connected to
//     by other tenants' workloads;
//   - in a namespace whose egress is AEI's, an EGRESS NetworkPolicy,
//     RuntimeEgressPolicy, that allows everything (every pod in the cluster, and any
//     address outside it) except the cloud instance metadata endpoints. The runtime
//     must reach its app's callback plane and external model/tool APIs, so egress
//     stays open otherwise.
//
// Both policies take effect only on a cluster with a NetworkPolicy engine. Pods are
// allowed by a namespaceSelector rule, not by the ipBlock: some engines (Cilium) apply
// an ipBlock only to addresses outside the cluster, so 0.0.0.0/0 alone would cut a
// runtime off from DNS and every in-cluster service. Endpoints on the host network
// (a node, a hostNetwork pod) are neither, and under such an engine stay unreachable.
//
// Egress is AEI's only in a namespace labelled EgressOwnerLabel=EgressOwnerAEI.
// Allow rules add up, across Kubernetes NetworkPolicies and an engine's own policies
// (a CiliumNetworkPolicy, or a cluster-wide one), so adding RuntimeEgressPolicy
// beside an admin's egress restriction would widen it to almost everything. AEI
// cannot see every engine's policies, so it adds its own only where it has been
// given egress: a namespace it creates for a class whose runtimeEgress is "aei", or
// one an admin labels. An existing namespace without the label (one an older AEI
// created, or an admin's) keeps whatever egress the admin gave it. Where egress is
// AEI's:
//   - another Kubernetes NetworkPolicy that governs egress, whatever pods it selects,
//     is an error, and no run starts there until it is removed or egress is handed
//     back (below);
//   - AEI's policy is kept as RuntimeEgressPolicy says, so a namespace provisioned
//     by an older AEI gets the current metadata endpoints. A policy by that name
//     that AEI did not create is an error.
//
// Handing egress back means removing the label AND AEI's policy, whose allow rules
// would otherwise still apply. Until both are gone, a namespace without the label
// that still has AEI's policy is an error.
//
// The namespace belongs to owner (RunOwner of the run): one origin app, or the pool
// of app-less runs. A namespace AEI creates carries owner's marks (RuntimeOwnerLabel
// and, for an app, the RuntimeOriginNamespace and RuntimeOriginApp annotations, see
// ownershipMarks). An app's origin namespace must still be the one the run was
// authorized in (verifyOrigin). Nothing is placed, and no policy is added, in a
// namespace that:
//   - is protected: default, kube-system, kube-public, kube-node-lease, aei-system,
//     or the namespace AEI's manager runs in;
//   - already exists without owner's marks: unowned (an admin's, or one an older AEI
//     created before namespaces had owners) or another owner's. An admin adopts an
//     existing namespace for an owner by giving it that owner's marks.
//
// AEI creates no ServiceAccount: a run's pod uses the class's serviceAccount (or
// "default") of its own runtime namespace, so each owner's runs have their own.
//
// It is idempotent, and re-reads AEI's policy when another dispatch writes it at the
// same time. An existing namespace is never modified, so a namespace AEI created
// before this change keeps its labels (it still gets the deny-ingress policy if it
// lacks it). Callers invoke it only for AEI-managed namespaces (Namespace returned
// managed=true); an admin-owned literal namespace is never created or modified here.
func EnsureRuntimeNamespace(ctx context.Context, kube kubernetes.Interface, ns string, owner Owner, egress EgressMode) error {
	if ns == "" {
		return fmt.Errorf("ensure runtime namespace: no namespace name")
	}
	if protectedNamespace(ns) {
		return fmt.Errorf("runtime namespace %q is protected: AEI never places runs there", ns)
	}
	if !owner.Pool && owner.App == "" {
		return fmt.Errorf("ensure runtime namespace %q: the run has no owner (no app, and not the pool)", ns)
	}
	if err := verifyOrigin(ctx, kube, owner); err != nil {
		return fmt.Errorf("ensure runtime namespace %q: %w", ns, err)
	}
	managedBy := map[string]string{"app.kubernetes.io/managed-by": "aei"}

	existing, err := kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		existing, err = kube.CoreV1().Namespaces().Create(ctx, RuntimeNamespace(ns, owner, egress), metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			existing, err = kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
		}
	}
	if err != nil {
		return fmt.Errorf("ensure runtime namespace %q: %w", ns, err)
	}
	if problem := OwnershipProblem(existing, owner); problem != "" {
		return errNotOwned(ns, problem, owner)
	}

	policies := kube.NetworkingV1().NetworkPolicies(ns)
	if _, err := policies.Get(ctx, denyIngressPolicy, metav1.GetOptions{}); apierrors.IsNotFound(err) {
		np := &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: denyIngressPolicy, Namespace: ns, Labels: managedBy},
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{},                                    // all pods in the namespace
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}, // no Ingress rules → deny all ingress
			},
		}
		if _, err := policies.Create(ctx, np, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("ensure %s in %q: %w", denyIngressPolicy, ns, err)
		}
	} else if err != nil {
		return fmt.Errorf("ensure %s in %q: %w", denyIngressPolicy, ns, err)
	}

	if existing.Labels[EgressOwnerLabel] != EgressOwnerAEI {
		// Egress is the admin's, unless AEI's policy is still there: its allow rules
		// apply with or without the label.
		ours, err := policies.Get(ctx, egressPolicy, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			return nil
		case err != nil:
			return fmt.Errorf("check for %s in %q: %w", egressPolicy, ns, err)
		case !createdByAEI(ours):
			return nil // the admin's own policy, by the same name
		}
		return fmt.Errorf("runtime namespace %q does not leave egress to AEI (no %s=%s label), but AEI's NetworkPolicy %s is still there and its allow rules still apply: once your own egress policy is in place, delete it (kubectl -n %s delete networkpolicy %s), or label the namespace to hand egress back to AEI",
			ns, EgressOwnerLabel, EgressOwnerAEI, egressPolicy, ns, egressPolicy)
	}

	list, err := policies.List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("ensure %s in %q: %w%s", egressPolicy, ns, err, rbacHint(err))
	}
	others := []string{}
	for _, np := range list.Items {
		if np.Name != egressPolicy && governsEgress(np) {
			others = append(others, np.Name)
		}
	}
	if len(others) > 0 {
		return fmt.Errorf("runtime namespace %q leaves egress to AEI (%s=%s), but NetworkPolicy %s also governs egress there; allow rules add up, so %s would widen it: delete it, or take egress back by removing both the label and %s",
			ns, EgressOwnerLabel, EgressOwnerAEI, strings.Join(others, ", "), egressPolicy, egressPolicy)
	}
	return ensureEgressPolicy(ctx, kube, ns)
}

// verifyOrigin checks that owner's origin namespace is the one its run was
// authorized in: it exists and still has the UID the control plane read then
// (owner.NamespaceUID). A run queued while its namespace was deleted and created
// again would otherwise be placed as the new namespace's. The pool, and an owner
// with no origin namespace (a direct Plane caller's run), have nothing to check.
func verifyOrigin(ctx context.Context, kube kubernetes.Interface, owner Owner) error {
	if owner.Pool || owner.Namespace == "" {
		return nil
	}
	if owner.NamespaceUID == "" {
		return fmt.Errorf("the run carries no UID for its origin namespace %q, read when it was authorized (the controller needs get on namespaces, in controller/config/rbac/role.yaml), so AEI cannot tell that namespace from a later one of the same name", owner.Namespace)
	}
	origin, err := kube.CoreV1().Namespaces().Get(ctx, owner.Namespace, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read origin namespace %q: %w", owner.Namespace, err)
	}
	if string(origin.UID) != owner.NamespaceUID {
		return fmt.Errorf("origin namespace %q was deleted and created again after this run was authorized (UID %s then, %s now)", owner.Namespace, owner.NamespaceUID, origin.UID)
	}
	return nil
}

// errNotOwned is the error for an existing namespace that is not owner's (problem
// says why). It says how an admin who has checked the namespace, and drained any
// earlier owner's runs, adopts it.
func errNotOwned(ns, problem string, owner Owner) error {
	return fmt.Errorf("runtime namespace %q already exists with %s, so AEI will not place runs of %s there. Delete it only if nothing in it is still needed; adopt it only if it holds nothing another tenant put there and no earlier owner's runs are still queued or running (%s)",
		ns, problem, owner, adoptCommand(ns, owner))
}

// adoptCommand is the kubectl command that gives ns owner's marks, and drops any
// other owner's.
func adoptCommand(ns string, owner Owner) string {
	labels, annotations := ownershipMarks(owner)
	setL, setA := []string{}, []string{}
	for _, k := range append([]string{RuntimeOwnerLabel}, originKeys...) {
		if v, ok := labels[k]; ok {
			setL = append(setL, k+"="+v)
		} else {
			setL = append(setL, k+"-")
		}
	}
	for _, k := range originKeys {
		if v, ok := annotations[k]; ok {
			setA = append(setA, k+"="+v)
		} else {
			setA = append(setA, k+"-")
		}
	}
	return fmt.Sprintf("kubectl label --overwrite ns %s %s && kubectl annotate --overwrite ns %s %s",
		ns, strings.Join(setL, " "), ns, strings.Join(setA, " "))
}

// ensureEgressPolicy makes AEI's egress policy in ns match RuntimeEgressPolicy. A
// write that loses to another dispatch's (AlreadyExists on create, Conflict on
// update) re-reads the policy and checks it again, up to egressAttempts times.
//
// Kubernetes cannot make a create conditional on another object, so an admin can
// hand egress back (remove the label, delete AEI's policy) between EnsureRuntime-
// Namespace's ownership check and the create here. To keep that dispatch from
// putting AEI's policy back, ownership is checked again just before each create,
// and once more after it. Only a successful read showing the label gone rolls the
// create back: the policy just created is deleted, preconditioned on its UID and
// resourceVersion so a newer edit is never removed, and the dispatch fails. A read
// that fails (after egressAttempts tries) fails the dispatch but deletes nothing:
// AEI may still own egress, and another run may already rely on the policy. That
// leaves a window of one API call in which the policy exists after a handback; the
// README asks admins to pause runs while handing egress back.
func ensureEgressPolicy(ctx context.Context, kube kubernetes.Interface, ns string) error {
	policies := kube.NetworkingV1().NetworkPolicies(ns)
	want := RuntimeEgressPolicy(ns)
	for attempt := 0; attempt < egressAttempts; attempt++ {
		ours, err := policies.Get(ctx, egressPolicy, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			if owned, err := egressOwnedByAEI(ctx, kube, ns); err != nil {
				return err
			} else if !owned {
				return errEgressWithdrawn(ns)
			}
			created, err := policies.Create(ctx, want, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				continue // another dispatch created it: check what it wrote
			} else if err != nil {
				return fmt.Errorf("ensure %s in %q: %w", egressPolicy, ns, err)
			}
			owned, err := egressOwnedByAEI(ctx, kube, ns)
			if err != nil {
				return fmt.Errorf("%w (AEI's %s was created and is left in place)", err, egressPolicy)
			}
			if !owned {
				uid, rv := created.UID, created.ResourceVersion
				pre := metav1.Preconditions{UID: &uid, ResourceVersion: &rv}
				if derr := policies.Delete(ctx, egressPolicy, metav1.DeleteOptions{Preconditions: &pre}); derr != nil && !apierrors.IsNotFound(derr) && !apierrors.IsConflict(derr) {
					return fmt.Errorf("%w; and removing the %s this dispatch had just created failed, so delete it yourself (kubectl -n %s delete networkpolicy %s): %v%s", errEgressWithdrawn(ns), egressPolicy, ns, egressPolicy, derr, rbacHint(derr))
				}
				return errEgressWithdrawn(ns)
			}
			return nil
		case err != nil:
			return fmt.Errorf("ensure %s in %q: %w", egressPolicy, ns, err)
		case !createdByAEI(ours):
			return fmt.Errorf("runtime namespace %q has a NetworkPolicy named %s that AEI did not create (no app.kubernetes.io/managed-by=aei label): delete or rename it", ns, egressPolicy)
		case equality.Semantic.DeepEqual(ours.Spec, want.Spec):
			return nil
		}
		ours.Spec = want.Spec
		if _, err := policies.Update(ctx, ours, metav1.UpdateOptions{}); apierrors.IsConflict(err) {
			continue // another dispatch updated it first: check what it wrote
		} else if err != nil {
			return fmt.Errorf("update %s in %q to the current metadata endpoints: %w%s", egressPolicy, ns, err, rbacHint(err))
		}
		return nil
	}
	return fmt.Errorf("ensure %s in %q: it changed under each of %d attempts; retry", egressPolicy, ns, egressAttempts)
}

// egressOwnedByAEI re-reads ns and reports whether its egress is still AEI's. A
// failed read is retried, up to egressAttempts tries, and then returned as an error:
// it says nothing about ownership.
func egressOwnedByAEI(ctx context.Context, kube kubernetes.Interface, ns string) (bool, error) {
	var err error
	for attempt := 0; attempt < egressAttempts; attempt++ {
		var cur *corev1.Namespace
		if cur, err = kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{}); err == nil {
			return cur.Labels[EgressOwnerLabel] == EgressOwnerAEI, nil
		}
		if ctx.Err() != nil {
			break
		}
	}
	return false, fmt.Errorf("re-check egress owner of %q: %w", ns, err)
}

// errEgressWithdrawn is the error for a dispatch during which an admin took the
// namespace's egress back.
func errEgressWithdrawn(ns string) error {
	return fmt.Errorf("runtime namespace %q stopped leaving egress to AEI (%s=%s removed) during this dispatch, so AEI did not install %s; retry the run", ns, EgressOwnerLabel, EgressOwnerAEI, egressPolicy)
}

// createdByAEI reports whether AEI created np (its managed-by label).
func createdByAEI(np *networkingv1.NetworkPolicy) bool {
	return np.Labels["app.kubernetes.io/managed-by"] == "aei"
}

// rbacHint points a Forbidden error at the RBAC the egress policy needs.
func rbacHint(err error) string {
	if apierrors.IsForbidden(err) {
		return " (re-apply controller/config/rbac/agent-sandbox.yaml)"
	}
	return ""
}

// governsEgress reports whether np restricts egress for the pods it selects. The API
// server sets policyTypes on every stored policy; a policy without them restricts
// egress only if it has egress rules.
func governsEgress(np networkingv1.NetworkPolicy) bool {
	if len(np.Spec.PolicyTypes) == 0 {
		return len(np.Spec.Egress) > 0
	}
	for _, t := range np.Spec.PolicyTypes {
		if t == networkingv1.PolicyTypeEgress {
			return true
		}
	}
	return false
}

// RuntimeEgressPolicy is the egress NetworkPolicy for a runtime namespace (see
// EnsureRuntimeNamespace): any pod in the cluster, and any address outside it but
// the instance metadata endpoints.
func RuntimeEgressPolicy(ns string) *networkingv1.NetworkPolicy {
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: egressPolicy, Namespace: ns, Labels: map[string]string{"app.kubernetes.io/managed-by": "aei"}},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{
				{To: []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{}}}},
				{To: []networkingv1.NetworkPolicyPeer{
					{IPBlock: &networkingv1.IPBlock{CIDR: "0.0.0.0/0", Except: metadataEndpoints.v4}},
					{IPBlock: &networkingv1.IPBlock{CIDR: "::/0", Except: metadataEndpoints.v6}},
				}},
			},
		},
	}
}
