package runtimespec

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// appToken is the placeholder a namespace parameter uses to opt into per-app
// placement: a class whose namespace is e.g. "{app}-runtime" lands each app's runs
// in its own "<app>-runtime" namespace, keeping the untrusted runtime out of the
// app's control-plane namespace (where its secrets and web tier live).
const appToken = "{app}"

// Namespace resolves the AgentProviderClass namespace parameter for one run — the
// admin's placement policy. It returns the target namespace and whether AEI owns
// (provisions) it:
//
//   - a value containing the {app} token is expanded to the run's origin app, so
//     each app gets its own runtime namespace (managed=true); an app-less run (the
//     declarative AgentRun path) pools into a shared "aei-runtime" (managed=true);
//   - a non-empty literal is used as-is and is admin-owned — AEI does not create or
//     lock it down (managed=false), so an admin can point runs at a namespace they
//     pre-provisioned with their own policy;
//   - an empty parameter falls back to "default" (managed=false).
//
// managed=true is the signal a provider uses to call EnsureRuntimeNamespace before
// placing the workload.
func Namespace(param string, spec aei.RunSpec) (ns string, managed bool) {
	if strings.Contains(param, appToken) {
		app := sanitizeNS(spec.App)
		if app == "" {
			return "aei-runtime", true // app-less runs pool into a shared runtime namespace
		}
		return sanitizeNS(strings.ReplaceAll(param, appToken, app)), true
	}
	if param != "" {
		return param, false // admin-owned literal namespace; AEI does not provision it
	}
	return "default", false
}

// sanitizeNS makes s a DNS-1123-label-safe namespace name: lowercased, invalid
// characters collapsed to '-', trimmed, and truncated to 63 characters.
func sanitizeNS(s string) string {
	s = nonDNS.ReplaceAllString(strings.ToLower(s), "-")
	s = strings.Trim(s, "-")
	if len(s) > 63 {
		s = strings.Trim(s[:63], "-")
	}
	return s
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
// It is idempotent, and re-reads AEI's policy when another dispatch writes it at the
// same time. An existing namespace is never modified, so a namespace AEI created
// before this change keeps its labels (it still gets the deny-ingress policy if it
// lacks it). Callers invoke it only for AEI-managed namespaces (Namespace returned
// managed=true); an admin-owned literal namespace is never created or modified here.
func EnsureRuntimeNamespace(ctx context.Context, kube kubernetes.Interface, ns string, egress EgressMode) error {
	if ns == "" || ns == "default" {
		return nil
	}
	managedBy := map[string]string{"app.kubernetes.io/managed-by": "aei"}

	existing, err := kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		labels := map[string]string{}
		if egress != EgressAdmin {
			labels[EgressOwnerLabel] = EgressOwnerAEI
		}
		for k, v := range managedBy {
			labels[k] = v
		}
		for k, v := range PodSecurityLabels {
			labels[k] = v
		}
		existing, err = kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: labels}}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			existing, err = kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
		}
	}
	if err != nil {
		return fmt.Errorf("ensure runtime namespace %q: %w", ns, err)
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
