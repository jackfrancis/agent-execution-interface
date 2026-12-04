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
// it creates; an admin sets it to hand AEI an existing one:
//
//	kubectl label namespace <app>-runtime agents.x-k8s.io/runtime-egress=aei
const (
	EgressOwnerLabel = "agents.x-k8s.io/runtime-egress"
	EgressOwnerAEI   = "aei"
)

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
//     "restricted" profile (PodSecurityLabels) and to leave its egress to AEI
//     (EgressOwnerLabel);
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
// (a CiliumNetworkPolicy, say), so adding RuntimeEgressPolicy beside an admin's
// egress restriction would widen it to almost everything; AEI cannot see every
// engine's policies, so it adds its own only where it has been given egress. A
// namespace AEI creates has the label. An existing one without it (one an older AEI
// created, or an admin) keeps whatever egress the admin gave it, until the admin
// labels it. Where egress is AEI's:
//   - another Kubernetes NetworkPolicy that governs egress, whatever pods it selects,
//     is an error, and no run starts there until it or the label is removed;
//   - AEI's policy is kept as RuntimeEgressPolicy says, so a namespace provisioned
//     by an older AEI gets the current metadata endpoints. A policy by that name
//     that AEI did not create is an error.
//
// It is idempotent. An existing namespace is never modified, so a namespace AEI
// created before this change keeps its labels (it still gets the deny-ingress policy
// if it lacks it). Callers invoke it only for AEI-managed namespaces (Namespace
// returned managed=true); an admin-owned literal namespace is never created or
// modified here.
func EnsureRuntimeNamespace(ctx context.Context, kube kubernetes.Interface, ns string) error {
	if ns == "" || ns == "default" {
		return nil
	}
	managedBy := map[string]string{"app.kubernetes.io/managed-by": "aei"}

	existing, err := kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		labels := map[string]string{EgressOwnerLabel: EgressOwnerAEI}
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
		return nil // egress is the admin's
	}
	list, err := policies.List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("ensure %s in %q: %w%s", egressPolicy, ns, err, rbacHint(err))
	}
	var ours *networkingv1.NetworkPolicy
	others := []string{}
	for i, np := range list.Items {
		switch {
		case np.Name == egressPolicy:
			ours = &list.Items[i]
		case governsEgress(np):
			others = append(others, np.Name)
		}
	}
	if len(others) > 0 {
		return fmt.Errorf("runtime namespace %q leaves egress to AEI (%s=%s), but NetworkPolicy %s also governs egress there; allow rules add up, so %s would widen it: delete it, or remove the label and keep the metadata endpoints out yourself",
			ns, EgressOwnerLabel, EgressOwnerAEI, strings.Join(others, ", "), egressPolicy)
	}
	want := RuntimeEgressPolicy(ns)
	switch {
	case ours == nil:
		if _, err := policies.Create(ctx, want, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("ensure %s in %q: %w", egressPolicy, ns, err)
		}
	case ours.Labels["app.kubernetes.io/managed-by"] != "aei":
		return fmt.Errorf("runtime namespace %q has a NetworkPolicy named %s that AEI did not create (no app.kubernetes.io/managed-by=aei label): delete or rename it", ns, egressPolicy)
	case !equality.Semantic.DeepEqual(ours.Spec, want.Spec):
		ours.Spec = want.Spec
		if _, err := policies.Update(ctx, ours, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("update %s in %q to the current metadata endpoints: %w%s", egressPolicy, ns, err, rbacHint(err))
		}
	}
	return nil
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
