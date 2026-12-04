package runtimespec

import (
	"context"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestNamespaceResolution covers the admin placement policy the class parameter
// expresses: a per-app template, its app-less pool, admin-owned literals, and the
// empty fallback — plus which of those AEI itself provisions (managed).
func TestNamespaceResolution(t *testing.T) {
	for _, tc := range []struct {
		name        string
		param       string
		app         string
		wantNS      string
		wantManaged bool
	}{
		{"per-app template", "{app}-runtime", "gofer", "gofer-runtime", true},
		{"per-app pools app-less runs", "{app}-runtime", "", "aei-runtime", true},
		{"per-app sanitizes the app", "{app}-runtime", "Gofer_App", "gofer-app-runtime", true},
		{"literal is admin-owned", "team-a", "gofer", "team-a", false},
		{"empty falls back to default", "", "gofer", "default", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns, managed := Namespace(tc.param, aei.RunSpec{App: tc.app})
			if ns != tc.wantNS || managed != tc.wantManaged {
				t.Fatalf("Namespace(%q, app=%q) = (%q, %v), want (%q, %v)",
					tc.param, tc.app, ns, managed, tc.wantNS, tc.wantManaged)
			}
		})
	}
}

// TestEnsureRuntimeNamespace verifies a managed namespace is created enforcing Pod
// Security "restricted", with a default-deny-ingress NetworkPolicy and an egress
// policy that only blocks the metadata endpoints, and that it is idempotent.
func TestEnsureRuntimeNamespace(t *testing.T) {
	kube := fake.NewSimpleClientset()
	ctx := context.Background()
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime"); err != nil {
		t.Fatalf("first ensure: %v", err)
	}
	ns, err := kube.CoreV1().Namespaces().Get(ctx, "gofer-runtime", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("namespace not created: %v", err)
	}
	for k, v := range map[string]string{
		"app.kubernetes.io/managed-by":       "aei",
		EgressOwnerLabel:                     EgressOwnerAEI,
		"pod-security.kubernetes.io/enforce": "restricted",
		"pod-security.kubernetes.io/warn":    "restricted",
		"pod-security.kubernetes.io/audit":   "restricted",
	} {
		if ns.Labels[k] != v {
			t.Errorf("namespace label %s = %q, want %q", k, ns.Labels[k], v)
		}
	}
	eg, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("egress policy not created: %v", err)
	}
	if !reflect.DeepEqual(eg.Spec, RuntimeEgressPolicy("gofer-runtime").Spec) {
		t.Errorf("egress policy spec = %+v", eg.Spec)
	}
	allPods, v4Blocked, v6Blocked := false, false, false
	for _, r := range eg.Spec.Egress {
		for _, p := range r.To {
			if p.NamespaceSelector != nil && len(p.NamespaceSelector.MatchLabels) == 0 && len(p.NamespaceSelector.MatchExpressions) == 0 && p.PodSelector == nil {
				allPods = true
			}
			if p.IPBlock != nil && p.IPBlock.CIDR == "0.0.0.0/0" && reflect.DeepEqual(p.IPBlock.Except, []string{"169.254.169.254/32"}) {
				v4Blocked = true
			}
			// AWS's and GCP's IPv6 metadata endpoints.
			if p.IPBlock != nil && p.IPBlock.CIDR == "::/0" && reflect.DeepEqual(p.IPBlock.Except, []string{"fd00:ec2::254/128", "fd20:ce::254/128"}) {
				v6Blocked = true
			}
		}
	}
	if !allPods || !v4Blocked || !v6Blocked {
		t.Errorf("egress policy must allow every pod in its own rule and block only the metadata endpoints outside the cluster: %+v", eg.Spec.Egress)
	}
	np, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, denyIngressPolicy, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("networkpolicy not created: %v", err)
	}
	if len(np.Spec.Ingress) != 0 {
		t.Errorf("want no ingress rules (deny all), got %d", len(np.Spec.Ingress))
	}
	if len(np.Spec.PolicyTypes) != 1 || np.Spec.PolicyTypes[0] != networkingv1.PolicyTypeIngress {
		t.Errorf("want policyTypes=[Ingress] (egress open), got %v", np.Spec.PolicyTypes)
	}
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime"); err != nil {
		t.Fatalf("second ensure is not idempotent: %v", err)
	}
}

// adminEgress is a policy an admin put in a runtime namespace that restricts egress
// for the pods it selects (only monitoring pods here, to DNS).
func adminEgress(ns string) *networkingv1.NetworkPolicy {
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "monitoring-dns-only", Namespace: ns},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "monitoring"}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"kubernetes.io/metadata.name": "kube-system"},
				}}},
			}},
		},
	}
}

func namespaceObj(name string, labels map[string]string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
}

var egressOwned = map[string]string{EgressOwnerLabel: EgressOwnerAEI}

// TestEnsureRuntimeNamespaceUnlabelledLeavesEgress: an existing namespace AEI was not
// given egress in (one an older AEI made, or an admin's) gets the deny-ingress policy
// but no egress policy, since AEI cannot see every engine's policies there and its
// own could widen them. Its labels are not touched.
func TestEnsureRuntimeNamespaceUnlabelledLeavesEgress(t *testing.T) {
	ctx := context.Background()
	kube := fake.NewSimpleClientset(namespaceObj("gofer-runtime", map[string]string{"app.kubernetes.io/managed-by": "aei"}))
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime"); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{}); err == nil {
		t.Errorf("%s added to a namespace whose egress is not AEI's", egressPolicy)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, denyIngressPolicy, metav1.GetOptions{}); err != nil {
		t.Errorf("deny-ingress policy not created: %v", err)
	}
	ns, _ := kube.CoreV1().Namespaces().Get(ctx, "gofer-runtime", metav1.GetOptions{})
	if len(ns.Labels) != 1 {
		t.Errorf("existing namespace's labels changed: %v", ns.Labels)
	}
}

// TestEnsureRuntimeNamespaceOptIn: an admin's label hands an existing namespace's
// egress to AEI, and a policy that only governs ingress is no conflict.
func TestEnsureRuntimeNamespaceOptIn(t *testing.T) {
	ctx := context.Background()
	ingressOnly := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "ingress-only", Namespace: "gofer-runtime"},
		Spec:       networkingv1.NetworkPolicySpec{PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}},
	}
	kube := fake.NewSimpleClientset(namespaceObj("gofer-runtime", egressOwned), ingressOnly)
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime"); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{}); err != nil {
		t.Errorf("%s not created in a namespace labelled to AEI: %v", egressPolicy, err)
	}
}

// TestEnsureRuntimeNamespaceEgressConflict: where egress is AEI's, any other policy
// that governs egress fails dispatch, even one that selects only some pods (which
// would leave the run pods unrestricted if AEI stood aside), and whether or not AEI's
// policy is there yet.
func TestEnsureRuntimeNamespaceEgressConflict(t *testing.T) {
	ctx := context.Background()
	kube := fake.NewSimpleClientset(namespaceObj("gofer-runtime", egressOwned), adminEgress("gofer-runtime"))
	err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime")
	if err == nil || !strings.Contains(err.Error(), "monitoring-dns-only") {
		t.Fatalf("ensure beside an admin egress policy = %v, want an error naming it", err)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{}); err == nil {
		t.Errorf("%s was added beside the admin's egress policy", egressPolicy)
	}

	// Added after AEI's.
	kube = fake.NewSimpleClientset()
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime"); err != nil {
		t.Fatalf("first ensure: %v", err)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Create(ctx, adminEgress("gofer-runtime"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime"); err == nil || !strings.Contains(err.Error(), "monitoring-dns-only") {
		t.Fatalf("ensure with both egress policies = %v, want an error naming the admin's", err)
	}
}

// TestEnsureRuntimeNamespaceUpdatesStalePolicy: AEI's own policy from an older AEI
// (without GCP's IPv6 endpoint) is brought up to date; a policy by that name that
// AEI did not create is an error, not overwritten.
func TestEnsureRuntimeNamespaceUpdatesStalePolicy(t *testing.T) {
	ctx := context.Background()
	stale := RuntimeEgressPolicy("gofer-runtime")
	stale.Spec.Egress[1].To[1].IPBlock.Except = []string{"fd00:ec2::254/128"}
	kube := fake.NewSimpleClientset(namespaceObj("gofer-runtime", egressOwned), stale)
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime"); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	got, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Spec, RuntimeEgressPolicy("gofer-runtime").Spec) {
		t.Errorf("stale policy not updated: %+v", got.Spec.Egress)
	}

	foreign := RuntimeEgressPolicy("gofer-runtime")
	foreign.Labels = nil
	foreign.Spec.Egress = foreign.Spec.Egress[:1]
	kube = fake.NewSimpleClientset(namespaceObj("gofer-runtime", egressOwned), foreign)
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime"); err == nil || !strings.Contains(err.Error(), "did not create") {
		t.Fatalf("ensure with a foreign %s = %v, want an error", egressPolicy, err)
	}
	got, _ = kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{})
	if len(got.Spec.Egress) != 1 {
		t.Error("a policy AEI did not create was overwritten")
	}
}
