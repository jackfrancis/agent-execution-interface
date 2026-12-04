package runtimespec

import (
	"context"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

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
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err != nil {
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
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err != nil {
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
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err != nil {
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
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err != nil {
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
	err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI)
	if err == nil || !strings.Contains(err.Error(), "monitoring-dns-only") {
		t.Fatalf("ensure beside an admin egress policy = %v, want an error naming it", err)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{}); err == nil {
		t.Errorf("%s was added beside the admin's egress policy", egressPolicy)
	}

	// Added after AEI's.
	kube = fake.NewSimpleClientset()
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err != nil {
		t.Fatalf("first ensure: %v", err)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Create(ctx, adminEgress("gofer-runtime"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err == nil || !strings.Contains(err.Error(), "monitoring-dns-only") {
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
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err != nil {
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
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err == nil || !strings.Contains(err.Error(), "did not create") {
		t.Fatalf("ensure with a foreign %s = %v, want an error", egressPolicy, err)
	}
	got, _ = kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{})
	if len(got.Spec.Egress) != 1 {
		t.Error("a policy AEI did not create was overwritten")
	}
}

// TestEnsureRuntimeNamespaceAdminEgress: a class with runtimeEgress "admin" gets new
// namespaces without the label and without AEI's egress policy, so a cluster-wide
// allowlist AEI cannot see is not widened from the first run.
func TestEnsureRuntimeNamespaceAdminEgress(t *testing.T) {
	ctx := context.Background()
	kube := fake.NewSimpleClientset()
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAdmin); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	ns, _ := kube.CoreV1().Namespaces().Get(ctx, "gofer-runtime", metav1.GetOptions{})
	if _, ok := ns.Labels[EgressOwnerLabel]; ok {
		t.Errorf("namespace labelled %s under runtimeEgress admin", EgressOwnerLabel)
	}
	if ns.Labels["pod-security.kubernetes.io/enforce"] != "restricted" {
		t.Errorf("namespace does not enforce restricted: %v", ns.Labels)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{}); err == nil {
		t.Errorf("%s created under runtimeEgress admin", egressPolicy)
	}
}

func TestParseEgressMode(t *testing.T) {
	for in, want := range map[string]EgressMode{"": EgressAEI, "aei": EgressAEI, " admin ": EgressAdmin} {
		if got, err := ParseEgressMode(in); err != nil || got != want {
			t.Errorf("ParseEgressMode(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := ParseEgressMode("cilium"); err == nil || !strings.Contains(err.Error(), "runtimeEgress") {
		t.Errorf("ParseEgressMode(cilium) err = %v", err)
	}
}

// TestEnsureRuntimeNamespaceEgressHandback: removing the label does not hand egress
// back while AEI's policy (whose allow rules still apply) is there: dispatch fails
// until it is deleted. A same-named policy AEI did not create is the admin's.
func TestEnsureRuntimeNamespaceEgressHandback(t *testing.T) {
	ctx := context.Background()
	kube := fake.NewSimpleClientset()
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err != nil {
		t.Fatalf("first ensure: %v", err)
	}
	// The admin installs a broker-only policy and removes the label, as the conflict
	// error says, but leaves AEI's policy.
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Create(ctx, adminEgress("gofer-runtime"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	ns, _ := kube.CoreV1().Namespaces().Get(ctx, "gofer-runtime", metav1.GetOptions{})
	delete(ns.Labels, EgressOwnerLabel)
	if _, err := kube.CoreV1().Namespaces().Update(ctx, ns, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI)
	if err == nil || !strings.Contains(err.Error(), "delete networkpolicy "+egressPolicy) {
		t.Fatalf("ensure with AEI's policy left behind = %v, want an error saying to delete it", err)
	}
	if err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Delete(ctx, egressPolicy, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err != nil {
		t.Fatalf("ensure after the handback: %v", err)
	}

	own := RuntimeEgressPolicy("gofer-runtime")
	own.Labels = nil
	kube = fake.NewSimpleClientset(namespaceObj("gofer-runtime", nil), own)
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err != nil {
		t.Errorf("an admin's same-named policy in an admin namespace: %v", err)
	}
}

var npResource = schema.GroupResource{Group: "networking.k8s.io", Resource: "networkpolicies"}

// TestEnsureRuntimeNamespaceConcurrentCreate: when another dispatch creates the
// policy first, it is read back and checked, not taken on trust.
func TestEnsureRuntimeNamespaceConcurrentCreate(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		winner  func() *networkingv1.NetworkPolicy
		wantErr string
	}{
		{"stale winner is updated", func() *networkingv1.NetworkPolicy {
			np := RuntimeEgressPolicy("gofer-runtime")
			np.Spec.Egress[1].To[1].IPBlock.Except = []string{"fd00:ec2::254/128"}
			return np
		}, ""},
		{"foreign winner is an error", func() *networkingv1.NetworkPolicy {
			np := RuntimeEgressPolicy("gofer-runtime")
			np.Labels = nil
			return np
		}, "did not create"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube := fake.NewSimpleClientset(namespaceObj("gofer-runtime", egressOwned))
			raced := false
			kube.PrependReactor("create", "networkpolicies", func(a k8stesting.Action) (bool, runtime.Object, error) {
				np := a.(k8stesting.CreateAction).GetObject().(*networkingv1.NetworkPolicy)
				if np.Name != egressPolicy || raced {
					return false, nil, nil
				}
				raced = true
				if err := kube.Tracker().Add(tc.winner()); err != nil {
					t.Fatal(err)
				}
				return true, nil, apierrors.NewAlreadyExists(npResource, egressPolicy)
			})
			err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ensure: %v", err)
			}
			got, _ := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{})
			if !reflect.DeepEqual(got.Spec, RuntimeEgressPolicy("gofer-runtime").Spec) {
				t.Errorf("winner's stale policy not updated: %+v", got.Spec.Egress)
			}
		})
	}
}

// TestEnsureRuntimeNamespaceConcurrentUpdate: two dispatches repairing the same
// stale policy: the one whose update conflicts re-reads, finds it correct, and
// succeeds. One that conflicts on every attempt gives up with an error.
func TestEnsureRuntimeNamespaceConcurrentUpdate(t *testing.T) {
	ctx := context.Background()
	stale := RuntimeEgressPolicy("gofer-runtime")
	stale.Spec.Egress[1].To[1].IPBlock.Except = []string{"fd00:ec2::254/128"}

	kube := fake.NewSimpleClientset(namespaceObj("gofer-runtime", egressOwned), stale.DeepCopy())
	conflicts := 0
	kube.PrependReactor("update", "networkpolicies", func(a k8stesting.Action) (bool, runtime.Object, error) {
		conflicts++
		// The other dispatch's update lands first.
		if err := kube.Tracker().Update(schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "networkpolicies"},
			RuntimeEgressPolicy("gofer-runtime"), "gofer-runtime"); err != nil {
			t.Fatal(err)
		}
		return true, nil, apierrors.NewConflict(npResource, egressPolicy, nil)
	})
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err != nil {
		t.Fatalf("ensure after losing the update: %v", err)
	}
	if conflicts != 1 {
		t.Errorf("updates tried = %d, want 1 (then a re-read finds it current)", conflicts)
	}

	kube = fake.NewSimpleClientset(namespaceObj("gofer-runtime", egressOwned), stale.DeepCopy())
	kube.PrependReactor("update", "networkpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(npResource, egressPolicy, nil)
	})
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err == nil || !strings.Contains(err.Error(), "retry") {
		t.Fatalf("ensure conflicting every time = %v, want a bounded failure", err)
	}
}

// dropEgressLabel removes the egress label from ns behind EnsureRuntimeNamespace's
// back, as an admin handing egress back mid-dispatch would.
func dropEgressLabel(t *testing.T, kube *fake.Clientset, ns string) {
	t.Helper()
	obj, err := kube.Tracker().Get(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, "", ns)
	if err != nil {
		t.Fatal(err)
	}
	cur := obj.(*corev1.Namespace).DeepCopy()
	delete(cur.Labels, EgressOwnerLabel)
	if err := kube.Tracker().Update(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, cur, ""); err != nil {
		t.Fatal(err)
	}
}

// TestEnsureRuntimeNamespaceHandbackMidDispatch: an admin handing egress back while a
// dispatch is between its ownership check and its create does not get AEI's policy
// put back: the dispatch re-checks just before creating, and again after (deleting
// what it just created if ownership went in between).
func TestEnsureRuntimeNamespaceHandbackMidDispatch(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		// hook installs a reactor that drops the label at one point in the dispatch.
		hook func(t *testing.T, kube *fake.Clientset)
	}{
		{"after the check, before the create", func(t *testing.T, kube *fake.Clientset) {
			kube.PrependReactor("list", "networkpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
				dropEgressLabel(t, kube, "gofer-runtime")
				return false, nil, nil
			})
		}},
		{"during the create", func(t *testing.T, kube *fake.Clientset) {
			kube.PrependReactor("create", "networkpolicies", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.CreateAction).GetObject().(*networkingv1.NetworkPolicy).Name == egressPolicy {
					dropEgressLabel(t, kube, "gofer-runtime")
				}
				return false, nil, nil // the create itself goes through
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube := fake.NewSimpleClientset(namespaceObj("gofer-runtime", egressOwned))
			tc.hook(t, kube)
			err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI)
			if err == nil || !strings.Contains(err.Error(), "stopped leaving egress to AEI") {
				t.Fatalf("ensure = %v, want the dispatch to fail on the withdrawn label", err)
			}
			if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Errorf("%s exists after the handback (err %v)", egressPolicy, err)
			}
			// The next dispatch sees an admin-owned namespace with nothing of AEI's.
			if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err != nil {
				t.Errorf("next dispatch: %v", err)
			}
		})
	}
}

// TestEnsureRuntimeNamespaceRecheckReadFails: a failed read of the namespace after
// the create says nothing about ownership, so the policy stays (another run may rely
// on it). Every try failing fails the dispatch; one failure is retried.
func TestEnsureRuntimeNamespaceRecheckReadFails(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		failures int // namespace reads that fail after the policy is created
		wantErr  bool
	}{
		{"every try fails", egressAttempts, true},
		{"one transient failure", 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube := fake.NewSimpleClientset(namespaceObj("gofer-runtime", egressOwned))
			created, failed := false, 0
			kube.PrependReactor("create", "networkpolicies", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.CreateAction).GetObject().(*networkingv1.NetworkPolicy).Name == egressPolicy {
					created = true
				}
				return false, nil, nil
			})
			kube.PrependReactor("get", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
				if created && failed < tc.failures {
					failed++
					return true, nil, apierrors.NewServiceUnavailable("etcd is busy")
				}
				return false, nil, nil
			})
			kube.PrependReactor("delete", "networkpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
				t.Error("AEI's policy was deleted on a failed read")
				return false, nil, nil
			})
			err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ensure = %v, want error %v", err, tc.wantErr)
			}
			if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{}); err != nil {
				t.Errorf("%s not left in place: %v", egressPolicy, err)
			}
		})
	}
}

// TestEnsureRuntimeNamespaceRollbackPreconditions: the rollback deletes only the
// policy this dispatch created, as created: its UID and resourceVersion.
func TestEnsureRuntimeNamespaceRollbackPreconditions(t *testing.T) {
	ctx := context.Background()
	kube := fake.NewSimpleClientset(namespaceObj("gofer-runtime", egressOwned))
	npGVR := schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "networkpolicies"}
	kube.PrependReactor("create", "networkpolicies", func(a k8stesting.Action) (bool, runtime.Object, error) {
		np := a.(k8stesting.CreateAction).GetObject().(*networkingv1.NetworkPolicy).DeepCopy()
		if np.Name != egressPolicy {
			return false, nil, nil
		}
		np.UID, np.ResourceVersion = "uid-1", "7"
		if err := kube.Tracker().Create(npGVR, np, np.Namespace); err != nil {
			return true, nil, err
		}
		dropEgressLabel(t, kube, "gofer-runtime")
		return true, np, nil
	})
	var pre *metav1.Preconditions
	kube.PrependReactor("delete", "networkpolicies", func(a k8stesting.Action) (bool, runtime.Object, error) {
		pre = a.(k8stesting.DeleteActionImpl).DeleteOptions.Preconditions
		return false, nil, nil
	})
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", EgressAEI); err == nil {
		t.Fatal("dispatch succeeded after the handback")
	}
	if pre == nil || pre.UID == nil || *pre.UID != "uid-1" || pre.ResourceVersion == nil || *pre.ResourceVersion != "7" {
		t.Errorf("rollback preconditions = %+v, want UID uid-1 and resourceVersion 7", pre)
	}
}
