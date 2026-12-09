package runtimespec

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestNamespaceResolution covers the admin placement policy the class parameter
// expresses: a per-app template, its app-less pool, admin-owned literals, and the
// empty fallback — plus which of those AEI itself provisions (managed). The per-app
// name is pinned: changing how it is derived would move every app's runs to a new
// namespace on upgrade.
func TestNamespaceResolution(t *testing.T) {
	for _, tc := range []struct {
		name        string
		param       string
		appNS, app  string
		wantNS      string
		wantManaged bool
	}{
		{"per-app template", "{app}-runtime", "gofer", "gofer", "gofer-gofer-runtime-24wlkaumebqsz", true},
		{"per-app pools app-less runs", "{app}-runtime", "", "", PoolNamespace, true},
		{"declarative app-less runs pool too", "{app}-runtime", "team-a", "", PoolNamespace, true},
		{"literal is admin-owned", "team-a", "gofer", "gofer", "team-a", false},
		{"empty falls back to default", "", "gofer", "gofer", "default", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns, managed := Namespace(tc.param, aei.RunSpec{AppNamespace: tc.appNS, App: tc.app})
			if ns != tc.wantNS || managed != tc.wantManaged {
				t.Fatalf("Namespace(%q, %s/%s) = (%q, %v), want (%q, %v)",
					tc.param, tc.appNS, tc.app, ns, managed, tc.wantNS, tc.wantManaged)
			}
		})
	}
}

// checkManagedName fails t unless ns is a valid namespace name with an owner-hash
// suffix that is neither the pool nor a protected namespace.
func checkManagedName(t *testing.T, ns string) {
	t.Helper()
	if errs := validation.IsDNS1123Label(ns); len(errs) > 0 {
		t.Errorf("%q is not a valid namespace name: %v", ns, errs)
	}
	if i := strings.LastIndexByte(ns, '-'); i < 0 || len(ns)-i-1 != hashSuffixLen {
		t.Errorf("%q does not end in a %d-character owner hash", ns, hashSuffixLen)
	}
	if ns == PoolNamespace || protectedNamespaces[ns] {
		t.Errorf("app-derived %q is the pool or a protected namespace", ns)
	}
}

// TestNamespaceSeparatesTenants: the same app name in two tenant namespaces, names
// that sanitize or truncate to the same text, and names that join to the same text
// all get distinct runtime namespaces.
func TestNamespaceSeparatesTenants(t *testing.T) {
	long := strings.Repeat("a", 70)
	for _, tc := range []struct {
		name string
		a, b aei.RunSpec
	}{
		{"same app, two tenants", aei.RunSpec{AppNamespace: "team-a", App: "gofer"}, aei.RunSpec{AppNamespace: "team-b", App: "gofer"}},
		{"case and underscores", aei.RunSpec{AppNamespace: "t", App: "My_App"}, aei.RunSpec{AppNamespace: "t", App: "my-app"}},
		{"dots", aei.RunSpec{AppNamespace: "t", App: "a.b"}, aei.RunSpec{AppNamespace: "t", App: "a-b"}},
		{"namespace/app boundary", aei.RunSpec{AppNamespace: "team-a", App: "b"}, aei.RunSpec{AppNamespace: "team", App: "a-b"}},
		{"separator in the name", aei.RunSpec{AppNamespace: "a/b", App: "c"}, aei.RunSpec{AppNamespace: "a", App: "b/c"}},
		{"no namespace vs a namespace", aei.RunSpec{App: "gofer"}, aei.RunSpec{AppNamespace: "gofer", App: ""}},
		{"long names sharing a 63-char prefix", aei.RunSpec{AppNamespace: "t", App: long + "-one"}, aei.RunSpec{AppNamespace: "t", App: long + "-two"}},
		{"long namespaces sharing a prefix", aei.RunSpec{AppNamespace: strings.Repeat("n", 62) + "1", App: "x"}, aei.RunSpec{AppNamespace: strings.Repeat("n", 62) + "2", App: "x"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			na, _ := Namespace("{app}-runtime", tc.a)
			nb, _ := Namespace("{app}-runtime", tc.b)
			if na == nb {
				t.Fatalf("%+v and %+v share runtime namespace %q", tc.a, tc.b, na)
			}
			for _, ns := range []string{na, nb} {
				if ns != PoolNamespace {
					checkManagedName(t, ns)
				}
			}
		})
	}
}

// TestNamespaceNeverThePool: no app, whatever its name, namespace or template, is
// placed in the app-less pool or a protected namespace, and every name fits.
func TestNamespaceNeverThePool(t *testing.T) {
	templates := []string{"{app}-runtime", "{app}", "aei-{app}", "{app}-pool", "aei-runtime-{app}", "kube-{app}", strings.Repeat("x", 80) + "{app}", "___{app}___"}
	apps := []string{"aei", "pool", "runtime", "aei-runtime", "aei-runtime-pool", "kube-system", "default", "aei-system", "_", "-", strings.Repeat("z", 253)}
	origins := []string{"", "default", "aei", "kube-system", strings.Repeat("o", 63)}
	for _, tpl := range templates {
		for _, app := range apps {
			for _, origin := range origins {
				ns, managed := Namespace(tpl, aei.RunSpec{AppNamespace: origin, App: app})
				if !managed {
					t.Fatalf("Namespace(%q, %s/%s) is not managed", tpl, origin, app)
				}
				checkManagedName(t, ns)
			}
		}
	}
	// The pool itself is still where app-less runs go.
	if ns, managed := Namespace("{app}-runtime", aei.RunSpec{}); ns != PoolNamespace || !managed {
		t.Errorf("app-less run placed in (%q, %v), want (%q, true)", ns, managed, PoolNamespace)
	}
}

// TestRunOwner: an app's runs belong to that app in its namespace; app-less runs to
// the pool.
func TestRunOwner(t *testing.T) {
	if got := RunOwner(aei.RunSpec{AppNamespace: "team-a", AppNamespaceUID: "u", App: "gofer"}); got != (Owner{Namespace: "team-a", App: "gofer", NamespaceUID: "u"}) {
		t.Errorf("app run owner = %+v", got)
	}
	if got := RunOwner(aei.RunSpec{AppNamespace: "team-a"}); got != (Owner{Pool: true}) {
		t.Errorf("app-less run owner = %+v, want the pool", got)
	}
}

// TestEnsureRuntimeNamespace verifies a managed namespace is created enforcing Pod
// Security "restricted", with a default-deny-ingress NetworkPolicy and an egress
// policy that only blocks the metadata endpoints, and that it is idempotent.
func TestEnsureRuntimeNamespace(t *testing.T) {
	kube := newKube()
	ctx := context.Background()
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err != nil {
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
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err != nil {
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

// gofer is the owner of the "gofer-runtime" namespace the egress tests use.
var gofer = appOwner("gofer", "gofer")

// appOwner is the owner of app in origin namespace ns, with the UID ns has in
// newKube's cluster.
func appOwner(ns, app string) Owner {
	return Owner{Namespace: ns, App: app, NamespaceUID: originUIDs[ns]}
}

// originUIDs are the tenant namespaces newKube's cluster has, by name, with UIDs.
var originUIDs = map[string]string{"gofer": "uid-gofer", "team-a": "uid-team-a", "team-b": "uid-team-b", "team-c": "uid-team-c"}

// originNS is a tenant (origin) namespace with a UID.
func originNS(name, uid string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uid)}}
}

// newKube is a fake cluster with the originUIDs tenant namespaces and objs.
func newKube(objs ...runtime.Object) *fake.Clientset {
	for name, uid := range originUIDs {
		objs = append(objs, originNS(name, uid))
	}
	return fake.NewSimpleClientset(objs...)
}

// namespaceObj is an existing runtime namespace with labels, owned by gofer.
func namespaceObj(name string, labels map[string]string) *corev1.Namespace {
	ns := ownerlessNS(name, labels)
	ownerLabels, annotations := ownershipMarks(gofer)
	for k, v := range ownerLabels {
		ns.Labels[k] = v
	}
	ns.Annotations = annotations
	return ns
}

// ownerlessNS is an existing namespace with labels and no AEI runtime owner.
func ownerlessNS(name string, labels map[string]string) *corev1.Namespace {
	l := map[string]string{}
	for k, v := range labels {
		l[k] = v
	}
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: l}}
}

var egressOwned = map[string]string{EgressOwnerLabel: EgressOwnerAEI}

// TestEnsureRuntimeNamespaceUnlabelledLeavesEgress: an existing namespace AEI was not
// given egress in (an admin's, adopted for the app with its owner marks) gets the
// deny-ingress policy but no egress policy, since AEI cannot see every engine's
// policies there and its own could widen them. Its labels are not touched.
func TestEnsureRuntimeNamespaceUnlabelledLeavesEgress(t *testing.T) {
	ctx := context.Background()
	before := namespaceObj("gofer-runtime", map[string]string{"app.kubernetes.io/managed-by": "aei"})
	kube := newKube(before.DeepCopy())
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{}); err == nil {
		t.Errorf("%s added to a namespace whose egress is not AEI's", egressPolicy)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, denyIngressPolicy, metav1.GetOptions{}); err != nil {
		t.Errorf("deny-ingress policy not created: %v", err)
	}
	ns, _ := kube.CoreV1().Namespaces().Get(ctx, "gofer-runtime", metav1.GetOptions{})
	if !reflect.DeepEqual(ns.Labels, before.Labels) {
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
	kube := newKube(namespaceObj("gofer-runtime", egressOwned), ingressOnly)
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err != nil {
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
	kube := newKube(namespaceObj("gofer-runtime", egressOwned), adminEgress("gofer-runtime"))
	err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI)
	if err == nil || !strings.Contains(err.Error(), "monitoring-dns-only") {
		t.Fatalf("ensure beside an admin egress policy = %v, want an error naming it", err)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{}); err == nil {
		t.Errorf("%s was added beside the admin's egress policy", egressPolicy)
	}

	// Added after AEI's.
	kube = newKube()
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err != nil {
		t.Fatalf("first ensure: %v", err)
	}
	if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Create(ctx, adminEgress("gofer-runtime"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err == nil || !strings.Contains(err.Error(), "monitoring-dns-only") {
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
	kube := newKube(namespaceObj("gofer-runtime", egressOwned), stale)
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err != nil {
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
	kube = newKube(namespaceObj("gofer-runtime", egressOwned), foreign)
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err == nil || !strings.Contains(err.Error(), "did not create") {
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
	kube := newKube()
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAdmin); err != nil {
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
	kube := newKube()
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err != nil {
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
	err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI)
	if err == nil || !strings.Contains(err.Error(), "delete networkpolicy "+egressPolicy) {
		t.Fatalf("ensure with AEI's policy left behind = %v, want an error saying to delete it", err)
	}
	if err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Delete(ctx, egressPolicy, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err != nil {
		t.Fatalf("ensure after the handback: %v", err)
	}

	own := RuntimeEgressPolicy("gofer-runtime")
	own.Labels = nil
	kube = newKube(namespaceObj("gofer-runtime", nil), own)
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err != nil {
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
			kube := newKube(namespaceObj("gofer-runtime", egressOwned))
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
			err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI)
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

	kube := newKube(namespaceObj("gofer-runtime", egressOwned), stale.DeepCopy())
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
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err != nil {
		t.Fatalf("ensure after losing the update: %v", err)
	}
	if conflicts != 1 {
		t.Errorf("updates tried = %d, want 1 (then a re-read finds it current)", conflicts)
	}

	kube = newKube(namespaceObj("gofer-runtime", egressOwned), stale.DeepCopy())
	kube.PrependReactor("update", "networkpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(npResource, egressPolicy, nil)
	})
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err == nil || !strings.Contains(err.Error(), "retry") {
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
			kube := newKube(namespaceObj("gofer-runtime", egressOwned))
			tc.hook(t, kube)
			err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI)
			if err == nil || !strings.Contains(err.Error(), "stopped leaving egress to AEI") {
				t.Fatalf("ensure = %v, want the dispatch to fail on the withdrawn label", err)
			}
			if _, err := kube.NetworkingV1().NetworkPolicies("gofer-runtime").Get(ctx, egressPolicy, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Errorf("%s exists after the handback (err %v)", egressPolicy, err)
			}
			// The next dispatch sees an admin-owned namespace with nothing of AEI's.
			if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err != nil {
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
			kube := newKube(namespaceObj("gofer-runtime", egressOwned))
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
			err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI)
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
	kube := newKube(namespaceObj("gofer-runtime", egressOwned))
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
	if err := EnsureRuntimeNamespace(ctx, kube, "gofer-runtime", gofer, EgressAEI); err == nil {
		t.Fatal("dispatch succeeded after the handback")
	}
	if pre == nil || pre.UID == nil || *pre.UID != "uid-1" || pre.ResourceVersion == nil || *pre.ResourceVersion != "7" {
		t.Errorf("rollback preconditions = %+v, want UID uid-1 and resourceVersion 7", pre)
	}
}

// TestEnsureRuntimeNamespaceOwnerMarks: a namespace AEI creates carries its owner's
// marks, and the owner's next run is placed there. An app name too long for a label
// value is still exact in the annotation, which is what ownership is decided by.
func TestEnsureRuntimeNamespaceOwnerMarks(t *testing.T) {
	ctx := context.Background()
	longApp := strings.Repeat("a", 100)
	for _, tc := range []struct {
		name          string
		owner         Owner
		wantLabels    map[string]string
		wantNoLabels  []string
		wantAnnotated map[string]string
	}{
		{"app", appOwner("team-a", "gofer"),
			map[string]string{RuntimeOwnerLabel: OwnerKindApp, RuntimeOriginNamespace: "team-a", RuntimeOriginApp: "gofer"},
			nil, map[string]string{RuntimeOriginNamespace: "team-a", RuntimeOriginApp: "gofer", RuntimeOriginNamespaceUID: "uid-team-a"}},
		{"long app", appOwner("team-a", longApp),
			map[string]string{RuntimeOwnerLabel: OwnerKindApp, RuntimeOriginNamespace: "team-a"},
			[]string{RuntimeOriginApp}, map[string]string{RuntimeOriginNamespace: "team-a", RuntimeOriginApp: longApp, RuntimeOriginNamespaceUID: "uid-team-a"}},
		{"pool", Owner{Pool: true}, map[string]string{RuntimeOwnerLabel: OwnerKindPool}, []string{RuntimeOriginNamespace, RuntimeOriginApp}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube := newKube()
			name := PoolNamespace
			if !tc.owner.Pool {
				name, _ = Namespace("{app}-runtime", aei.RunSpec{AppNamespace: tc.owner.Namespace, App: tc.owner.App})
			}
			if err := EnsureRuntimeNamespace(ctx, kube, name, tc.owner, EgressAEI); err != nil {
				t.Fatalf("ensure: %v", err)
			}
			ns, err := kube.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range tc.wantLabels {
				if ns.Labels[k] != v {
					t.Errorf("label %s = %q, want %q", k, ns.Labels[k], v)
				}
			}
			for _, k := range tc.wantNoLabels {
				if _, ok := ns.Labels[k]; ok {
					t.Errorf("unexpected label %s=%q", k, ns.Labels[k])
				}
			}
			if !reflect.DeepEqual(ns.Annotations, tc.wantAnnotated) && !(len(ns.Annotations) == 0 && len(tc.wantAnnotated) == 0) {
				t.Errorf("annotations = %v, want %v", ns.Annotations, tc.wantAnnotated)
			}
			if err := EnsureRuntimeNamespace(ctx, kube, name, tc.owner, EgressAEI); err != nil {
				t.Errorf("owner's next run refused: %v", err)
			}
		})
	}
}

// TestEnsureRuntimeNamespaceSeparatesTenants: the same app name in two tenant
// namespaces gets two namespaces, each owned by its tenant, so each tenant's pods run
// under its own namespace's ServiceAccount; neither tenant is placed in the other's.
func TestEnsureRuntimeNamespaceSeparatesTenants(t *testing.T) {
	ctx := context.Background()
	kube := newKube()
	a := aei.RunSpec{AppNamespace: "team-a", AppNamespaceUID: originUIDs["team-a"], App: "gofer"}
	b := aei.RunSpec{AppNamespace: "team-b", AppNamespaceUID: originUIDs["team-b"], App: "gofer"}
	nsA, _ := Namespace("{app}-runtime", a)
	nsB, _ := Namespace("{app}-runtime", b)
	if nsA == nsB {
		t.Fatalf("both tenants placed in %q", nsA)
	}
	for _, tc := range []struct {
		ns   string
		spec aei.RunSpec
	}{{nsA, a}, {nsB, b}} {
		if err := EnsureRuntimeNamespace(ctx, kube, tc.ns, RunOwner(tc.spec), EgressAEI); err != nil {
			t.Fatalf("ensure %s for %s: %v", tc.ns, tc.spec.AppNamespace, err)
		}
	}
	if err := EnsureRuntimeNamespace(ctx, kube, nsA, RunOwner(b), EgressAEI); err == nil || !strings.Contains(err.Error(), `owner app "gofer" in namespace "team-a"`) {
		t.Errorf("team-b placed in team-a's namespace: %v", err)
	}
	if err := EnsureRuntimeNamespace(ctx, kube, nsB, RunOwner(a), EgressAEI); err == nil {
		t.Error("team-a placed in team-b's namespace")
	}
}

// TestEnsureRuntimeNamespaceRefuses: AEI places nothing, and adds no policy, in a
// namespace that is protected, or that exists without the run owner's marks.
func TestEnsureRuntimeNamespaceRefuses(t *testing.T) {
	ctx := context.Background()
	defer func(f func() string) { managerNamespace = f }(managerNamespace)
	managerNamespace = func() string { return "aei-manager" }
	teamA := appOwner("team-a", "gofer")
	teamB := appOwner("team-b", "gofer")
	marked := func(name string, o Owner) *corev1.Namespace {
		ns := ownerlessNS(name, nil)
		l, a := ownershipMarks(o)
		ns.Labels, ns.Annotations = l, a
		return ns
	}
	forged := marked("team-a-x", teamA)
	forged.Annotations[RuntimeOriginApp] = "gofer2" // another exact app, labels dropped
	delete(forged.Labels, RuntimeOriginApp)
	contradicts := marked("team-a-x", teamA)
	contradicts.Labels[RuntimeOriginApp] = "other" // what a NetworkPolicy would select on
	reused := marked("team-a-x", teamA)
	reused.Annotations[RuntimeOriginNamespaceUID] = "uid-team-a-before" // team-a was deleted and recreated
	noUID := marked("team-a-x", teamA)
	delete(noUID.Annotations, RuntimeOriginNamespaceUID)
	noAnnotations := marked("team-a-x", teamA)
	noAnnotations.Annotations = nil
	poolWithApp := marked(PoolNamespace, Owner{Pool: true})
	poolWithApp.Labels[RuntimeOriginNamespace] = "team-a" // leftover from an app owner
	poolWithAnnotation := marked(PoolNamespace, Owner{Pool: true})
	poolWithAnnotation.Annotations = map[string]string{RuntimeOriginNamespaceUID: "uid-team-a"}
	for _, tc := range []struct {
		name     string
		ns       string
		existing *corev1.Namespace
		owner    Owner
		want     string
	}{
		{"legacy namespace an older AEI created", "gofer-runtime", ownerlessNS("gofer-runtime", map[string]string{"app.kubernetes.io/managed-by": "aei", EgressOwnerLabel: EgressOwnerAEI}), teamA, "no AEI runtime owner"},
		{"admin's namespace", "team-a-x", ownerlessNS("team-a-x", nil), teamA, "no AEI runtime owner"},
		{"another tenant's", "team-b-x", marked("team-b-x", teamB), teamA, `owner app "gofer" in namespace "team-b"`},
		{"another exact app", "team-a-x", forged, teamA, `owner app "gofer2"`},
		{"origin label contradicts annotation", "team-a-x", contradicts, teamA, "contradicts its annotation"},
		{"origin namespace deleted and recreated", "team-a-x", reused, teamA, "deleted and created again"},
		{"no origin UID", "team-a-x", noUID, teamA, "no " + RuntimeOriginNamespaceUID},
		{"app kind without annotations", "team-a-x", noAnnotations, teamA, "but no"},
		{"pool with an app's label", PoolNamespace, poolWithApp, Owner{Pool: true}, "names an app"},
		{"pool with an app's annotation", PoolNamespace, poolWithAnnotation, Owner{Pool: true}, "names an app"},
		{"origin namespace missing", "team-z-x", nil, Owner{Namespace: "team-z", App: "gofer", NamespaceUID: "uid-team-z"}, `read origin namespace "team-z"`},
		{"no origin UID on the run", "team-a-x", nil, Owner{Namespace: "team-a", App: "gofer"}, "carries no UID"},
		{"origin recreated after the run was authorized", "team-a-x", nil, Owner{Namespace: "team-a", App: "gofer", NamespaceUID: "uid-team-a-before"}, "after this run was authorized"},
		{"the pool, for an app", PoolNamespace, marked(PoolNamespace, Owner{Pool: true}), teamA, "owner the app-less run pool"},
		{"an app's, for the pool", "team-a-x", marked("team-a-x", teamA), Owner{Pool: true}, `owner app "gofer" in namespace "team-a"`},
		{"legacy pool", PoolNamespace, ownerlessNS(PoolNamespace, map[string]string{"app.kubernetes.io/managed-by": "aei"}), Owner{Pool: true}, "no AEI runtime owner"},
		{"unknown owner kind", "team-a-x", ownerlessNS("team-a-x", map[string]string{RuntimeOwnerLabel: "someone"}), teamA, "unknown"},
		{"default", "default", marked("default", teamA), teamA, "protected"},
		{"kube-system", "kube-system", marked("kube-system", teamA), teamA, "protected"},
		{"kube-public", "kube-public", nil, teamA, "protected"},
		{"kube-node-lease", "kube-node-lease", nil, teamA, "protected"},
		{"aei-system", "aei-system", marked("aei-system", Owner{Pool: true}), Owner{Pool: true}, "protected"},
		{"manager's namespace", "aei-manager", nil, teamA, "protected"},
		{"no owner", "team-a-x", nil, Owner{}, "no owner"},
		{"no name", "", nil, teamA, "no namespace"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var objs []runtime.Object
			if tc.existing != nil {
				objs = append(objs, tc.existing)
			}
			kube := newKube(objs...)
			err := EnsureRuntimeNamespace(ctx, kube, tc.ns, tc.owner, EgressAEI)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ensure = %v, want an error containing %q", err, tc.want)
			}
			for _, a := range kube.Actions() {
				if a.GetVerb() != "get" {
					t.Errorf("refused ensure still did %s %s", a.GetVerb(), a.GetResource().Resource)
				}
			}
		})
	}
}

// TestEnsureRuntimeNamespaceCreateRace: when another writer creates the namespace
// between AEI's read and its create, AEI checks the winner's owner before using it.
func TestEnsureRuntimeNamespaceCreateRace(t *testing.T) {
	ctx := context.Background()
	nsGVR := schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	for _, tc := range []struct {
		name    string
		winner  Owner
		wantErr bool
	}{
		{"same owner won", appOwner("team-a", "gofer"), false},
		{"another owner won", appOwner("team-b", "gofer"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube := newKube()
			kube.PrependReactor("create", "namespaces", func(a k8stesting.Action) (bool, runtime.Object, error) {
				ns := a.(k8stesting.CreateAction).GetObject().(*corev1.Namespace).DeepCopy()
				l, ann := ownershipMarks(tc.winner)
				ns.Labels, ns.Annotations = l, ann
				if err := kube.Tracker().Create(nsGVR, ns, ""); err != nil {
					return true, nil, err
				}
				return true, nil, apierrors.NewAlreadyExists(nsGVR.GroupResource(), ns.Name)
			})
			err := EnsureRuntimeNamespace(ctx, kube, "team-a-x", appOwner("team-a", "gofer"), EgressAEI)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ensure = %v, want error %v", err, tc.wantErr)
			}
			_, perr := kube.NetworkingV1().NetworkPolicies("team-a-x").Get(ctx, denyIngressPolicy, metav1.GetOptions{})
			if tc.wantErr != apierrors.IsNotFound(perr) {
				t.Errorf("deny-ingress policy present = %v, want %v", perr == nil, !tc.wantErr)
			}
		})
	}
}

// TestNamespaceTemplateInHash: two per-app classes never resolve one app to the same
// namespace, even once a long origin namespace and app fill the readable part.
func TestNamespaceTemplateInHash(t *testing.T) {
	for _, spec := range []aei.RunSpec{
		{AppNamespace: "team-a", App: "gofer"},
		{AppNamespace: strings.Repeat("n", 63), App: strings.Repeat("a", 100)},
	} {
		in, _ := Namespace("{app}-internal", spec)
		ex, _ := Namespace("{app}-external", spec)
		if in == ex {
			t.Errorf("%s/%s: both templates resolve to %q", spec.AppNamespace, spec.App, in)
		}
		checkManagedName(t, in)
		checkManagedName(t, ex)
	}
}

// TestEnsureRuntimeNamespaceOriginRecreated: a runtime namespace outlives its origin
// namespace, and a run can wait in the queue while that namespace is deleted and
// created again (for another tenant, perhaps). A run authorized in the old one is
// refused, whether or not the runtime namespace exists yet, and creates nothing; a
// run from the new one is refused the old runtime namespace until an admin adopts it.
func TestEnsureRuntimeNamespaceOriginRecreated(t *testing.T) {
	ctx := context.Background()
	recreate := func(t *testing.T, kube *fake.Clientset) {
		t.Helper()
		if err := kube.Tracker().Delete(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, "", "team-a"); err != nil {
			t.Fatal(err)
		}
		if err := kube.Tracker().Add(originNS("team-a", "uid-team-a-new")); err != nil {
			t.Fatal(err)
		}
	}
	queued := appOwner("team-a", "gofer") // authorized before the recreation
	fresh := Owner{Namespace: "team-a", App: "gofer", NamespaceUID: "uid-team-a-new"}
	name, _ := Namespace("{app}-runtime", aei.RunSpec{AppNamespace: "team-a", App: "gofer"})

	t.Run("queued run, no runtime namespace yet", func(t *testing.T) {
		kube := newKube()
		recreate(t, kube)
		err := EnsureRuntimeNamespace(ctx, kube, name, queued, EgressAEI)
		if err == nil || !strings.Contains(err.Error(), "after this run was authorized") {
			t.Fatalf("queued run = %v, want a refusal", err)
		}
		if _, err := kube.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("runtime namespace created for the new tenant by a run of the old one (err %v)", err)
		}
	})
	t.Run("queued run, namespace staged for the new tenant", func(t *testing.T) {
		kube := newKube(RuntimeNamespace(name, fresh, EgressAEI))
		recreate(t, kube)
		if err := EnsureRuntimeNamespace(ctx, kube, name, queued, EgressAEI); err == nil || !strings.Contains(err.Error(), "after this run was authorized") {
			t.Fatalf("queued run entered the new tenant's namespace: %v", err)
		}
	})
	t.Run("new tenant, old runtime namespace", func(t *testing.T) {
		kube := newKube()
		if err := EnsureRuntimeNamespace(ctx, kube, name, queued, EgressAEI); err != nil {
			t.Fatalf("first run: %v", err)
		}
		recreate(t, kube)
		err := EnsureRuntimeNamespace(ctx, kube, name, fresh, EgressAEI)
		if err == nil || !strings.Contains(err.Error(), "deleted and created again") || !strings.Contains(err.Error(), RuntimeOriginNamespaceUID+"=uid-team-a-new") {
			t.Fatalf("run from the recreated namespace = %v, want a refusal naming the adoption", err)
		}
		ns, _ := kube.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
		ns.Annotations[RuntimeOriginNamespaceUID] = "uid-team-a-new" // an admin adopts it
		if _, err := kube.CoreV1().Namespaces().Update(ctx, ns, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := EnsureRuntimeNamespace(ctx, kube, name, fresh, EgressAEI); err != nil {
			t.Errorf("run after adoption: %v", err)
		}
	})
}

// TestEnsureRuntimeNamespaceNoOrigin: a run with an app but no origin namespace (a
// direct Plane caller) is owned without a UID, and placed again on its next run.
func TestEnsureRuntimeNamespaceNoOrigin(t *testing.T) {
	ctx := context.Background()
	kube := newKube()
	owner := Owner{App: "gofer"}
	name, _ := Namespace("{app}-runtime", aei.RunSpec{App: "gofer"})
	for i := 0; i < 2; i++ {
		if err := EnsureRuntimeNamespace(ctx, kube, name, owner, EgressAEI); err != nil {
			t.Fatalf("run %d: %v", i, err)
		}
	}
	ns, _ := kube.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
	if _, ok := ns.Annotations[RuntimeOriginNamespaceUID]; ok {
		t.Errorf("origin UID recorded for a run with no origin namespace: %v", ns.Annotations)
	}
}

// TestRuntimeNamespaceMatchesEnsure: the manifest an admin can apply ahead of the
// first run is the namespace AEI would create, so AEI accepts it.
func TestRuntimeNamespaceMatchesEnsure(t *testing.T) {
	ctx := context.Background()
	for _, egress := range []EgressMode{EgressAEI, EgressAdmin} {
		for _, owner := range []Owner{appOwner("team-a", "gofer"), {Pool: true}} {
			name := PoolNamespace
			if !owner.Pool {
				name, _ = Namespace("{app}-runtime", aei.RunSpec{AppNamespace: owner.Namespace, App: owner.App})
			}
			kube := newKube()
			if err := EnsureRuntimeNamespace(ctx, kube, name, owner, egress); err != nil {
				t.Fatalf("%s/%s: %v", egress, owner, err)
			}
			got, _ := kube.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
			want := RuntimeNamespace(name, owner, egress)
			if !reflect.DeepEqual(got.Labels, want.Labels) || !reflect.DeepEqual(got.Annotations, want.Annotations) {
				t.Errorf("%s/%s: created %v %v, manifest %v %v", egress, owner, got.Labels, got.Annotations, want.Labels, want.Annotations)
			}
			staged := newKube(want)
			if err := EnsureRuntimeNamespace(ctx, staged, name, owner, egress); err != nil {
				t.Errorf("%s/%s: staged manifest refused: %v", egress, owner, err)
			}
		}
	}
}

// TestAdoptCommand: the adoption the error suggests sets the owner's marks and
// drops another owner's, in both its label and its annotation halves.
func TestAdoptCommand(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		owner                Owner
		wantLabel, wantAnnot []string
	}{
		{"app", appOwner("team-a", "gofer"),
			[]string{RuntimeOwnerLabel + "=app", RuntimeOriginNamespace + "=team-a", RuntimeOriginApp + "=gofer", RuntimeOriginNamespaceUID + "-"},
			[]string{RuntimeOriginNamespace + "=team-a", RuntimeOriginApp + "=gofer", RuntimeOriginNamespaceUID + "=uid-team-a"}},
		{"pool", Owner{Pool: true},
			[]string{RuntimeOwnerLabel + "=pool", RuntimeOriginNamespace + "-", RuntimeOriginApp + "-", RuntimeOriginNamespaceUID + "-"},
			[]string{RuntimeOriginNamespace + "-", RuntimeOriginApp + "-", RuntimeOriginNamespaceUID + "-"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			halves := strings.SplitN(adoptCommand("x", tc.owner), " && ", 2)
			if len(halves) != 2 || !strings.HasPrefix(halves[0], "kubectl label ") || !strings.HasPrefix(halves[1], "kubectl annotate ") {
				t.Fatalf("adoption = %q, want a label and an annotate command", halves)
			}
			for i, want := range [][]string{tc.wantLabel, tc.wantAnnot} {
				fields := strings.Fields(halves[i])
				for _, w := range want {
					if !slices.Contains(fields, w) {
						t.Errorf("%q lacks %q", halves[i], w)
					}
				}
			}
		})
	}
}

// TestAdoptCommandClearsPool: a pool namespace with any app's origin key, as a label
// or an annotation, is accepted once the suggested adoption is applied.
func TestAdoptCommandClearsPool(t *testing.T) {
	ns := ownerlessNS(PoolNamespace, map[string]string{RuntimeOwnerLabel: OwnerKindPool, RuntimeOriginNamespace: "team-a", RuntimeOriginApp: "gofer", RuntimeOriginNamespaceUID: "uid-team-a"})
	ns.Annotations = map[string]string{RuntimeOriginNamespace: "team-a", RuntimeOriginApp: "gofer", RuntimeOriginNamespaceUID: "uid-team-a"}
	if OwnershipProblem(ns, Owner{Pool: true}) == "" {
		t.Fatal("pool with app keys accepted")
	}
	halves := strings.SplitN(adoptCommand(PoolNamespace, Owner{Pool: true}), " && ", 2)
	apply := func(cmd string, m map[string]string) {
		for _, f := range strings.Fields(cmd)[4:] { // kubectl <verb> --overwrite ns <name> ...
			if k, ok := strings.CutSuffix(f, "-"); ok && !strings.Contains(f, "=") {
				delete(m, k)
			} else if k, v, ok := strings.Cut(f, "="); ok {
				m[k] = v
			}
		}
	}
	apply(halves[0], ns.Labels)
	apply(halves[1], ns.Annotations)
	if p := OwnershipProblem(ns, Owner{Pool: true}); p != "" {
		t.Errorf("after adoption: %s", p)
	}
}

// TestBindsOrigin: only a run placed in its own app's namespace needs its origin
// namespace pinned; a literal namespace, the default and the pool do not.
func TestBindsOrigin(t *testing.T) {
	app := aei.RunSpec{AppNamespace: "team-a", App: "gofer"}
	for _, tc := range []struct {
		param string
		spec  aei.RunSpec
		want  bool
	}{
		{"{app}-runtime", app, true},
		{"runtime", app, false},
		{"", app, false},
		{"{app}-runtime", aei.RunSpec{AppNamespace: "team-a"}, false}, // the pool
		{"{app}-runtime", aei.RunSpec{App: "gofer"}, false},           // no origin namespace
	} {
		if got := BindsOrigin(tc.param, tc.spec); got != tc.want {
			t.Errorf("BindsOrigin(%q, %+v) = %v, want %v", tc.param, tc.spec, got, tc.want)
		}
	}
}
