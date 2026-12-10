package classpolicy

import (
	"context"
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

func class(tenants ...aeiv1.ClassTenant) *aeiv1.AgentProviderClass {
	return &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "internal-class"},
		Spec:       aeiv1.AgentProviderClassSpec{Provider: "test", Tenants: tenants},
	}
}

// placer is a Launcher reporting a fixed placement, standing in for a provider
// that expands an "{app}" namespace template per run.
type placer struct {
	p func(aei.RunSpec) aei.Placement
}

func (placer) Launch(context.Context, aei.RunSpec, aei.Credential) (aei.Handle, error) {
	return aei.Handle{}, nil
}
func (l placer) Placement(spec aei.RunSpec) aei.Placement { return l.p(spec) }

// plain is a Launcher that does not report its placement.
type plain struct{}

func (plain) Launch(context.Context, aei.RunSpec, aei.Credential) (aei.Handle, error) {
	return aei.Handle{}, nil
}

// offCluster is a provider that runs nothing on the cluster, so only its
// placement parameters as written are checked.
var offCluster = placer{func(aei.RunSpec) aei.Placement { return aei.Placement{OffCluster: true} }}

func setManagerNamespace(t *testing.T, ns string) {
	t.Helper()
	prev := managerNamespace
	managerNamespace = func() (string, error) { return ns, nil }
	t.Cleanup(func() { managerNamespace = prev })
}

func TestAuthorizeUseFailsClosedWithoutTenants(t *testing.T) {
	for _, app := range []string{"", "pyfer"} {
		err := AuthorizeUse(class(), "team", app)
		if !errors.Is(err, ErrClassNotPermitted) {
			t.Fatalf("app %q: err = %v, want ErrClassNotPermitted", app, err)
		}
		if strings.Contains(Tenant(err).Error(), "internal-class") {
			t.Fatalf("tenant error names the class: %v", Tenant(err))
		}
		if !strings.Contains(err.Error(), "internal-class") {
			t.Fatalf("operator error lacks the class: %v", err)
		}
	}
}

func TestAuthorizeUseExactAndWildcards(t *testing.T) {
	c := class(
		aeiv1.ClassTenant{Namespace: "default"},
		aeiv1.ClassTenant{Namespace: "team", App: "pyfer"},
		aeiv1.ClassTenant{Namespace: "open", App: "*"},
	)
	for _, tc := range []struct {
		ns, app string
		ok      bool
	}{
		{"default", "", true},       // declarative AgentRuns in default
		{"default", "hello", false}, // an app-less entry does not admit apps
		{"team", "pyfer", true},
		{"team", "", false}, // an app entry does not admit declarative runs
		{"team", "other", false},
		{"other", "pyfer", false}, // same app name, another namespace
		{"open", "anything", true},
		{"open", "", true},
	} {
		err := AuthorizeUse(c, tc.ns, tc.app)
		if (err == nil) != tc.ok {
			t.Errorf("%s/%s: err = %v, want ok=%v", tc.ns, tc.app, err, tc.ok)
		}
	}
	open := class(aeiv1.ClassTenant{Namespace: "*", App: "*"})
	if err := AuthorizeUse(open, "anywhere", "app"); err != nil {
		t.Errorf("*/*: %v", err)
	}
	if err := AuthorizeUse(class(aeiv1.ClassTenant{Namespace: "*"}), "anywhere", "app"); err == nil {
		t.Error(`namespace "*" with no app admitted an app`)
	}
	if err := AuthorizeUse(nil, "team", ""); err == nil {
		t.Error("nil class authorized")
	}
}

func TestCheckPlacementRefusesProtectedNamespaces(t *testing.T) {
	setManagerNamespace(t, "aei-control")
	for _, ns := range []string{"aei-system", "kube-system", "kube-public", "kube-node-lease", "aei-control"} {
		for _, param := range []string{"namespace", "templateNamespace"} {
			c := class()
			c.Spec.Parameters = map[string]string{param: ns}
			err := CheckPlacement(c, offCluster, aei.RunSpec{})
			if !errors.Is(err, ErrPlacementNotPermitted) {
				t.Fatalf("%s=%s: err = %v, want ErrPlacementNotPermitted", param, ns, err)
			}
			if got := Tenant(err).Error(); strings.Contains(got, ns) || strings.Contains(got, "internal-class") {
				t.Fatalf("tenant error reveals placement: %q", got)
			}
			c.Spec.Placement.ProtectedNamespaces = []string{ns}
			if err := CheckPlacement(c, offCluster, aei.RunSpec{}); err != nil {
				t.Fatalf("%s=%s with explicit opt-in: %v", param, ns, err)
			}
		}
	}
	// An opt-in names the namespace: allowing one does not allow another.
	c := class()
	c.Spec.Parameters = map[string]string{"namespace": "kube-system"}
	c.Spec.Placement.ProtectedNamespaces = []string{"aei-system"}
	if err := CheckPlacement(c, offCluster, aei.RunSpec{}); err == nil {
		t.Fatal("opting into aei-system allowed kube-system")
	}
}

func TestCheckPlacementUsesResolvedPlacement(t *testing.T) {
	setManagerNamespace(t, "")
	// The template is not protected as written, but this run's app resolves it to
	// a protected namespace: a tenant-chosen app name must not pick the namespace.
	c := class()
	c.Spec.Parameters = map[string]string{"namespace": "{app}"}
	byApp := placer{func(s aei.RunSpec) aei.Placement { return aei.Placement{Namespace: s.App, Known: true} }}
	if err := CheckPlacement(c, byApp, aei.RunSpec{App: "kube-system"}); !errors.Is(err, ErrPlacementNotPermitted) {
		t.Fatalf("app resolving to kube-system: err = %v", err)
	}
	if err := CheckPlacement(c, byApp, aei.RunSpec{App: "pyfer"}); err != nil {
		t.Fatalf("app resolving to its own namespace: %v", err)
	}
	// A provider that cannot resolve the template is refused, unless the class
	// explicitly accepts an unverified placement.
	if err := CheckPlacement(c, plain{}, aei.RunSpec{App: "kube-system"}); !errors.Is(err, ErrPlacementNotPermitted) {
		t.Fatalf("templated namespace without a Placer: err = %v", err)
	}
	c.Spec.Placement.AllowUnverified = true
	if err := CheckPlacement(c, plain{}, aei.RunSpec{App: "pyfer"}); err != nil {
		t.Fatalf("templated namespace with allowUnverified: %v", err)
	}
}

// A provider that does not report its placement may choose any namespace
// internally, whatever its parameters say, so it needs the opt-in even with an
// ordinary namespace parameter or none. One that reports it runs nothing on the
// cluster does not. Neither waives the parameter checks.
func TestCheckPlacementWithoutPlacerNeedsOptIn(t *testing.T) {
	setManagerNamespace(t, "")
	for _, params := range []map[string]string{nil, {"namespace": "aei-jobs"}} {
		c := class()
		c.Spec.Parameters = params
		if err := CheckPlacement(c, plain{}, aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
			t.Fatalf("%v without a Placer: err = %v, want refusal", params, err)
		}
		if err := CheckPlacement(c, offCluster, aei.RunSpec{}); err != nil {
			t.Fatalf("%v off cluster: %v", params, err)
		}
		c.Spec.Placement.AllowUnverified = true
		if err := CheckPlacement(c, plain{}, aei.RunSpec{}); err != nil {
			t.Fatalf("%v without a Placer, allowUnverified: %v", params, err)
		}
	}
	for _, l := range []aei.Launcher{plain{}, offCluster} {
		c := class()
		c.Spec.Placement.AllowUnverified = true
		c.Spec.Parameters = map[string]string{"namespace": "kube-system"}
		if err := CheckPlacement(c, l, aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
			t.Fatalf("%T: a protected namespace parameter passed: %v", l, err)
		}
	}
}

func TestCheckPlacementUnknownNeedsOptIn(t *testing.T) {
	setManagerNamespace(t, "")
	unknown := placer{func(aei.RunSpec) aei.Placement { return aei.Placement{} }}
	knownEmpty := placer{func(aei.RunSpec) aei.Placement { return aei.Placement{Known: true} }}
	// Not Known: a reported namespace is not trusted either.
	guess := placer{func(aei.RunSpec) aei.Placement { return aei.Placement{Namespace: "aei-actors"} }}
	for name, l := range map[string]aei.Launcher{"unknown": unknown, "known but empty": knownEmpty, "unknown with namespace": guess} {
		c := class()
		c.Spec.Parameters = map[string]string{"templateNamespace": "aei-actors"}
		if err := CheckPlacement(c, l, aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
			t.Fatalf("%s: err = %v, want refusal", name, err)
		}
		c.Spec.Placement.AllowUnverified = true
		if err := CheckPlacement(c, l, aei.RunSpec{}); err != nil {
			t.Fatalf("%s with allowUnverified: %v", name, err)
		}
		// The opt-in does not waive the literal parameter checks.
		c.Spec.Parameters["templateNamespace"] = "kube-system"
		if err := CheckPlacement(c, l, aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
			t.Fatalf("%s: allowUnverified waived a protected literal: %v", name, err)
		}
		c.Spec.Parameters = map[string]string{"serviceAccount": "admin"}
		if err := CheckPlacement(c, l, aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
			t.Fatalf("%s: allowUnverified waived a named ServiceAccount: %v", name, err)
		}
	}
}

func TestManagerNamespaceDiscovery(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	file := func(b string, err error) func(string) ([]byte, error) {
		return func(string) ([]byte, error) { return []byte(b), err }
	}
	missing := file("", errors.New("no such file"))
	inCluster := map[string]string{"KUBERNETES_SERVICE_HOST": "10.0.0.1"}
	for name, tc := range map[string]struct {
		env     map[string]string
		read    func(string) ([]byte, error)
		want    string
		wantErr bool
	}{
		"POD_NAMESPACE":            {map[string]string{"POD_NAMESPACE": "aei-control", "KUBERNETES_SERVICE_HOST": "x"}, missing, "aei-control", false},
		"token namespace file":     {inCluster, file("aei-control\n", nil), "aei-control", false},
		"in cluster, undiscovered": {inCluster, missing, "", true},
		"in cluster, empty file":   {inCluster, file("  ", nil), "", true},
		"outside a cluster":        {map[string]string{}, missing, "", false},
	} {
		got, err := discoverManagerNamespace(env(tc.env), tc.read)
		if got != tc.want || (err != nil) != tc.wantErr {
			t.Errorf("%s: = %q, %v; want %q, error %v", name, got, err, tc.want, tc.wantErr)
		}
	}
}

func TestPlacementFailsClosedWhenManagerNamespaceUnknown(t *testing.T) {
	prev := managerNamespace
	managerNamespace = func() (string, error) { return "", errors.New("undiscovered") }
	t.Cleanup(func() { managerNamespace = prev })
	c := class()
	c.Spec.Parameters = map[string]string{"namespace": "aei-jobs"}
	if err := CheckPlacement(c, offCluster, aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
		t.Fatalf("err = %v, want refusal while the controller namespace is unknown", err)
	}
}

func TestCheckPlacementServiceAccounts(t *testing.T) {
	setManagerNamespace(t, "")
	c := class()
	c.Spec.Parameters = map[string]string{"namespace": "aei-jobs"}
	if err := CheckPlacement(c, offCluster, aei.RunSpec{}); err != nil {
		t.Fatalf("default ServiceAccount: %v", err)
	}
	c.Spec.Parameters["serviceAccount"] = "default"
	if err := CheckPlacement(c, offCluster, aei.RunSpec{}); err != nil {
		t.Fatalf(`serviceAccount "default": %v`, err)
	}
	for _, sa := range []string{"aei-controller", "workload-identity"} {
		c.Spec.Parameters["serviceAccount"] = sa
		if err := CheckPlacement(c, offCluster, aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
			t.Fatalf("serviceAccount %q without opt-in: err = %v", sa, err)
		}
		c.Spec.Placement.ServiceAccounts = []string{sa}
		if err := CheckPlacement(c, offCluster, aei.RunSpec{}); err != nil {
			t.Fatalf("serviceAccount %q listed: %v", sa, err)
		}
		c.Spec.Placement.ServiceAccounts = nil
	}
	// A Placer's reported ServiceAccount counts even when the parameter is unset.
	delete(c.Spec.Parameters, "serviceAccount")
	sa := placer{func(aei.RunSpec) aei.Placement {
		return aei.Placement{Namespace: "aei-jobs", ServiceAccount: "aei-controller", Known: true}
	}}
	if err := CheckPlacement(c, sa, aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
		t.Fatalf("Placer ServiceAccount: err = %v", err)
	}
}

func TestAdmitChecksUseBeforePlacement(t *testing.T) {
	setManagerNamespace(t, "")
	c := class()
	c.Spec.Parameters = map[string]string{"namespace": "aei-system"}
	if err := Admit(c, offCluster, "team", "pyfer", aei.RunSpec{}); !errors.Is(err, ErrClassNotPermitted) {
		t.Fatalf("ungranted: err = %v, want ErrClassNotPermitted", err)
	}
	c.Spec.Tenants = []aeiv1.ClassTenant{{Namespace: "team", App: "pyfer"}}
	if err := Admit(c, offCluster, "team", "pyfer", aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
		t.Fatalf("granted, protected placement: err = %v, want ErrPlacementNotPermitted", err)
	}
	c.Spec.Parameters["namespace"] = "aei-jobs"
	if err := Admit(c, offCluster, "team", "pyfer", aei.RunSpec{}); err != nil {
		t.Fatalf("granted, ordinary placement: %v", err)
	}
}
