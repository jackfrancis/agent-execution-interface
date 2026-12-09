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

func setManagerNamespace(t *testing.T, ns string) {
	t.Helper()
	prev := managerNamespace
	managerNamespace = func() string { return ns }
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
			err := CheckPlacement(c, plain{}, aei.RunSpec{})
			if !errors.Is(err, ErrPlacementNotPermitted) {
				t.Fatalf("%s=%s: err = %v, want ErrPlacementNotPermitted", param, ns, err)
			}
			if got := Tenant(err).Error(); strings.Contains(got, ns) || strings.Contains(got, "internal-class") {
				t.Fatalf("tenant error reveals placement: %q", got)
			}
			c.Spec.Placement.ProtectedNamespaces = []string{ns}
			if err := CheckPlacement(c, plain{}, aei.RunSpec{}); err != nil {
				t.Fatalf("%s=%s with explicit opt-in: %v", param, ns, err)
			}
		}
	}
	// An opt-in names the namespace: allowing one does not allow another.
	c := class()
	c.Spec.Parameters = map[string]string{"namespace": "kube-system"}
	c.Spec.Placement.ProtectedNamespaces = []string{"aei-system"}
	if err := CheckPlacement(c, plain{}, aei.RunSpec{}); err == nil {
		t.Fatal("opting into aei-system allowed kube-system")
	}
}

func TestCheckPlacementUsesResolvedPlacement(t *testing.T) {
	setManagerNamespace(t, "")
	// The template is not protected as written, but this run's app resolves it to
	// a protected namespace: a tenant-chosen app name must not pick the namespace.
	c := class()
	c.Spec.Parameters = map[string]string{"namespace": "{app}"}
	byApp := placer{func(s aei.RunSpec) aei.Placement { return aei.Placement{Namespace: s.App} }}
	if err := CheckPlacement(c, byApp, aei.RunSpec{App: "kube-system"}); !errors.Is(err, ErrPlacementNotPermitted) {
		t.Fatalf("app resolving to kube-system: err = %v", err)
	}
	if err := CheckPlacement(c, byApp, aei.RunSpec{App: "pyfer"}); err != nil {
		t.Fatalf("app resolving to its own namespace: %v", err)
	}
	// A provider that is not a Placer still has its literal parameters checked.
	if err := CheckPlacement(c, plain{}, aei.RunSpec{App: "kube-system"}); err != nil {
		t.Fatalf("a template is not checked as a literal: %v", err)
	}
}

func TestCheckPlacementServiceAccounts(t *testing.T) {
	setManagerNamespace(t, "")
	c := class()
	c.Spec.Parameters = map[string]string{"namespace": "aei-jobs"}
	if err := CheckPlacement(c, plain{}, aei.RunSpec{}); err != nil {
		t.Fatalf("default ServiceAccount: %v", err)
	}
	c.Spec.Parameters["serviceAccount"] = "default"
	if err := CheckPlacement(c, plain{}, aei.RunSpec{}); err != nil {
		t.Fatalf(`serviceAccount "default": %v`, err)
	}
	for _, sa := range []string{"aei-controller", "workload-identity"} {
		c.Spec.Parameters["serviceAccount"] = sa
		if err := CheckPlacement(c, plain{}, aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
			t.Fatalf("serviceAccount %q without opt-in: err = %v", sa, err)
		}
		c.Spec.Placement.ServiceAccounts = []string{sa}
		if err := CheckPlacement(c, plain{}, aei.RunSpec{}); err != nil {
			t.Fatalf("serviceAccount %q listed: %v", sa, err)
		}
		c.Spec.Placement.ServiceAccounts = nil
	}
	// A Placer's reported ServiceAccount counts even when the parameter is unset.
	delete(c.Spec.Parameters, "serviceAccount")
	sa := placer{func(aei.RunSpec) aei.Placement {
		return aei.Placement{Namespace: "aei-jobs", ServiceAccount: "aei-controller"}
	}}
	if err := CheckPlacement(c, sa, aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
		t.Fatalf("Placer ServiceAccount: err = %v", err)
	}
}

func TestAdmitChecksUseBeforePlacement(t *testing.T) {
	setManagerNamespace(t, "")
	c := class()
	c.Spec.Parameters = map[string]string{"namespace": "aei-system"}
	if err := Admit(c, plain{}, "team", "pyfer", aei.RunSpec{}); !errors.Is(err, ErrClassNotPermitted) {
		t.Fatalf("ungranted: err = %v, want ErrClassNotPermitted", err)
	}
	c.Spec.Tenants = []aeiv1.ClassTenant{{Namespace: "team", App: "pyfer"}}
	if err := Admit(c, plain{}, "team", "pyfer", aei.RunSpec{}); !errors.Is(err, ErrPlacementNotPermitted) {
		t.Fatalf("granted, protected placement: err = %v, want ErrPlacementNotPermitted", err)
	}
	c.Spec.Parameters["namespace"] = "aei-jobs"
	if err := Admit(c, plain{}, "team", "pyfer", aei.RunSpec{}); err != nil {
		t.Fatalf("granted, ordinary placement: %v", err)
	}
}
