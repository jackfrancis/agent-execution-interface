// Package classpolicy enforces an AgentProviderClass's administrator-owned use and
// placement policy at every Kubernetes tenant ingress (AgentRun reconcile, AgentApp
// dispatch and AgentApp warming), before a tenant's image is placed anywhere.
//
// It is separate from identity grants (package identity): a grant bounds the
// identity a run may request, while this policy decides whether a tenant may use
// the class at all, and where the class may put the tenant's workload. It applies
// to every run, including one that requests no identity.
package classpolicy

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

// Wildcard in a ClassTenant's namespace or app matches any value.
const Wildcard = "*"

// ErrClassNotPermitted is returned when the class's tenants do not include the
// run's namespace/app. ErrPlacementNotPermitted is returned when the class would
// place the run somewhere the class has not explicitly opted into. Their text is
// safe to show a tenant: it names neither the class nor where it places runs.
var (
	ErrClassNotPermitted     = errors.New("provider class is not available to this namespace/app")
	ErrPlacementNotPermitted = errors.New("provider class placement is not permitted for tenant runs")
)

// Refusal is a policy refusal: Unwrap gives the tenant-safe error, and Error the
// operator detail (class, namespace, app, placement) to log.
type Refusal struct {
	tenant error
	detail string
}

func (r *Refusal) Error() string { return r.tenant.Error() + ": " + r.detail }
func (r *Refusal) Unwrap() error { return r.tenant }

// Tenant returns the error to show the tenant for err: the bare sentinel for a
// Refusal, else err itself.
func Tenant(err error) error {
	var r *Refusal
	if errors.As(err, &r) {
		return r.tenant
	}
	return err
}

// baseProtected are namespaces no tenant run is placed in unless the class lists
// them in spec.placement.protectedNamespaces. The controller's own namespace is
// added at run time (ManagerNamespace).
var baseProtected = []string{"aei-system", "kube-system", "kube-public", "kube-node-lease"}

// placementParams are the class parameters that name the namespace a provider puts
// a tenant's workload in, and serviceAccountParam the one naming its ServiceAccount.
// They are checked as written, in addition to what an aei.Placer reports for the
// run, so a provider that is not a Placer is still covered when its value is a
// literal.
var placementParams = []string{"namespace", "templateNamespace"}

const serviceAccountParam = "serviceAccount"

// AuthorizeUse checks that the class's tenants include namespace/app. app is ""
// for a declarative AgentRun. It applies whatever identity the run requests.
func AuthorizeUse(class *aeiv1.AgentProviderClass, namespace, app string) error {
	if class == nil || namespace == "" {
		return fmt.Errorf("class use authorization requires a class and namespace")
	}
	for _, t := range class.Spec.Tenants {
		if t.Namespace != Wildcard && t.Namespace != namespace {
			continue
		}
		if t.App == Wildcard || t.App == app {
			return nil
		}
	}
	if len(class.Spec.Tenants) == 0 {
		return &Refusal{ErrClassNotPermitted, fmt.Sprintf("class %q lists no tenants, so it refuses %s/%s", class.Name, namespace, app)}
	}
	return &Refusal{ErrClassNotPermitted, fmt.Sprintf("class %q does not list tenant %s/%s", class.Name, namespace, app)}
}

// CheckPlacement refuses a class that would put spec's workload in a protected
// namespace, or under a named ServiceAccount, that the class does not explicitly
// allow in spec.placement. It checks the class's placement parameters as written,
// and, when launcher is an aei.Placer, where the launcher reports it would place
// this run (an "{app}" namespace template expanded for the run's app).
func CheckPlacement(class *aeiv1.AgentProviderClass, launcher aei.Launcher, spec aei.RunSpec) error {
	if class == nil {
		return fmt.Errorf("placement check requires a class")
	}
	var namespaces, serviceAccounts []string
	for _, p := range placementParams {
		if v := strings.TrimSpace(class.Spec.Parameters[p]); v != "" && !strings.Contains(v, "{") {
			namespaces = append(namespaces, v)
		}
	}
	if v := strings.TrimSpace(class.Spec.Parameters[serviceAccountParam]); v != "" {
		serviceAccounts = append(serviceAccounts, v)
	}
	if placer, ok := launcher.(aei.Placer); ok {
		p := placer.Placement(spec)
		if p.Namespace != "" {
			namespaces = append(namespaces, p.Namespace)
		}
		if p.ServiceAccount != "" {
			serviceAccounts = append(serviceAccounts, p.ServiceAccount)
		}
	}
	allowNS := class.Spec.Placement.ProtectedNamespaces
	for _, ns := range namespaces {
		if IsProtectedNamespace(ns) && !slices.Contains(allowNS, ns) {
			return &Refusal{ErrPlacementNotPermitted, fmt.Sprintf("class %q places runs in protected namespace %q, which spec.placement.protectedNamespaces does not list", class.Name, ns)}
		}
	}
	for _, sa := range serviceAccounts {
		if sa != "default" && !slices.Contains(class.Spec.Placement.ServiceAccounts, sa) {
			return &Refusal{ErrPlacementNotPermitted, fmt.Sprintf("class %q runs tenant pods as ServiceAccount %q, which spec.placement.serviceAccounts does not list", class.Name, sa)}
		}
	}
	return nil
}

// Admit applies AuthorizeUse and then CheckPlacement.
func Admit(class *aeiv1.AgentProviderClass, launcher aei.Launcher, namespace, app string, spec aei.RunSpec) error {
	if err := AuthorizeUse(class, namespace, app); err != nil {
		return err
	}
	return CheckPlacement(class, launcher, spec)
}

// IsProtectedNamespace reports whether ns is one AEI does not place tenant runs in
// by default: the control-plane and Kubernetes system namespaces, and the
// controller's own namespace.
func IsProtectedNamespace(ns string) bool {
	if slices.Contains(baseProtected, ns) {
		return true
	}
	m := ManagerNamespace()
	return m != "" && ns == m
}

// managerNamespace finds the namespace the controller runs in: POD_NAMESPACE, else
// the namespace of the ServiceAccount token Kubernetes mounts in its pod. Outside a
// pod it is "", and only the fixed protected namespaces apply. A variable so tests
// can replace it.
var managerNamespace = sync.OnceValue(func() string {
	if ns := strings.TrimSpace(os.Getenv("POD_NAMESPACE")); ns != "" {
		return ns
	}
	b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
})

// ManagerNamespace is the controller's own namespace, or "" when it cannot tell.
func ManagerNamespace() string { return managerNamespace() }
