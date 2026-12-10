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
// allow in spec.placement. It checks the class's placement parameters as written
// and, when launcher is an aei.Placer, where the launcher reports it would place
// this run (an "{app}" namespace template expanded for the run's app).
//
// A placement AEI cannot verify is refused unless spec.placement.allowUnverified
// is set: a Placer that reports an unknown placement, or any provider that does
// not report its placement at all (it may choose a namespace internally, whatever
// its parameters say). A Placer that reports it runs nothing on the cluster
// (OffCluster) needs no opt-in.
func CheckPlacement(class *aeiv1.AgentProviderClass, launcher aei.Launcher, spec aei.RunSpec) error {
	if class == nil {
		return fmt.Errorf("placement check requires a class")
	}
	allow := class.Spec.Placement
	var namespaces, serviceAccounts []string
	for _, p := range placementParams {
		// A templated value ("{app}") is checked as the provider resolves it.
		if v := strings.TrimSpace(class.Spec.Parameters[p]); v != "" && !strings.Contains(v, "{") {
			namespaces = append(namespaces, v)
		}
	}
	if v := strings.TrimSpace(class.Spec.Parameters[serviceAccountParam]); v != "" {
		serviceAccounts = append(serviceAccounts, v)
	}
	placer, isPlacer := launcher.(aei.Placer)
	switch {
	case !isPlacer:
		if !allow.AllowUnverified {
			return &Refusal{ErrPlacementNotPermitted, fmt.Sprintf("class %q uses a provider that does not report where it places runs, and spec.placement.allowUnverified is not set", class.Name)}
		}
	default:
		p := placer.Placement(spec)
		if p.OffCluster {
			break
		}
		if !p.Known || p.Namespace == "" {
			if !allow.AllowUnverified {
				return &Refusal{ErrPlacementNotPermitted, fmt.Sprintf("class %q uses a provider that cannot verify where it runs this run, and spec.placement.allowUnverified is not set", class.Name)}
			}
			break
		}
		namespaces = append(namespaces, p.Namespace)
		if p.ServiceAccount != "" {
			serviceAccounts = append(serviceAccounts, p.ServiceAccount)
		}
	}
	for _, ns := range namespaces {
		protected, err := IsProtectedNamespace(ns)
		if err != nil {
			return &Refusal{ErrPlacementNotPermitted, err.Error()}
		}
		if protected && !slices.Contains(allow.ProtectedNamespaces, ns) {
			return &Refusal{ErrPlacementNotPermitted, fmt.Sprintf("class %q places runs in protected namespace %q, which spec.placement.protectedNamespaces does not list", class.Name, ns)}
		}
	}
	for _, sa := range serviceAccounts {
		if sa != "default" && !slices.Contains(allow.ServiceAccounts, sa) {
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
// controller's own namespace. It fails when the controller runs in a cluster but
// cannot tell its own namespace, so that protection is never silently dropped.
func IsProtectedNamespace(ns string) (bool, error) {
	if slices.Contains(baseProtected, ns) {
		return true, nil
	}
	m, err := ManagerNamespace()
	if err != nil {
		return false, err
	}
	return m != "" && ns == m, nil
}

// serviceAccountNamespaceFile is where Kubernetes mounts the pod's namespace with
// its ServiceAccount token.
const serviceAccountNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// discoverManagerNamespace finds the namespace the controller runs in: POD_NAMESPACE
// (the install sets it from the pod's metadata.namespace), else the namespace file
// mounted with the pod's ServiceAccount token. Outside a cluster (no
// KUBERNETES_SERVICE_HOST) it is "", and only the fixed protected namespaces apply.
// Inside one, failing to find it is an error.
func discoverManagerNamespace(getenv func(string) string, readFile func(string) ([]byte, error)) (string, error) {
	if ns := strings.TrimSpace(getenv("POD_NAMESPACE")); ns != "" {
		return ns, nil
	}
	b, err := readFile(serviceAccountNamespaceFile)
	if ns := strings.TrimSpace(string(b)); err == nil && ns != "" {
		return ns, nil
	}
	if getenv("KUBERNETES_SERVICE_HOST") == "" {
		return "", nil
	}
	return "", errors.New("cannot determine the controller's own namespace to protect it: set POD_NAMESPACE from the pod's metadata.namespace (the stock install does)")
}

// managerNamespace caches discoverManagerNamespace for the process. A variable so
// tests can replace it.
var managerNamespace = sync.OnceValues(func() (string, error) {
	return discoverManagerNamespace(os.Getenv, os.ReadFile)
})

// ManagerNamespace is the controller's own namespace: "" outside a cluster, and an
// error inside one when it cannot be found. The manager checks it at startup.
func ManagerNamespace() (string, error) { return managerNamespace() }
