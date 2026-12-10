package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// AgentProviderClassSpec is the admin's binding of a class name to a provider and
// its policy — the indirection that makes an AgentRun portable across clusters
// (docs/design.md). The app references the class by name; the admin owns what it
// maps to.
type AgentProviderClassSpec struct {
	// Provider is the registered driver that backs this class (e.g. "k8s-job",
	// "agent-sandbox", "kagent").
	// +kubebuilder:validation:MinLength=1
	Provider string `json:"provider"`

	// Parameters are driver-specific knobs (endpoint, image, namespace, control
	// URL, …) passed to the provider at build time.
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`

	// DefaultIsolationClass is applied when an AgentRun omits an isolationClass.
	// +optional
	DefaultIsolationClass string `json:"defaultIsolationClass,omitempty"`

	// IdentityIssuer names where per-run credentials are minted (e.g. an HMAC key
	// ref or a SPIFFE trust domain).
	// +optional
	IdentityIssuer string `json:"identityIssuer,omitempty"`

	// IdentityGrants are administrator-approved identity ceilings for each
	// namespace/app using this class. A grant with no app applies only to
	// declarative AgentRuns in that namespace, not to AgentApps.
	// +optional
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=app
	IdentityGrants []IdentityGrant `json:"identityGrants,omitempty"`

	// Tenants are the namespaces and AgentApps allowed to use this class at all,
	// whatever identity their runs request; identityGrants then bound that
	// identity. A class with no tenants refuses every tenant run, both AgentRuns
	// and AgentApp dispatches, so a new or upgraded class is usable only once an
	// administrator lists who may use it.
	// +optional
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=app
	Tenants []ClassTenant `json:"tenants,omitempty"`

	// Placement is where an administrator explicitly allows this class to put
	// tenant runs that AEI otherwise refuses: in a protected namespace, or under a
	// named ServiceAccount.
	// +optional
	Placement ClassPlacement `json:"placement,omitempty"`

	// QueueName defers admission/quota to Kueue (docs/design.md, composition).
	// +optional
	QueueName string `json:"queueName,omitempty"`

	// Capabilities are the semantics this class advertises (ASYNC, PULL_CREDENTIAL,
	// DURABLE, …), verified by conformance and matched against AgentRun requirements.
	// +optional
	Capabilities []string `json:"capabilities,omitempty"`
}

// IdentityGrant bounds the identity a tenant run may request. The class is
// cluster-scoped and must be writable only by administrators; an AgentApp's
// tenant-editable ceiling can narrow this grant but cannot widen it.
type IdentityGrant struct {
	// Namespace is the run's Kubernetes namespace (required).
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`

	// App is the AgentApp name. Omitted defaults to empty for declarative AgentRuns.
	// +optional
	// +kubebuilder:default=""
	App string `json:"app,omitempty"`

	// Audiences are exact permitted run-credential audiences.
	// +optional
	// +kubebuilder:validation:items:MinLength=1
	Audiences []string `json:"audiences,omitempty"`

	// MaxScopes is the maximum set of scopes the run may request.
	// +optional
	// +kubebuilder:validation:items:MinLength=1
	MaxScopes []string `json:"maxScopes,omitempty"`

	// Subjects are exact delegated principals this app may assert. An explicit
	// empty string authorizes a workload-only token with no subject.
	// +optional
	Subjects []string `json:"subjects,omitempty"`

	// SubjectPrefixes are literal string prefixes, not principal components:
	// "github:user" also matches "github:user-admin"; use "github:user/" for a subtree.
	// The administrator must trust the app to validate delegation within them.
	// +optional
	// +kubebuilder:validation:items:MinLength=1
	SubjectPrefixes []string `json:"subjectPrefixes,omitempty"`
}

// ClassTenant is one namespace/app allowed to use a provider class.
type ClassTenant struct {
	// Namespace is the tenant run's Kubernetes namespace, or "*" for every
	// namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^(\*|[a-z0-9]([-a-z0-9]*[a-z0-9])?)$`
	Namespace string `json:"namespace"`

	// App is the AgentApp name. Empty (the default) allows only declarative
	// AgentRuns in the namespace, which have no app; "*" allows every AgentApp in
	// the namespace and its declarative AgentRuns.
	// +optional
	// +kubebuilder:default=""
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^(\*|[a-z0-9]([-a-z0-9.]*[a-z0-9])?)?$`
	App string `json:"app,omitempty"`
}

// ClassPlacement is an administrator's explicit opt-in to placements AEI refuses
// for tenant runs by default.
type ClassPlacement struct {
	// ProtectedNamespaces are protected namespaces this class may place tenant runs
	// in. AEI refuses to place a tenant run in aei-system, kube-system,
	// kube-public, kube-node-lease or the controller's own namespace unless that
	// namespace is listed here by name.
	// +optional
	// +listType=set
	// +kubebuilder:validation:items:MinLength=1
	ProtectedNamespaces []string `json:"protectedNamespaces,omitempty"`

	// ServiceAccounts are ServiceAccount names this class may run tenant pods as.
	// AEI cannot see what a ServiceAccount is bound to (RBAC, a cloud workload
	// identity), so a class whose placement names one, rather than leaving the
	// namespace's default, refuses tenant runs unless the name is listed here.
	// +optional
	// +listType=set
	// +kubebuilder:validation:items:MinLength=1
	ServiceAccounts []string `json:"serviceAccounts,omitempty"`

	// AllowUnverified admits tenant runs whose execution placement AEI cannot
	// verify: a provider that hands runs to workloads it does not create (the
	// agent-substrate provider's standing actors), or a templated namespace
	// parameter the provider cannot resolve per run. AEI then checks only the
	// class's placement parameters as written. Without it such runs are refused.
	// +optional
	AllowUnverified bool `json:"allowUnverified,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=apc
// +kubebuilder:printcolumn:name="Provider",type=string,JSONPath=`.spec.provider`

// AgentProviderClass binds a class name to a provider and its policy
// (cluster-scoped, mirroring StorageClass/RuntimeClass).
type AgentProviderClass struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec AgentProviderClassSpec `json:"spec,omitempty"`
}

// +kubebuilder:object:root=true

// AgentProviderClassList is a list of AgentProviderClass.
type AgentProviderClassList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentProviderClass `json:"items"`
}

// IsDefaultClassAnnotation marks the cluster-default provider class, used when an
// AgentRun omits providerClassName.
const IsDefaultClassAnnotation = "agents.x-k8s.io/is-default-class"
