package aei

// Placement is where a provider would put a run's workload on a Kubernetes cluster:
// the namespace it lands in and the ServiceAccount its pod runs as ("" for the
// namespace's default ServiceAccount).
type Placement struct {
	Namespace      string
	ServiceAccount string
	// Known reports that Namespace and ServiceAccount are where the run's
	// workload executes, because the provider itself creates it there. A provider
	// that hands the run to a workload it did not create, or cannot otherwise
	// tell, leaves it false, and a platform must treat the placement as unverified.
	Known bool
}

// Placer is the optional capability of a provider that can report where it places
// each run's workload. Placement reports, with no side effects, where Dispatch or
// Launch would put spec — after any per-run expansion of the provider's placement
// settings, such as an "{app}" namespace template — so a platform can refuse a
// placement before anything is created. A known placement must agree with what
// Dispatch and Launch actually do.
type Placer interface {
	Launcher
	Placement(spec RunSpec) Placement
}
