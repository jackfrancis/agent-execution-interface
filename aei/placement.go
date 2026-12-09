package aei

// Placement is where a provider would put a run's workload on a Kubernetes cluster:
// the namespace it lands in and the ServiceAccount its pod runs as ("" for the
// namespace's default ServiceAccount).
type Placement struct {
	Namespace      string
	ServiceAccount string
}

// Placer is the optional capability of a provider that places each run's workload
// in a Kubernetes namespace. Placement reports, with no side effects, where
// Dispatch or Launch would put spec — after any per-run expansion of the
// provider's placement settings, such as an "{app}" namespace template — so a
// platform can refuse a placement before anything is created. It must agree with
// what Dispatch and Launch actually do.
type Placer interface {
	Launcher
	Placement(spec RunSpec) Placement
}
