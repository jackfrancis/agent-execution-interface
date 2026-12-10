// Package controller holds the AEI reference reconciler: it implements the
// declarative surface (AgentRun / AgentProviderClass) by resolving the class to a
// provider and driving the run through the very same control.Plane an embedded Go
// app uses. The CRD surface is therefore a thin projection, not a second engine —
// which is exactly the design's intent (docs/design.md, the declarative surface).
package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/control"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/admission"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/classpolicy"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/identity"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/launchercache"
)

// +kubebuilder:rbac:groups=agents.x-k8s.io,resources=agentruns,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=agents.x-k8s.io,resources=agentruns/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agents.x-k8s.io,resources=agentproviderclasses,verbs=get;list;watch

// AgentRunReconciler reconciles AgentRun objects. It holds one shared control
// plane (broker + completion registry + ABI server) and resolves a provider per
// AgentProviderClass, dispatching through Plane.Run.
type AgentRunReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// Plane is the shared control plane; the manager serves Plane.Handler() so
	// runtimes can call /complete, /redeem, /vend.
	Plane *control.Plane
	// APIReader is the uncached reader (the manager's GetAPIReader) used to confirm
	// a run's provider class is unchanged right before the run is dispatched and
	// again right before it starts. Nil reads through Client, which in a manager
	// is the informer cache and can briefly miss an edit the API server has
	// already committed.
	APIReader client.Reader
	// Launchers is the launcher cache, shared with the manager's other paths; nil
	// creates one for this reconciler.
	Launchers *launchercache.Cache

	mu       sync.Mutex
	inflight map[types.UID]bool
}

// Reconcile drives an AgentRun to a terminal phase: resolve its class, build the
// provider, dispatch, and (asynchronously) record the outcome. It is level-based
// and dispatches each run exactly once (an in-memory guard; reference-grade,
// single-replica).
func (r *AgentRunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var run aeiv1.AgentRun
	if err := r.Get(ctx, req.NamespacedName, &run); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if run.Status.Phase == aeiv1.PhaseSucceeded || run.Status.Phase == aeiv1.PhaseFailed {
		return ctrl.Result{}, nil
	}
	if !r.claim(run.UID) {
		return ctrl.Result{}, nil // a dispatch for this run is already in flight
	}
	dispatched := false
	defer func() {
		if !dispatched {
			r.release(run.UID)
		}
	}()

	// A requirement value the API does not define fails the run on its own spec,
	// before the class is read or a launcher built for it.
	if err := admission.ValidateRequirements(run.Spec.Requirements); err != nil {
		return ctrl.Result{}, r.fail(ctx, &run, admission.ReasonInvalidRequirements, err)
	}
	class, err := r.resolveClass(ctx, run.Spec.ProviderClassName)
	if err != nil {
		if !launchercache.Unavailable(err) {
			// The class could not be read (the API server unreachable or
			// overloaded): retry, rather than fail the run over it.
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.fail(ctx, &run, "ClassResolutionFailed", err)
	}
	// The class's tenants must include this namespace before anything else about
	// the class applies, whatever identity the run requests (none included).
	if err := classpolicy.AuthorizeUse(class, run.Namespace, ""); err != nil {
		ctrl.LoggerFrom(ctx).Info("provider class use refused", "reason", err.Error())
		return ctrl.Result{}, r.reject(ctx, &run, class, "ClassNotPermitted", classpolicy.Tenant(err))
	}
	spec := toRunSpec(&run, class)
	// Admit isolation before anything is dispatched: a run that cannot get the
	// isolation it names must fail, not run under the default runtime.
	if err := class.CheckIsolation(spec.Isolation, run.Spec.Requirements.Isolation); err != nil {
		return ctrl.Result{}, r.reject(ctx, &run, class, "IsolationNotSatisfied", err)
	}
	if err := identity.Authorize(class, run.Namespace, "", spec.Identity); err != nil {
		if errors.Is(err, identity.ErrMalformedGrant) {
			ctrl.LoggerFrom(ctx).Error(err, "invalid provider class identity grant", "class", class.Name, "namespace", run.Namespace, "app", "")
			err = errors.New("identity not authorized")
		}
		return ctrl.Result{}, r.reject(ctx, &run, class, "IdentityNotAuthorized", err)
	}
	built, err := r.launcherFor(ctx, class)
	if err != nil {
		if ctx.Err() != nil {
			return ctrl.Result{}, err // canceled while waiting on a retiring launcher
		}
		return ctrl.Result{}, r.reject(ctx, &run, class, "ProviderBuildFailed", err)
	}
	// A lifecycle requirement may wait on the provider, and a lookup that times
	// out returns before the check below. Confirm the launcher first, so one built
	// from an obsolete copy of the class (deleted since it was read) is retired
	// rather than left cached by a reconcile that gives up.
	if admission.Constrained(run.Spec.Requirements) {
		if err := r.launcherCache().Recheck(ctx, r.classReader(), run.Spec.ProviderClassName, built.Fingerprint); err != nil {
			return ctrl.Result{}, err
		}
	}
	// Admit the runtime lifecycle before dispatch, against what this built
	// launcher declares (never another launcher of the class): a run that requires
	// a runtime of its own must not land in a standing, shared actor.
	// A lifecycle that cannot be read yet is not a mismatch: leave the run
	// undispatched and unfailed, and let the error requeue it with backoff.
	lifecycleErr := admission.CheckLifecycle(ctx, class, built.Lifecycle, run.Spec.Requirements)
	lifecycleReason := ""
	if lifecycleErr != nil {
		lifecycleReason = admission.ReasonInvalidRequirements
		var ae *admission.Error
		if errors.As(lifecycleErr, &ae) {
			if ae.Temporary {
				return ctrl.Result{}, lifecycleErr
			}
			lifecycleReason = ae.Reason
		}
		if lifecycleReason == admission.ReasonInvalidRequirements {
			return ctrl.Result{}, r.fail(ctx, &run, lifecycleReason, lifecycleErr) // the run's own spec; no class involved
		}
	}
	startLease := func(ctx context.Context) (func(), error) {
		return r.launcherCache().Lease(ctx, r.classReader(), run.Spec.ProviderClassName, built.Fingerprint)
	}
	// This check is a short lease of its own: it holds the launcher open while the
	// provider reports the run's placement below, so a concurrent retirement cannot
	// close it under that call. The lease is released when the call returns, or
	// panics.
	release, err := startLease(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	err = func() error {
		defer release()
		return classpolicy.CheckPlacement(class, built.Launcher, spec)
	}()
	if err != nil {
		// reject confirms the class again first: it may have been corrected while
		// the provider answered, and the run must not fail for good over that.
		ctrl.LoggerFrom(ctx).Error(err, "provider class placement refused", "namespace", run.Namespace)
		return ctrl.Result{}, r.reject(ctx, &run, class, "PlacementNotPermitted", classpolicy.Tenant(err))
	}
	// Resolve the class again, from the API server, before acting on the checks
	// above: one deleted, recreated, edited or terminating since must not run with
	// the settings it had then, nor fail the run for them. This runs after the
	// lifecycle lookup and the placement callback, either of which can take a
	// while, and checks the exact launcher that answered them, so neither an
	// admission nor a rejection is acted on once that launcher is retired (even by
	// an edit rolled back to the same spec), and a class edited during the
	// placement callback is admitted again rather than marked Running. Requeue,
	// so the next reconcile admits the run against the class as it is now. The
	// same check runs again when the run leaves the plane's queue to start; a
	// change in between fails the run. That check also holds the launcher open
	// until the run's last provider call.
	if err := r.launcherCache().Recheck(ctx, r.classReader(), run.Spec.ProviderClassName, built.Fingerprint); err != nil {
		return ctrl.Result{}, err
	}
	if lifecycleErr != nil {
		return ctrl.Result{}, r.fail(ctx, &run, lifecycleReason, lifecycleErr)
	}

	run.Status.Phase = aeiv1.PhaseRunning
	run.Status.Handle = aeiv1.HandleStatus{Provider: class.Spec.Provider, Ref: string(run.UID)}
	apimeta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type: "Dispatched", Status: metav1.ConditionTrue, Reason: "Dispatched",
		Message: "dispatched to provider " + class.Spec.Provider, ObservedGeneration: run.Generation,
	})
	if err := r.Status().Update(ctx, &run); err != nil {
		return ctrl.Result{}, err
	}

	go r.runAndReport(req.NamespacedName, built.Launcher, spec, class.Name, startLease)
	dispatched = true
	return ctrl.Result{}, nil
}

// runAndReport drives the run to completion through the shared plane (blocking:
// it races the callback, the watch, and the deadline) and records the terminal
// outcome on the AgentRun's status, retrying on write conflicts. className is the
// launcher's provider class, its stable identity for the plane's per-provider
// credential-check bound. startLease runs when the run leaves the plane's queue,
// before its credential is minted; an error fails the run without starting it,
// and the lease it takes is released after the run's last provider call.
func (r *AgentRunReconciler) runAndReport(nn types.NamespacedName, launcher aei.Launcher, spec aei.RunSpec, className string, startLease func(context.Context) (func(), error)) {
	res, _ := r.Plane.RunWithOptions(context.Background(), launcher, spec, control.WithProviderClass(className), control.WithStartLease(startLease))

	_ = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var run aeiv1.AgentRun
		if err := r.Get(context.Background(), nn, &run); err != nil {
			return client.IgnoreNotFound(err)
		}
		if run.Status.Phase == aeiv1.PhaseSucceeded || run.Status.Phase == aeiv1.PhaseFailed {
			return nil // already finalized
		}
		reason := "CallbackReceived"
		if res.Err != nil {
			run.Status.Phase, reason = aeiv1.PhaseFailed, "RunFailed"
		} else {
			run.Status.Phase = aeiv1.PhaseSucceeded
		}
		run.Status.ResultRef = res.ResultRef
		run.Status.Timing = toTimingStatus(res.Timing)
		cond := metav1.Condition{Type: "Finished", Status: metav1.ConditionTrue, Reason: reason, ObservedGeneration: run.Generation}
		if res.Err != nil {
			cond.Message = res.Err.Error()
		}
		apimeta.SetStatusCondition(&run.Status.Conditions, cond)
		return r.Status().Update(context.Background(), &run)
	})
}

// resolveClass fetches the named AgentProviderClass, or the cluster default when
// the name is empty. A class being deleted is unavailable. A lookup the cache
// fails is confirmed against the API server before the run is failed for it, and
// the run is failed only if that says the class is absent or being deleted
// (launchercache.Unavailable).
func (r *AgentRunReconciler) resolveClass(ctx context.Context, name string) (*aeiv1.AgentProviderClass, error) {
	c, err := launchercache.ResolveConfirmed(ctx, r.Client, r.APIReader, name)
	if err != nil && name != "" {
		return nil, fmt.Errorf("provider class %q: %w", name, err)
	}
	return c, err
}

// classReader is where the final class checks read: the API server when set.
func (r *AgentRunReconciler) classReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// launcherFor returns the provider built from this exact class (its UID and spec,
// so an edited or recreated class gets a new one), with the fingerprint it was
// built from and its declared lifecycle.
func (r *AgentRunReconciler) launcherFor(ctx context.Context, class *aeiv1.AgentProviderClass) (launchercache.Built, error) {
	return r.launcherCache().Lookup(ctx, class)
}

func (r *AgentRunReconciler) launcherCache() *launchercache.Cache {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.Launchers == nil {
		r.Launchers = launchercache.New(nil)
	}
	return r.Launchers
}

// reject fails the run for a decision made against class, once the API server
// confirms class is still current. class came from the informer cache, which can
// briefly hold an obsolete copy (a provider name, tenant, grant or placement
// already corrected), and a run must not be failed for good over what only that
// copy says. If the class has changed, or the API server cannot be read, the error
// is returned instead, and the run is admitted again on its requeue against the
// class as it is then.
func (r *AgentRunReconciler) reject(ctx context.Context, run *aeiv1.AgentRun, class *aeiv1.AgentProviderClass, reason string, cause error) error {
	fp, err := launchercache.Of(class)
	if err == nil {
		err = launchercache.Recheck(ctx, r.classReader(), run.Spec.ProviderClassName, fp)
	}
	if err != nil {
		return err
	}
	return r.fail(ctx, run, reason, cause)
}

func (r *AgentRunReconciler) fail(ctx context.Context, run *aeiv1.AgentRun, reason string, cause error) error {
	run.Status.Phase = aeiv1.PhaseFailed
	apimeta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type: "Finished", Status: metav1.ConditionTrue, Reason: reason,
		Message: cause.Error(), ObservedGeneration: run.Generation,
	})
	return r.Status().Update(ctx, run)
}

func (r *AgentRunReconciler) claim(uid types.UID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.inflight[uid] {
		return false
	}
	r.inflight[uid] = true
	return true
}

func (r *AgentRunReconciler) release(uid types.UID) {
	r.mu.Lock()
	delete(r.inflight, uid)
	r.mu.Unlock()
}

// SetupWithManager registers the reconciler and initializes its in-memory state.
func (r *AgentRunReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.inflight == nil {
		r.inflight = map[types.UID]bool{}
	}
	if r.Launchers == nil {
		r.Launchers = launchercache.New(nil)
	}
	return ctrl.NewControllerManagedBy(mgr).For(&aeiv1.AgentRun{}).Named("agentrun").Complete(r)
}

func toRunSpec(run *aeiv1.AgentRun, class *aeiv1.AgentProviderClass) aei.RunSpec {
	return aei.RunSpec{
		ID:         string(run.UID),
		TaskRef:    run.Spec.TaskRef,
		Image:      run.Spec.Image,
		Parameters: run.Spec.Parameters,
		Isolation:  class.ResolveIsolation(run.Spec.IsolationClass),
		Identity: aei.IdentityRequest{
			Subject:  run.Spec.Identity.Subject,
			Scopes:   run.Spec.Identity.Scopes,
			Audience: run.Spec.Identity.Audience,
		},
		Deadline:     control.DeadlineFromSeconds(run.Spec.TimeoutSeconds),
		AppNamespace: run.Namespace,
		Session:      run.Spec.Session,
		Metadata: map[string]string{
			"agents.x-k8s.io/namespace": run.Namespace,
			"agents.x-k8s.io/name":      run.Name,
		},
	}
}

func toTimingStatus(t aei.Timing) aeiv1.TimingStatus {
	return aeiv1.TimingStatus{
		ProvisioningSeconds: t.ProvisioningSeconds,
		RuntimeSeconds:      t.RuntimeSeconds,
		ModelSeconds:        t.ModelSeconds,
		ModelCalls:          t.ModelCalls,
		ToolCalls:           t.ToolCalls,
	}
}
