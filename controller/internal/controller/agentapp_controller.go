package controller

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/classpolicy"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/launchercache"
)

// warmRequeue is how long the warming reconciler waits before retrying when the class
// is not yet present/configured or the provider's platform is still coming up.
const warmRequeue = 30 * time.Second

// AgentAppReconciler eagerly warms an app's durable infrastructure. When an AgentApp
// binds a provider class whose launcher is an aei.Warmer (the durable agent-substrate
// provider), it materializes the actor + golden snapshot ahead of the first run, so
// the first dispatch does not pay the cold start. For providers that create a per-run
// workload (no Warmer — the k8s-job and agent-sandbox providers) it is a no-op. It is
// purely an optimization: warming is idempotent, and a run still provisions lazily if
// it races ahead of warming.
//
// +kubebuilder:rbac:groups=agents.x-k8s.io,resources=agentapps,verbs=get;list;watch
type AgentAppReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// APIReader is the uncached reader (the manager's GetAPIReader) used to confirm
	// the class is unchanged right before warming. Nil reads through Client.
	APIReader client.Reader

	// build resolves the provider launcher for a class; nil uses the registry
	// (aei.Build), same as the run reconciler. Overridable in tests.
	build func(*aeiv1.AgentProviderClass) (aei.Launcher, error)

	// Launchers is the launcher cache, shared with the manager's other paths; nil
	// creates one for this reconciler from build.
	Launchers *launchercache.Cache

	mu sync.Mutex
}

// Reconcile warms the app's durable actor when its class's provider supports warming;
// otherwise it is a no-op. Failures requeue with backoff rather than failing the app —
// warming is best-effort, and the dispatch path still provisions lazily.
func (r *AgentAppReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var app aeiv1.AgentApp
	if err := r.Get(ctx, req.NamespacedName, &app); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// A durable actor is materialized from the app's image; nothing to warm without one.
	if app.Spec.Image == "" {
		return ctrl.Result{}, nil
	}
	class, err := r.resolveClass(ctx, app.Spec.ProviderClassName)
	if err != nil {
		// The class is often applied after the app; retry rather than fail.
		return ctrl.Result{RequeueAfter: warmRequeue}, nil
	}
	launcher, built, err := r.launcherFor(ctx, class)
	if err != nil {
		return ctrl.Result{RequeueAfter: warmRequeue}, nil
	}
	// Resolve the class again, from the API server, before warming: one deleted,
	// recreated, edited or terminating since it was resolved must not provision
	// with the settings it had then. This runs for per-run providers too, so a
	// launcher just cached for a class that has gone is retired again. The check
	// holds the launcher open until Warm returns, so it is not closed under it.
	reader := client.Reader(r.Client)
	if r.APIReader != nil {
		reader = r.APIReader
	}
	release, err := r.launcherCache().Lease(ctx, reader, app.Spec.ProviderClassName, built)
	if err != nil {
		return ctrl.Result{}, err
	}
	defer release()
	warmer, ok := launcher.(aei.Warmer)
	if !ok {
		return ctrl.Result{}, nil // a per-run provider: nothing to pre-provision
	}
	spec := aei.RunSpec{App: app.Name, AppNamespace: app.Namespace, Image: app.Spec.Image}
	// Warming places the app's image just as a dispatch would, so it is held to the
	// same class use and placement policy. A refusal retries, as the class may
	// not yet list the app.
	if err := classpolicy.Admit(class, launcher, app.Namespace, app.Name, spec); err != nil {
		log.FromContext(ctx).Info("agent app warm refused by class policy",
			"app", app.Namespace+"/"+app.Name, "reason", err.Error())
		return ctrl.Result{RequeueAfter: warmRequeue}, nil
	}
	// The provider answered the placement check while the lease held the launcher
	// open, but the class may have changed during that call (a tenant revoked, a
	// placement withdrawn): check this exact launcher's class again right before
	// provisioning, keeping the lease.
	if err := r.launcherCache().Recheck(ctx, reader, app.Spec.ProviderClassName, built); err != nil {
		return ctrl.Result{}, err
	}
	if err := warmer.Warm(ctx, spec); err != nil {
		// Transient (e.g. the substrate platform or its RBAC is not ready yet); retry.
		log.FromContext(ctx).Info("agent app warm deferred",
			"app", app.Namespace+"/"+app.Name, "class", class.Name, "err", err.Error())
		return ctrl.Result{RequeueAfter: warmRequeue}, nil
	}
	return ctrl.Result{}, nil
}

// resolveClass gets the named class, or the cluster default when the app names
// none. A class being deleted is unavailable. A lookup the cache fails is
// confirmed against the API server.
func (r *AgentAppReconciler) resolveClass(ctx context.Context, name string) (*aeiv1.AgentProviderClass, error) {
	return launchercache.ResolveConfirmed(ctx, r.Client, r.APIReader, name)
}

// launcherFor returns the provider built from this exact class (its UID and spec,
// so an edited or recreated class gets a new one) and the fingerprint it was
// built from.
func (r *AgentAppReconciler) launcherFor(ctx context.Context, class *aeiv1.AgentProviderClass) (aei.Launcher, launchercache.Fingerprint, error) {
	return r.launcherCache().Get(ctx, class)
}

func (r *AgentAppReconciler) launcherCache() *launchercache.Cache {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.Launchers == nil {
		r.Launchers = launchercache.New(r.build) // nil build: the registry
	}
	return r.Launchers
}

// SetupWithManager registers the warming reconciler on AgentApp events.
func (r *AgentAppReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&aeiv1.AgentApp{}).Named("agentapp-warm").Complete(r)
}
