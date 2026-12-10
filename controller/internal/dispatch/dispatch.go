// Package dispatch is the AEI data-plane: the scalable app path that replaces a
// per-run AgentRun object with a single call. An app POSTs /dispatch; the handler
// authenticates the caller's workload identity (TokenReview — no shared secret),
// authorizes it against the AgentApp it dispatches as, mints a bounded run
// credential, and submits through the shared control.Plane. Completion is read
// back with GET /runs/{id}. One AgentApp fronts thousands of runs, so etcd holds
// one object per app, not one per run (docs/dispatch-plane.md).
//
// It lives in the controller module (not control/) because caller authentication
// and class resolution need client-go and the CRD types, which the control plane
// deliberately does not import.
package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"

	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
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

// Caller is the authenticated workload identity of a dispatch request.
type Caller struct {
	Namespace, ServiceAccount string
	// ServiceAccountUID is the UID of the caller's ServiceAccount, as TokenReview
	// reported it; empty when the authenticator does not know it.
	ServiceAccountUID string
}

// +kubebuilder:rbac:groups=agents.x-k8s.io,resources=agentapps,verbs=get;list;watch
// +kubebuilder:rbac:groups=authentication.k8s.io,resources=tokenreviews,verbs=create
// +kubebuilder:rbac:groups="",resources=namespaces;serviceaccounts,verbs=get

// Authenticator validates a bearer token and returns the caller's workload
// identity. The reference implementation (NewTokenReviewer) calls the Kubernetes
// TokenReview API for the dispatch audience, so the dispatch endpoint trusts no
// shared secret and no token minted for another service.
type Authenticator interface {
	Authenticate(ctx context.Context, bearer string) (Caller, error)
}

// Handler serves the data-plane dispatch API. It holds the shared control plane
// (so /complete callbacks correlate) and resolves a launcher per provider class.
type Handler struct {
	plane     *control.Plane
	auth      Authenticator
	client    client.Client
	apiReader client.Reader // uncached reads for the final class checks; nil uses client
	// live reads, uncached, a caller's namespace and AgentApp for runs whose provider
	// binds them to their origin (see SetLiveReader); nil refuses such runs.
	live client.Reader

	launchers *launchercache.Cache // launcher per provider class incarnation and spec

	mu     sync.Mutex
	owners map[string]owner // runID -> owning app (for status authorization)
	// pinAll is set once any provider class is seen to bind runs to their origin;
	// from then on every dispatch is admitted through the live reads.
	pinAll bool
}

type owner struct{ Namespace, App string }

// overloadRetryAfter is the Retry-After (seconds) sent with a 429 when the control
// plane's dispatch queue is full. Creates take well under a second each, so a
// short back-off is enough for the queue to drain.
const overloadRetryAfter = "1"

// Option configures a Handler.
type Option func(*Handler)

// WithAPIReader sets the uncached reader (the manager's GetAPIReader) the handler
// uses to confirm, right before a run is accepted and again right before it
// starts, that its provider class is unchanged. Without it those checks read
// through the handler's client, which in a manager is the informer cache and can
// briefly miss a class edit or deletion the API server has already committed.
func WithAPIReader(r client.Reader) Option {
	return func(h *Handler) { h.apiReader = r }
}

// WithLauncherCache shares c, the manager's launcher cache, with the handler, so
// the dispatch API and the reconcilers use one launcher per class. Without it the
// handler keeps a cache of its own.
func WithLauncherCache(c *launchercache.Cache) Option {
	return func(h *Handler) { h.launchers = c }
}

// NewHandler builds a dispatch handler over the shared plane, an authenticator,
// and a Kubernetes client (used to read AgentApp / AgentProviderClass).
func NewHandler(plane *control.Plane, auth Authenticator, c client.Client, opts ...Option) *Handler {
	h := &Handler{
		plane:     plane,
		auth:      auth,
		client:    c,
		launchers: launchercache.New(nil),
		owners:    map[string]owner{},
	}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

// classReader is where the final class checks read: the API server when set.
func (h *Handler) classReader() client.Reader {
	if h.apiReader != nil {
		return h.apiReader
	}
	return h.client
}

// SetLiveReader gives the handler an uncached reader (the manager's API reader), so
// it need not watch every namespace. Once a provider class binds runs to their
// origin (aei.BindsOrigin, such as per-app runtime namespaces), every dispatch is
// admitted through it (pinOrigin), and the run carries the namespace UID it read
// (RunSpec.AppNamespaceUID). A cluster with no such class never uses it. Without it,
// dispatches that need it are refused.
func (h *Handler) SetLiveReader(r client.Reader) { h.live = r }

// pinOrigin reads, live, the caller's namespace UID, checks that the caller's
// credential is that namespace's (callerIsOf), reads the AgentApp it dispatches as,
// then reads the namespace again. The UID unchanged across all of it means the
// caller and the app are that namespace's, never a registration cached from, or a
// caller of, a namespace since deleted: a namespace's UID is never reused. It
// answers the request itself when it fails.
func (h *Handler) pinOrigin(w http.ResponseWriter, r *http.Request, caller Caller, appName string) (aeiv1.AgentApp, string, bool) {
	namespace := caller.Namespace
	var app aeiv1.AgentApp
	log := ctrl.LoggerFrom(r.Context()).WithName("dispatch")
	if h.live == nil {
		log.Info("no live reader configured; refusing a run whose provider binds it to its origin namespace", "namespace", namespace, "app", appName)
		http.Error(w, "dispatch cannot verify the app's namespace", http.StatusInternalServerError)
		return app, "", false
	}
	var ns corev1.Namespace
	if err := h.live.Get(r.Context(), types.NamespacedName{Name: namespace}, &ns); err != nil {
		if timedOut(w, r) {
			return app, "", false
		}
		log.Info("could not read the caller's namespace", "namespace", namespace, "err", err.Error())
		http.Error(w, "could not verify the app's namespace; nothing was started, retry", http.StatusServiceUnavailable)
		return app, "", false
	}
	if !h.callerIsOf(w, r, caller, &ns) {
		return app, "", false
	}
	if err := h.live.Get(r.Context(), types.NamespacedName{Namespace: namespace, Name: appName}, &app); err != nil {
		if timedOut(w, r) {
			return app, "", false
		}
		if apierrors.IsNotFound(err) {
			http.Error(w, "unknown app", http.StatusNotFound)
			return app, "", false
		}
		log.Info("could not read the app", "namespace", namespace, "app", appName, "err", err.Error())
		http.Error(w, "could not read the app; nothing was started, retry", http.StatusServiceUnavailable)
		return app, "", false
	}
	var again corev1.Namespace
	if err := h.live.Get(r.Context(), types.NamespacedName{Name: namespace}, &again); err != nil || again.UID != ns.UID {
		if timedOut(w, r) {
			return app, "", false
		}
		http.Error(w, "the app's namespace changed during dispatch; nothing was started, retry", http.StatusServiceUnavailable)
		return app, "", false
	}
	return app, string(ns.UID), true
}

// callerIsOf checks that the caller's credential was issued in ns as it is now,
// not in an earlier namespace of the same name. It answers the request itself when
// it refuses. Only a credential bound to its ServiceAccount's UID can show that
// (TokenReview reports it): the account must still exist with that UID. Read after
// ns, it was in ns then, since an account of a deleted namespace is deleted with it
// before a namespace of the same name can exist. Any other credential (an offline
// JWT-SVID names its namespace and account, not their UIDs) is refused.
func (h *Handler) callerIsOf(w http.ResponseWriter, r *http.Request, caller Caller, ns *corev1.Namespace) bool {
	if caller.ServiceAccountUID == "" {
		http.Error(w, "caller's credential is not bound to its ServiceAccount's UID, which a provider class here requires (use TokenReview authentication)", http.StatusForbidden)
		return false
	}
	var sa corev1.ServiceAccount
	err := h.live.Get(r.Context(), types.NamespacedName{Namespace: ns.Name, Name: caller.ServiceAccount}, &sa)
	if err != nil && !apierrors.IsNotFound(err) {
		if timedOut(w, r) {
			return false
		}
		ctrl.LoggerFrom(r.Context()).WithName("dispatch").Info("could not read the caller's ServiceAccount", "namespace", ns.Name, "serviceAccount", caller.ServiceAccount, "err", err.Error())
		http.Error(w, "could not verify the caller; nothing was started, retry", http.StatusServiceUnavailable)
		return false
	}
	if err != nil || string(sa.UID) != caller.ServiceAccountUID {
		http.Error(w, "caller's ServiceAccount is not this namespace's", http.StatusForbidden)
		return false
	}
	return true
}

// bindsOrigin reports whether dispatch must admit this run through the live reads
// (pinOrigin): its class binds it to its origin namespace, or any provider class
// does. Each class is judged as it is now, from its configuration (aei.BindsOrigin),
// never from a launcher built earlier. Asking about every class keeps a stale cached
// registration that still routes the app to a class that does not bind it from
// skipping the live reads, when the app now uses one that does. Once any class
// binds, every later dispatch is admitted this way. A cluster with no such class
// never pays for the reads.
func (h *Handler) bindsOrigin(ctx context.Context, class *aeiv1.AgentProviderClass, probe aei.RunSpec) (bool, error) {
	h.mu.Lock()
	pinAll := h.pinAll
	h.mu.Unlock()
	if pinAll || classBinds(class, probe) {
		h.setPinAll()
		return true, nil
	}
	var list aeiv1.AgentProviderClassList
	if err := h.client.List(ctx, &list); err != nil {
		return false, err
	}
	for i := range list.Items {
		if classBinds(&list.Items[i], probe) {
			h.setPinAll()
			return true, nil
		}
	}
	return false, nil
}

func (h *Handler) setPinAll() {
	h.mu.Lock()
	h.pinAll = true
	h.mu.Unlock()
}

// classBinds reports whether class, as configured now, binds probe to its origin.
func classBinds(class *aeiv1.AgentProviderClass, probe aei.RunSpec) bool {
	return aei.BindsOrigin(class.Spec.Provider, aei.Config{Params: class.Spec.Parameters}, probe)
}

// admitCaller checks the caller against app: a declared dispatcher, requesting no
// scope outside the app's ceiling. It answers the request itself when it refuses.
func admitCaller(w http.ResponseWriter, app *aeiv1.AgentApp, caller Caller, requested []string) ([]string, bool) {
	// Authorize: the caller SA must be a declared dispatcher of the app.
	if !contains(app.Spec.Dispatchers, caller.ServiceAccount) {
		http.Error(w, "caller not authorized for app", http.StatusForbidden)
		return nil, false
	}
	// Least privilege: the run may request no scope outside the app's ceiling.
	scopes, okScopes := boundScopes(requested, app.Spec.Identity.MaxScopes)
	if !okScopes {
		http.Error(w, "requested scope exceeds app policy", http.StatusForbidden)
		return nil, false
	}
	return scopes, true
}

// RegisterRoutes mounts the data-plane routes on mux (alongside the runtime ABI).
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /aei/v1alpha1/dispatch", h.dispatch)
	mux.HandleFunc("GET /aei/v1alpha1/runs/{id}", h.status)
}

// dispatchRequest is the wire body: the AgentRunSpec fields (camelCase — the CRD
// schema, so an app SDK reuses the very same typed model it would for the
// declarative path) plus the target app name.
type dispatchRequest struct {
	App            string            `json:"app"`
	Session        string            `json:"session"`
	TaskRef        string            `json:"taskRef"`
	Parameters     map[string]string `json:"parameters"`
	TimeoutSeconds int64             `json:"timeoutSeconds"`
	Identity       struct {
		Subject string   `json:"subject"`
		Scopes  []string `json:"scopes"`
	} `json:"identity"`
	// Requirements are admitted against the app's class exactly as on an AgentRun,
	// so a caller that requires a per-run runtime is refused rather than
	// dispatched to a shared one. Isolation stays the class's policy here.
	Requirements dispatchRequirements `json:"requirements"`
}

// dispatchRequirements are the requirement fields the data plane admits. They are
// pointers so a field sent as "" is told apart from one left out: the AgentRun
// schema rejects an empty value, and so must this ingress, rather than read it as
// no requirement.
type dispatchRequirements struct {
	RuntimeLifecycle *string `json:"runtimeLifecycle,omitempty"`
	StatePersistence *string `json:"statePersistence,omitempty"`
}

// requirements returns the admitted fields as a Requirements, or an error naming
// a field that is present but empty or has a value the API does not define. It
// is checked as the request is decoded, before the class is resolved or its
// launcher built, so a request that can never be admitted is a 400 that touches
// nothing.
func (d dispatchRequirements) requirements() (aeiv1.Requirements, error) {
	var out aeiv1.Requirements
	for _, f := range []struct {
		name string
		in   *string
		out  *string
	}{
		{"runtimeLifecycle", d.RuntimeLifecycle, &out.RuntimeLifecycle},
		{"statePersistence", d.StatePersistence, &out.StatePersistence},
	} {
		if f.in == nil {
			continue
		}
		if *f.in == "" {
			return aeiv1.Requirements{}, fmt.Errorf("requirements.%s must not be empty; omit it to state no requirement", f.name)
		}
		*f.out = *f.in
	}
	if err := admission.ValidateRequirements(out); err != nil {
		return aeiv1.Requirements{}, err
	}
	return out, nil
}

func (h *Handler) dispatch(w http.ResponseWriter, r *http.Request) {
	caller, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	var req dispatchRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		// The listener's read timeout runs from the start of the request, so a slow
		// authentication can leave too little of it for the body. That is a
		// retryable 408, not a malformed request.
		if isReadTimeout(err) {
			http.Error(w, "request body timed out", http.StatusRequestTimeout)
			return
		}
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if err := aei.ValidateSession(req.Session); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.App == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	requirements, err := req.Requirements.requirements()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// The app registration lives in the caller's own namespace.
	var app aeiv1.AgentApp
	if err := h.client.Get(r.Context(), types.NamespacedName{Namespace: caller.Namespace, Name: req.App}, &app); err != nil {
		if timedOut(w, r) {
			return
		}
		http.Error(w, "unknown app", http.StatusNotFound)
		return
	}
	scopes, ok := admitCaller(w, &app, caller, req.Identity.Scopes)
	if !ok {
		return
	}

	class, err := h.resolveClass(r.Context(), app.Spec.ProviderClassName)
	if err != nil {
		if timedOut(w, r) {
			return
		}
		http.Error(w, "provider class unavailable", http.StatusBadGateway)
		return
	}
	// A provider that binds the run to its origin namespace provisions for the UID
	// the run carries. Pin it, check the caller is that namespace's, and admit the
	// run against the AgentApp read live after it, not the cached one above: after
	// the namespace is deleted and created again, the cache may still hold the old
	// tenant's registration. Once any class binds runs this way, every dispatch is
	// admitted like this (bindsOrigin), so a stale route cannot skip it.
	pin, err := h.bindsOrigin(r.Context(), class, aei.RunSpec{App: req.App, AppNamespace: caller.Namespace})
	if err != nil {
		if timedOut(w, r) {
			return
		}
		http.Error(w, "provider class unavailable", http.StatusBadGateway)
		return
	}
	var namespaceUID string
	if pin {
		live, uid, ok := h.pinOrigin(w, r, caller, req.App)
		if !ok {
			return
		}
		if live.Spec.ProviderClassName != app.Spec.ProviderClassName {
			http.Error(w, "the app changed during dispatch; nothing was started, retry", http.StatusServiceUnavailable)
			return
		}
		if scopes, ok = admitCaller(w, &live, caller, req.Identity.Scopes); !ok {
			return
		}
		app, namespaceUID = live, uid
	}

	// The class's tenants must include this app before anything else about the
	// class applies, whatever identity the run requests (none included). This runs
	// after the live route check above, so an app that has already moved to
	// another class gets that check's retryable answer, not a refusal over the
	// class its cached copy still names; and before the provider is used at all.
	if err := classpolicy.AuthorizeUse(class, caller.Namespace, req.App); err != nil {
		if h.denialStale(w, r, app.Spec.ProviderClassName, class) {
			return
		}
		ctrl.LoggerFrom(r.Context()).WithName("dispatch").Info("provider class use refused", "reason", err.Error())
		http.Error(w, classpolicy.Tenant(err).Error(), http.StatusForbidden)
		return
	}
	requestedIdentity := aei.IdentityRequest{
		Subject: req.Identity.Subject, Scopes: scopes, Audience: app.Spec.Identity.Audience,
	}
	if err := identity.Authorize(class, caller.Namespace, req.App, requestedIdentity); err != nil {
		if h.denialStale(w, r, app.Spec.ProviderClassName, class) {
			return
		}
		if errors.Is(err, identity.ErrMalformedGrant) {
			ctrl.LoggerFrom(r.Context()).WithName("dispatch").Error(err, "invalid provider class identity grant", "class", class.Name, "namespace", caller.Namespace, "app", req.App)
			http.Error(w, "identity not authorized", http.StatusForbidden)
			return
		}
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	// Isolation is the admin's policy on the class, so it applies to every run the
	// app dispatches — resolve and admit it here, or the app silently runs under the
	// default runtime while its class advertises isolation.
	isolation := class.ResolveIsolation("")
	if err := class.CheckIsolation(isolation, ""); err != nil {
		if h.denialStale(w, r, app.Spec.ProviderClassName, class) {
			return
		}
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	built, err := h.launcherForClass(r.Context(), class)
	if err != nil {
		if timedOut(w, r) {
			return
		}
		http.Error(w, "provider unavailable", http.StatusBadGateway)
		return
	}
	// A lifecycle requirement may wait on the provider, and a lookup that times
	// out returns before the checks below. Confirm the launcher first, so one
	// built from an obsolete copy of the class (deleted since it was read) is
	// retired rather than left cached by a request that gives up.
	if admission.Constrained(requirements) {
		if err := h.launchers.Recheck(r.Context(), h.classReader(), app.Spec.ProviderClassName, built.Fingerprint); err != nil {
			if timedOut(w, r) {
				return
			}
			http.Error(w, launchercache.ErrClassChanged.Error(), http.StatusServiceUnavailable)
			return
		}
	}
	if err := admission.CheckLifecycle(r.Context(), class, built.Lifecycle, requirements); err != nil {
		var ae *admission.Error
		if errors.As(err, &ae) {
			switch {
			case ae.Temporary:
				// The provider's lifecycle is not known yet: nothing was started, and
				// the caller may retry, as for any other transient refusal.
				if timedOut(w, r) {
					return
				}
				w.Header().Set("Retry-After", overloadRetryAfter)
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			case ae.Reason == admission.ReasonInvalidRequirements:
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}
		// A mismatch is final only for the launcher that answered it, and the
		// lookup can outlast an edit or rebind of the class: if that exact
		// launcher is no longer current (even after an edit rolled back to the
		// same spec), refuse as for any class change. The check also retires the
		// launcher if its class is confirmed stale.
		if err := h.launchers.Recheck(r.Context(), h.classReader(), app.Spec.ProviderClassName, built.Fingerprint); err != nil {
			if timedOut(w, r) {
				return
			}
			http.Error(w, launchercache.ErrClassChanged.Error(), http.StatusServiceUnavailable)
			return
		}
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}

	spec := aei.RunSpec{
		TaskRef:      req.TaskRef,
		Image:        app.Spec.Image,
		Parameters:   req.Parameters,
		App:          req.App,
		AppNamespace: caller.Namespace,
		Session:      req.Session,
		Isolation:    isolation,
		Identity:     requestedIdentity, // the app fixes the audience; the admin grant bounds it
		Deadline:     control.DeadlineFromSeconds(req.TimeoutSeconds),

		AppNamespaceUID: namespaceUID,
	}
	// Resolve the class again, from the API server, right before accepting the
	// run: one deleted, recreated, edited or terminating since the checks above (a
	// revoked grant, another namespace, endpoint or provider) must not be
	// dispatched with the settings it had when admitted. The same check runs again
	// when the run leaves the plane's queue to start (WithStartLease), so a run
	// accepted before a change but not yet started never starts with the old
	// settings either; that check also holds the launcher open until the run's
	// last provider call.
	recheck := func(ctx context.Context) error {
		return h.launchers.Recheck(ctx, h.classReader(), app.Spec.ProviderClassName, built.Fingerprint)
	}
	startLease := func(ctx context.Context) (func(), error) {
		return h.launchers.Lease(ctx, h.classReader(), app.Spec.ProviderClassName, built.Fingerprint)
	}
	// This check is a short lease of its own: it holds the launcher open while the
	// provider reports the run's placement below, so a concurrent retirement cannot
	// close it under that call. The lease is released when the call returns, or
	// panics.
	release, err := startLease(r.Context())
	if err != nil {
		if timedOut(w, r) {
			return
		}
		http.Error(w, launchercache.ErrClassChanged.Error(), http.StatusServiceUnavailable)
		return
	}
	// Refuse a protected namespace or a named ServiceAccount the class has not
	// explicitly opted into, as resolved for this app (an "{app}" template).
	placementErr := func() error {
		defer release()
		return classpolicy.CheckPlacement(class, built.Launcher, spec)
	}()
	// Check again once the provider has answered, whatever it answered, and for
	// the exact launcher that answered: a class edited during that call (or
	// edited and rolled back, which retires that launcher) gets the retryable
	// 503, never a refusal or an accepted run under the settings it replaced.
	if err := recheck(r.Context()); err != nil {
		if timedOut(w, r) {
			return
		}
		http.Error(w, launchercache.ErrClassChanged.Error(), http.StatusServiceUnavailable)
		return
	}
	if placementErr != nil {
		ctrl.LoggerFrom(r.Context()).WithName("dispatch").Error(placementErr, "provider class placement refused", "namespace", caller.Namespace, "app", req.App)
		http.Error(w, classpolicy.Tenant(placementErr).Error(), http.StatusForbidden)
		return
	}
	// The 202 and its run id must reach the caller, or the caller's retry launches
	// a second run. If the lookups above used up the request's deadline (the
	// listener sets one shorter than its write timeout), refuse before launching.
	if timedOut(w, r) {
		return
	}
	runID, err := h.plane.Submit(r.Context(), built.Launcher, spec, control.WithProvider(class.Spec.Provider), control.WithProviderClass(class.Name), control.WithStartLease(startLease))
	if errors.Is(err, control.ErrOverloaded) {
		// At the dispatch bound: refuse at once so the caller can back off and
		// retry, rather than queueing without limit. Nothing was recorded.
		w.Header().Set("Retry-After", overloadRetryAfter)
		http.Error(w, "dispatch queue full", http.StatusTooManyRequests)
		return
	}
	if err != nil {
		http.Error(w, "dispatch failed", http.StatusInternalServerError)
		return
	}
	h.setOwner(runID, owner{Namespace: caller.Namespace, App: req.App})
	writeJSON(w, http.StatusAccepted, map[string]any{"runId": runID})
}

func (h *Handler) status(w http.ResponseWriter, r *http.Request) {
	caller, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	o, known := h.ownerOf(id)
	if !known {
		http.Error(w, "unknown run", http.StatusNotFound)
		return
	}
	// Authorize: only a dispatcher of the owning app may read its runs.
	var app aeiv1.AgentApp
	err := h.client.Get(r.Context(), types.NamespacedName{Namespace: o.Namespace, Name: o.App}, &app)
	if err != nil && timedOut(w, r) {
		return
	}
	if err != nil || caller.Namespace != o.Namespace || !contains(app.Spec.Dispatchers, caller.ServiceAccount) {
		http.Error(w, "caller not authorized for run", http.StatusForbidden)
		return
	}
	st, found := h.plane.Status(id)
	if !found {
		http.Error(w, "unknown run", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"phase":     st.Phase,
		"message":   st.Err,
		"resultRef": st.ResultRef,
		"timing": map[string]any{
			"provisioningSeconds": st.Timing.ProvisioningSeconds,
			"runtimeSeconds":      st.Timing.RuntimeSeconds,
			"modelSeconds":        st.Timing.ModelSeconds,
			"modelCalls":          st.Timing.ModelCalls,
			"toolCalls":           st.Timing.ToolCalls,
		},
	})
}

func (h *Handler) authenticate(w http.ResponseWriter, r *http.Request) (Caller, bool) {
	bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return Caller{}, false
	}
	caller, err := h.auth.Authenticate(r.Context(), bearer)
	if err != nil {
		if timedOut(w, r) {
			return Caller{}, false
		}
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return Caller{}, false
	}
	return caller, true
}

// isReadTimeout reports whether err is the connection's read deadline expiring.
func isReadTimeout(err error) bool {
	var ne net.Error
	return errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout())
}

// timedOut answers 503 when the request's deadline has passed. The listener sets
// that deadline shorter than its write timeout, so a lookup it cuts short is
// reported as retryable, not as the lookup's own verdict (401, 403, 404), and a
// dispatch stops before launching a run whose response could not be delivered.
// Nothing has changed when it answers, so the caller can safely retry.
func timedOut(w http.ResponseWriter, r *http.Request) bool {
	if r.Context().Err() == nil {
		return false
	}
	http.Error(w, "request deadline exceeded; nothing was started, retry", http.StatusServiceUnavailable)
	return true
}

// launcherForClass returns the launcher built from this exact class (its UID and
// spec, so an edited or recreated class gets a new one), with the fingerprint it
// was built from and its declared lifecycle. Mirrors the reconciler's launcherFor — the two dispatch ingresses
// share the same providers, just reached from a watch vs a request. The launcher
// is built from class.Spec.Provider, so runs are attributed to that driver.
func (h *Handler) launcherForClass(ctx context.Context, class *aeiv1.AgentProviderClass) (launchercache.Built, error) {
	return h.launchers.Lookup(ctx, class)
}

// denialStale confirms, against the API server, the class a request is about to
// be denied over (403 for class use, identity or placement, 422 for isolation). The class came from the
// informer cache, which can briefly hold an obsolete copy (a tenant or grant
// already added, a placement or isolation setting already fixed), and an authorized caller must not be told
// no over it. If the class has changed, or cannot be read, it answers the
// documented retryable 503 and returns true; if the API server has the same class,
// it returns false and the denial stands.
func (h *Handler) denialStale(w http.ResponseWriter, r *http.Request, name string, class *aeiv1.AgentProviderClass) bool {
	fp, err := launchercache.Of(class)
	if err == nil {
		err = launchercache.Recheck(r.Context(), h.classReader(), name, fp)
	}
	if err == nil {
		return false
	}
	if !timedOut(w, r) {
		http.Error(w, launchercache.ErrClassChanged.Error(), http.StatusServiceUnavailable)
	}
	return true
}

func (h *Handler) resolveClass(ctx context.Context, name string) (*aeiv1.AgentProviderClass, error) {
	return launchercache.ResolveConfirmed(ctx, h.client, h.apiReader, name)
}

func (h *Handler) setOwner(runID string, o owner) {
	h.mu.Lock()
	h.owners[runID] = o
	h.mu.Unlock()
}

func (h *Handler) ownerOf(runID string) (owner, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	o, ok := h.owners[runID]
	return o, ok
}

// --- TokenReview authenticator (the no-shared-secret caller identity) ---

// DefaultAudience is the token audience the dispatch API requires. An app projects
// a ServiceAccount token for it, so a token minted for another service (or the
// pod's default token, which the apiserver accepts) cannot dispatch.
const DefaultAudience = "aei-dispatch"

type tokenReviewer struct {
	client   kubernetes.Interface
	audience string
}

// NewTokenReviewer authenticates callers by submitting their token to the
// Kubernetes TokenReview API for audience (empty means DefaultAudience) and
// extracting the ServiceAccount identity. Only a token minted for that audience
// authenticates: a pod's default ServiceAccount token, which every pod has unless
// it opts out, cannot dispatch.
func NewTokenReviewer(c kubernetes.Interface, audience string) Authenticator {
	if audience == "" {
		audience = DefaultAudience
	}
	return &tokenReviewer{client: c, audience: audience}
}

func (t *tokenReviewer) Authenticate(ctx context.Context, token string) (Caller, error) {
	tr, err := t.review(ctx, token, []string{t.audience})
	if err != nil {
		return Caller{}, err
	}
	// The apiserver answers with the requested audiences the token is valid for;
	// TokenReview's contract leaves it to the client to check that list.
	if !tr.Status.Authenticated || !contains(tr.Status.Audiences, t.audience) {
		return Caller{}, errors.New("dispatch: token not authenticated for audience " + t.audience)
	}
	return callerOf(tr)
}

func (t *tokenReviewer) review(ctx context.Context, token string, audiences []string) (*authnv1.TokenReview, error) {
	return t.client.AuthenticationV1().TokenReviews().Create(ctx,
		&authnv1.TokenReview{Spec: authnv1.TokenReviewSpec{Token: token, Audiences: audiences}}, metav1.CreateOptions{})
}

func callerOf(tr *authnv1.TokenReview) (Caller, error) {
	ns, name, ok := parseServiceAccount(tr.Status.User.Username)
	if !ok {
		return Caller{}, errors.New("dispatch: caller is not a service account")
	}
	return Caller{Namespace: ns, ServiceAccount: name, ServiceAccountUID: tr.Status.User.UID}, nil
}

// parseServiceAccount splits "system:serviceaccount:<ns>:<name>".
func parseServiceAccount(username string) (ns, name string, ok bool) {
	const prefix = "system:serviceaccount:"
	rest, found := strings.CutPrefix(username, prefix)
	if !found {
		return "", "", false
	}
	return strings.Cut(rest, ":")
}

// --- helpers ---

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// boundScopes returns requested ∩ max and whether every requested scope was
// within max (least privilege: a request may narrow, never widen).
func boundScopes(requested, max []string) ([]string, bool) {
	out := make([]string, 0, len(requested))
	for _, s := range requested {
		if !contains(max, s) {
			return nil, false
		}
		out = append(out, s)
	}
	return out, true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
