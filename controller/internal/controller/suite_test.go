package controller

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/control"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/launchercache"
)

// stubLauncher is a provider that completes immediately, so the envtest exercises
// the controller wiring (CRD -> resolve class -> dispatch -> status) deterministically,
// independent of any real substrate.
type stubLauncher struct{}

// Placement: this stand-in creates no workload on a cluster.
func (stubLauncher) Placement(aei.RunSpec) aei.Placement { return aei.Placement{OffCluster: true} }

func (stubLauncher) Launch(_ context.Context, spec aei.RunSpec, _ aei.Credential) (aei.Handle, error) {
	return aei.Handle{Provider: "envtest-stub", Ref: spec.ID}, nil
}

func init() {
	aei.Register("envtest-stub", func(aei.Config) (aei.Launcher, error) { return stubLauncher{}, nil })
}

var (
	testEnv   *envtest.Environment
	k8sClient client.Client
	// envLaunchers is the manager's shared launcher cache, wired as cmd/manager
	// wires it (class deletions evict).
	envLaunchers *launchercache.Cache
)

func TestMain(m *testing.M) {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(aeiv1.AddToScheme(scheme))

	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := testEnv.Start()
	if err != nil {
		panic("start envtest: " + err.Error())
	}

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		panic("build client: " + err.Error())
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		panic("build manager: " + err.Error())
	}

	ctx, cancel := context.WithCancel(context.Background())
	envLaunchers = launchercache.New(nil)
	if err := launchercache.EvictOnDeletion(ctx, mgr.GetCache(), envLaunchers); err != nil {
		panic("watch class deletions: " + err.Error())
	}
	reconciler := &AgentRunReconciler{
		Launchers: envLaunchers,
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Scheme:    mgr.GetScheme(),
		Plane:     control.New(control.Config{Secret: []byte("envtest-secret")}),
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		panic("setup reconciler: " + err.Error())
	}

	go func() { _ = mgr.Start(ctx) }()

	code := m.Run()

	cancel()
	_ = testEnv.Stop()
	os.Exit(code)
}

// TestAgentRunReconcilesToSucceeded drives the full CRD path: an AgentRun bound to
// a class whose provider is the stub reaches Succeeded, with the provider recorded
// on its status handle.
func TestAgentRunReconcilesToSucceeded(t *testing.T) {
	ctx := context.Background()

	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "stub-class"},
		Spec:       aeiv1.AgentProviderClassSpec{Provider: "envtest-stub", Tenants: []aeiv1.ClassTenant{{Namespace: "default"}}},
	}
	if err := k8sClient.Create(ctx, class); err != nil {
		t.Fatalf("create class: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, class) })

	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-succeed", Namespace: "default"},
		Spec: aeiv1.AgentRunSpec{
			ProviderClassName: "stub-class",
			TaskRef:           "worklist://item/x",
			TimeoutSeconds:    30,
		},
	}
	if err := k8sClient.Create(ctx, run); err != nil {
		t.Fatalf("create run: %v", err)
	}

	got := waitForPhase(t, "run-succeed", 20*time.Second)
	if got.Status.Phase != aeiv1.PhaseSucceeded {
		t.Fatalf("phase = %q, want Succeeded (status=%+v)", got.Status.Phase, got.Status)
	}
	if got.Status.Handle.Provider != "envtest-stub" {
		t.Errorf("handle.provider = %q, want envtest-stub", got.Status.Handle.Provider)
	}
}

func TestAgentRunIdentityGrant(t *testing.T) {
	ctx := context.Background()
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "identity-class"},
		Spec: aeiv1.AgentProviderClassSpec{
			Provider: "envtest-stub",
			Tenants:  []aeiv1.ClassTenant{{Namespace: "default"}},
			IdentityGrants: []aeiv1.IdentityGrant{{
				Namespace: "default", Audiences: []string{"hello-agent"},
				MaxScopes: []string{"model:invoke"}, Subjects: []string{"user:1"},
			}},
		},
	}

	if err := k8sClient.Create(ctx, class); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, class) })
	for _, tc := range []struct {
		name, audience string
		wantPhase      aeiv1.AgentRunPhase
	}{
		{"run-denied-identity", "victim-agent", aeiv1.PhaseFailed},
		{"run-approved-identity", "hello-agent", aeiv1.PhaseSucceeded},
	} {
		run := &aeiv1.AgentRun{
			ObjectMeta: metav1.ObjectMeta{Name: tc.name, Namespace: "default"},
			Spec: aeiv1.AgentRunSpec{
				ProviderClassName: class.Name,
				Identity: aeiv1.IdentitySpec{
					Subject: "user:1", Scopes: []string{"model:invoke"}, Audience: tc.audience,
				},
			},
		}
		if err := k8sClient.Create(ctx, run); err != nil {
			t.Fatal(err)
		}
		got := waitForPhase(t, run.Name, 20*time.Second)
		if got.Status.Phase != tc.wantPhase {
			t.Fatalf("%s phase = %q, want %q", run.Name, got.Status.Phase, tc.wantPhase)
		}
		if tc.wantPhase == aeiv1.PhaseFailed {
			cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished")
			if cond == nil || cond.Reason != "IdentityNotAuthorized" {
				t.Fatalf("%s condition = %+v, want IdentityNotAuthorized", run.Name, cond)
			}
		}
	}
}

func TestIdentityGrantSchemaAdmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		grants  []aeiv1.IdentityGrant
		wantErr bool
	}{
		{"duplicate-app", []aeiv1.IdentityGrant{{Namespace: "team", App: "hello"}, {Namespace: "team", App: "hello"}}, true},
		{"duplicate-declarative", []aeiv1.IdentityGrant{{Namespace: "team"}, {Namespace: "team"}}, true},
		{"distinct-apps", []aeiv1.IdentityGrant{{Namespace: "team", App: "hello"}, {Namespace: "team", App: "other"}}, false},
		{"empty-audience", []aeiv1.IdentityGrant{{Namespace: "team", Audiences: []string{""}}}, true},
		{"empty-scope", []aeiv1.IdentityGrant{{Namespace: "team", MaxScopes: []string{""}}}, true},
		{"empty-prefix", []aeiv1.IdentityGrant{{Namespace: "team", SubjectPrefixes: []string{""}}}, true},
		{"empty-subject-allowed", []aeiv1.IdentityGrant{{Namespace: "team", Audiences: []string{"hello-agent"}, Subjects: []string{""}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			class := &aeiv1.AgentProviderClass{
				ObjectMeta: metav1.ObjectMeta{Name: "grant-schema-" + tc.name},
				Spec:       aeiv1.AgentProviderClassSpec{Provider: "envtest-stub", IdentityGrants: tc.grants},
			}
			err := k8sClient.Create(context.Background(), class)
			if (err != nil) != tc.wantErr {
				t.Fatalf("create class with grants %+v: %v, wantErr %t", tc.grants, err, tc.wantErr)
			}
			if err == nil {
				t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), class) })
			}
		})
	}
}

// TestAgentRunFailsOnUnknownClass exercises the failure path: an AgentRun pointing
// at a missing class is marked Failed rather than hanging.
func TestAgentRunFailsOnUnknownClass(t *testing.T) {
	ctx := context.Background()
	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-noclass", Namespace: "default"},
		Spec:       aeiv1.AgentRunSpec{ProviderClassName: "does-not-exist", TimeoutSeconds: 30},
	}
	if err := k8sClient.Create(ctx, run); err != nil {
		t.Fatalf("create run: %v", err)
	}
	got := waitForPhase(t, "run-noclass", 20*time.Second)
	if got.Status.Phase != aeiv1.PhaseFailed {
		t.Fatalf("phase = %q, want Failed", got.Status.Phase)
	}
}

// TestAgentRunFailsOnUnsatisfiableIsolation: a class that asks for an isolation
// class it does not advertise must fail the run at admission — never dispatch it
// to run under the default runtime while claiming isolation.
func TestAgentRunFailsOnUnsatisfiableIsolation(t *testing.T) {
	ctx := context.Background()
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "mismatched-class"},
		Spec: aeiv1.AgentProviderClassSpec{
			Provider:              "envtest-stub",
			DefaultIsolationClass: "gvisor",
			Capabilities:          []string{"ASYNC", "ISOLATION:kata"},
			Tenants:               []aeiv1.ClassTenant{{Namespace: "default"}},
		},
	}
	if err := k8sClient.Create(ctx, class); err != nil {
		t.Fatalf("create class: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, class) })

	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-badiso", Namespace: "default"},
		Spec:       aeiv1.AgentRunSpec{ProviderClassName: "mismatched-class", TimeoutSeconds: 30},
	}
	if err := k8sClient.Create(ctx, run); err != nil {
		t.Fatalf("create run: %v", err)
	}
	got := waitForPhase(t, "run-badiso", 20*time.Second)
	if got.Status.Phase != aeiv1.PhaseFailed {
		t.Fatalf("phase = %q, want Failed", got.Status.Phase)
	}
	cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished")
	if cond == nil || cond.Reason != "IsolationNotSatisfied" {
		t.Fatalf("Finished condition = %+v, want reason IsolationNotSatisfied", cond)
	}
}

func waitForPhase(t *testing.T, name string, within time.Duration) aeiv1.AgentRun {
	t.Helper()
	var got aeiv1.AgentRun
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, &got); err == nil {
			if got.Status.Phase == aeiv1.PhaseSucceeded || got.Status.Phase == aeiv1.PhaseFailed {
				return got
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("run %q did not reach a terminal phase in %s (phase=%q)", name, within, got.Status.Phase)
	return got
}
