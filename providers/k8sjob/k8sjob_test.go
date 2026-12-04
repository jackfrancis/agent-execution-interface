package k8sjob

import (
	"context"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/providers/internal/runtimespec"
)

func testLauncher() *Launcher {
	l := New(fake.NewSimpleClientset(), Options{
		Namespace:      "aei",
		Image:          "img:1",
		ServiceAccount: "aei-runtime",
		ControlURL:     "http://cp/aei/v1alpha1",
	})
	l.pollInterval = time.Millisecond
	l.now = func() time.Time { return time.UnixMilli(1789000000000) }
	return l
}

func envMap(c corev1.Container) map[string]string {
	m := map[string]string{}
	for _, e := range c.Env {
		m[e.Name] = e.Value
	}
	return m
}

// TestDispatchEncodesInjectionContract is the cross-provider regression check: the
// Job's runtime container carries the identical AEI_* injection contract every
// other provider emits, plus the one-shot Job shape (no restart, deadline).
func TestDispatchEncodesInjectionContract(t *testing.T) {
	l := testLauncher()
	spec := aei.RunSpec{
		ID:         "run-abc",
		TaskRef:    "worklist://item/pr-4127",
		Parameters: map[string]string{"kind": "converse"},
		Deadline:   5 * time.Minute,
		Identity:   aei.IdentityRequest{Audience: "team-a-agent"},
	}

	h, err := l.Dispatch(context.Background(), spec, aei.Credential{Value: "tok-123", Kind: aei.Token})
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if h.Provider != "k8s-job" || h.Ref != "aei-run-abc" {
		t.Fatalf("handle = %+v, want {k8s-job aei-run-abc}", h)
	}

	job, err := l.client.BatchV1().Jobs("aei").Get(context.Background(), h.Ref, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	pod := job.Spec.Template.Spec
	if pod.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("restartPolicy = %q, want Never", pod.RestartPolicy)
	}
	if pod.ServiceAccountName != "aei-runtime" {
		t.Errorf("serviceAccount = %q", pod.ServiceAccountName)
	}
	if got := pod.Containers[0].Image; got != "img:1" {
		t.Errorf("image = %q, want img:1", got)
	}
	if job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != 300 {
		t.Errorf("activeDeadlineSeconds = %v, want 300", job.Spec.ActiveDeadlineSeconds)
	}

	env := envMap(pod.Containers[0])
	want := map[string]string{
		aei.EnvRunID:        "run-abc",
		aei.EnvTaskRef:      "worklist://item/pr-4127",
		aei.EnvParams:       `{"kind":"converse"}`,
		aei.EnvControlURL:   "http://cp/aei/v1alpha1",
		aei.EnvCredential:   "tok-123",
		aei.EnvDispatchedAt: "1789000000000",
		aei.EnvDeadline:     "1789000300000",
		aei.EnvAudience:     "team-a-agent",
	}
	for k, v := range want {
		if env[k] != v {
			t.Errorf("env[%s] = %q, want %q", k, env[k], v)
		}
	}
	if _, ok := env[aei.EnvTicket]; ok {
		t.Error("push credential must not set AEI_RUN_TICKET")
	}
}

// TestDispatchAppImageOverridesClassDefault verifies the app-supplied RunSpec.Image
// wins over the provider-class default, so a generic (imageless) class works and
// the app brings its own runtime image.
func TestDispatchAppImageOverridesClassDefault(t *testing.T) {
	l := testLauncher() // Options.Image = "img:1" (the class default / fallback)
	h, err := l.Dispatch(context.Background(),
		aei.RunSpec{ID: "run-img", Image: "app-runtime:v9"}, aei.Credential{Value: "tok"})
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	job, _ := l.client.BatchV1().Jobs("aei").Get(context.Background(), h.Ref, metav1.GetOptions{})
	if got := job.Spec.Template.Spec.Containers[0].Image; got != "app-runtime:v9" {
		t.Errorf("image = %q, want app-runtime:v9 (RunSpec.Image overrides class default)", got)
	}
}

// TestDispatchTicketUsesTicketEnv verifies a pull credential rides AEI_RUN_TICKET,
// not AEI_RUN_CREDENTIAL.
func TestDispatchTicketUsesTicketEnv(t *testing.T) {
	l := testLauncher()
	h, err := l.Dispatch(context.Background(),
		aei.RunSpec{ID: "run-pull"}, aei.Credential{Value: "tkt", Kind: aei.Ticket})
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	job, _ := l.client.BatchV1().Jobs("aei").Get(context.Background(), h.Ref, metav1.GetOptions{})
	env := envMap(job.Spec.Template.Spec.Containers[0])
	if env[aei.EnvTicket] != "tkt" {
		t.Errorf("AEI_RUN_TICKET = %q, want tkt", env[aei.EnvTicket])
	}
	if _, ok := env[aei.EnvCredential]; ok {
		t.Error("pull credential must not set AEI_RUN_CREDENTIAL")
	}
}

// TestAwaitReturnsOutcomeOnTerminalCondition drives Await to both terminal states
// by seeding the Job's status conditions.
func TestAwaitReturnsOutcomeOnTerminalCondition(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cond    batchv1.JobConditionType
		wantErr bool
	}{
		{"complete", batchv1.JobComplete, false},
		{"failed", batchv1.JobFailed, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := testLauncher()
			h, err := l.Dispatch(context.Background(), aei.RunSpec{ID: "run-" + tc.name}, aei.Credential{Value: "tok"})
			if err != nil {
				t.Fatalf("Dispatch: %v", err)
			}
			// Seed the terminal condition the runtime/controller would set.
			job, _ := l.client.BatchV1().Jobs("aei").Get(context.Background(), h.Ref, metav1.GetOptions{})
			job.Status.Conditions = []batchv1.JobCondition{{Type: tc.cond, Status: corev1.ConditionTrue, Reason: "test"}}
			if _, err := l.client.BatchV1().Jobs("aei").UpdateStatus(context.Background(), job, metav1.UpdateOptions{}); err != nil {
				t.Fatalf("seed status: %v", err)
			}

			res, err := l.Await(context.Background(), h)
			if err != nil {
				t.Fatalf("Await returned an operational error: %v", err)
			}
			if tc.wantErr && res.Err == nil {
				t.Error("want Result.Err for a failed job")
			}
			if !tc.wantErr && res.Err != nil {
				t.Errorf("want success, got Result.Err = %v", res.Err)
			}
		})
	}
}

// TestAwaitDeadlineBackstop verifies that with no terminal condition, Await returns
// once the context deadline (the universal backstop) fires.
func TestAwaitDeadlineBackstop(t *testing.T) {
	l := testLauncher()
	h, err := l.Dispatch(context.Background(), aei.RunSpec{ID: "run-timeout"}, aei.Credential{Value: "tok"})
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	res, err := l.Await(ctx, h)
	if err != nil {
		t.Fatalf("Await operational error: %v", err)
	}
	if res.Err == nil {
		t.Error("want Result.Err (timeout) when the job never completes")
	}
}

// TestRegisteredUnderName verifies the provider self-registered so it is
// selectable by name — the swap mechanism.
func TestRegisteredUnderName(t *testing.T) {
	found := false
	for _, n := range aei.Names() {
		if n == "k8s-job" {
			found = true
		}
	}
	if !found {
		t.Fatalf("k8s-job not registered; got %v", aei.Names())
	}
}

// TestTolerationsFromClassParameter proves the class's "tolerations" parameter
// reaches the Job's pod, and that a malformed value fails the class.
func TestTolerationsFromClassParameter(t *testing.T) {
	opts, err := optionsFromConfig(aei.Config{Params: map[string]string{"tolerations": "aei.dev/agent-runs:NoSchedule"}})
	if err != nil {
		t.Fatalf("optionsFromConfig: %v", err)
	}
	l := testLauncher()
	l.opts.Tolerations = opts.Tolerations
	job := l.job(aei.RunSpec{ID: "r"}, aei.Credential{Value: "tok"}, l.now())

	tols := job.Spec.Template.Spec.Tolerations
	if len(tols) != 1 || tols[0].Key != "aei.dev/agent-runs" || string(tols[0].Operator) != "Exists" || string(tols[0].Effect) != "NoSchedule" {
		t.Errorf("pod tolerations = %+v", tols)
	}

	if _, err := optionsFromConfig(aei.Config{Params: map[string]string{"tolerations": "=v:NoSchedule"}}); err == nil {
		t.Error("a malformed tolerations parameter must be an error")
	}
}

// TestActiveDeadlineFollowsPlaneCutoff: the Job's activeDeadlineSeconds is the
// budget left until the plane's cutoff, rounded up to whole seconds and never 0,
// so the Job backstop never ends a run before the plane does.
func TestActiveDeadlineFollowsPlaneCutoff(t *testing.T) {
	l := testLauncher()
	now := l.now()
	for _, c := range []struct {
		name string
		spec aei.RunSpec
		want int64
	}{
		{"sub-second budget rounds up to 1", aei.RunSpec{ID: "a", Deadline: 500 * time.Millisecond, DeadlineAt: now.Add(500 * time.Millisecond)}, 1},
		{"fractional budget rounds up", aei.RunSpec{ID: "b", Deadline: 90 * time.Second, DeadlineAt: now.Add(2500 * time.Millisecond)}, 3},
		{"provisioning time comes out of the budget", aei.RunSpec{ID: "c", Deadline: time.Minute, DeadlineAt: now.Add(40 * time.Second)}, 40},
		{"cutoff already passed still gives 1", aei.RunSpec{ID: "d", Deadline: time.Second, DeadlineAt: now.Add(-time.Second)}, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			job := l.job(c.spec, aei.Credential{Value: "tok"}, now)
			if got := job.Spec.ActiveDeadlineSeconds; got == nil || *got != c.want {
				t.Errorf("activeDeadlineSeconds = %v, want %d", got, c.want)
			}
		})
	}
}

// TestActiveDeadlineCoversFractionalStart: Kubernetes stores the Job's startTime
// rounded down to the second, so a Job dispatched 900ms into a second with a
// 500ms budget must get 2s — 1s from the stored start would expire it 400ms
// before the plane's cutoff.
func TestActiveDeadlineCoversFractionalStart(t *testing.T) {
	l := testLauncher()
	for _, c := range []struct {
		name   string
		offset time.Duration // into the second at dispatch
		budget time.Duration
		want   int64
	}{
		{"900ms in, 500ms budget", 900 * time.Millisecond, 500 * time.Millisecond, 2},
		{"100ms in, 500ms budget", 100 * time.Millisecond, 500 * time.Millisecond, 1},
		{"999ms in, 5m budget", 999 * time.Millisecond, 5 * time.Minute, 301},
	} {
		t.Run(c.name, func(t *testing.T) {
			dispatched := l.now().Add(c.offset)
			cutoff := dispatched.Add(c.budget)
			job := l.job(aei.RunSpec{ID: "f", Deadline: c.budget, DeadlineAt: cutoff}, aei.Credential{Value: "tok"}, dispatched)
			if got := job.Spec.ActiveDeadlineSeconds; got == nil || *got != c.want {
				t.Errorf("activeDeadlineSeconds = %v, want %d", got, c.want)
			}
		})
	}
}

// TestPodShapeFromClassParameters: the class's pod-shape parameters reach the Job's
// pod, which is non-root and mounts no ServiceAccount token.
func TestPodShapeFromClassParameters(t *testing.T) {
	opts, err := optionsFromConfig(aei.Config{Params: map[string]string{"requests": "cpu=100m", "runAsUser": "1234"}})
	if err != nil {
		t.Fatalf("optionsFromConfig: %v", err)
	}
	l := testLauncher()
	l.opts.Shape = opts.Shape
	ps := l.job(aei.RunSpec{ID: "r"}, aei.Credential{Value: "tok"}, l.now()).Spec.Template.Spec
	if sc := ps.SecurityContext; sc == nil || *sc.RunAsUser != 1234 || !*sc.RunAsNonRoot {
		t.Errorf("pod securityContext = %+v, want non-root UID 1234", sc)
	}
	if ps.AutomountServiceAccountToken == nil || *ps.AutomountServiceAccountToken {
		t.Errorf("automountServiceAccountToken = %v, want false", ps.AutomountServiceAccountToken)
	}
	if got := ps.Containers[0].Resources.Requests.Cpu().String(); got != "100m" {
		t.Errorf("cpu request = %s, want 100m", got)
	}
	if _, err := optionsFromConfig(aei.Config{Params: map[string]string{"limits": "memory=lots"}}); err == nil {
		t.Error("a malformed limits parameter must be an error")
	}
}

// TestRuntimeEgressFromClassParameters: "runtimeEgress" picks who owns egress in new
// runtime namespaces (default AEI), and a typo fails the class.
func TestRuntimeEgressFromClassParameters(t *testing.T) {
	for in, want := range map[string]runtimespec.EgressMode{"": runtimespec.EgressAEI, "admin": runtimespec.EgressAdmin} {
		opts, err := optionsFromConfig(aei.Config{Params: map[string]string{"runtimeEgress": in}})
		if err != nil || opts.Egress != want {
			t.Errorf("runtimeEgress=%q: Egress %q, err %v; want %q", in, opts.Egress, err, want)
		}
	}
	if _, err := optionsFromConfig(aei.Config{Params: map[string]string{"runtimeEgress": "admn"}}); err == nil {
		t.Error("a malformed runtimeEgress was accepted")
	}
}
