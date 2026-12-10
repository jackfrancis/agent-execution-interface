package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

// TestAgentRunOversizedSessionFails: an AgentRun whose session exceeds
// aei.MaxSessionLength is refused by the control plane before any provider runs,
// and that refusal is its terminal status — Failed with the reason on the
// Finished condition — never Succeeded.
func TestAgentRunOversizedSessionFails(t *testing.T) {
	ctx := context.Background()
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "session-limit-class"},
		Spec: aeiv1.AgentProviderClassSpec{
			Provider: "envtest-stub",
			Tenants:  []aeiv1.ClassTenant{{Namespace: "default"}},
		},
	}
	if err := k8sClient.Create(ctx, class); err != nil {
		t.Fatalf("create class: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, class) })

	run := &aeiv1.AgentRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-oversized-session", Namespace: "default"},
		Spec: aeiv1.AgentRunSpec{
			ProviderClassName: "session-limit-class",
			TaskRef:           "worklist://item/session",
			Session:           strings.Repeat("s", aei.MaxSessionLength+1),
			TimeoutSeconds:    30,
		},
	}
	if err := k8sClient.Create(ctx, run); err != nil {
		t.Fatalf("create run: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, run) })

	got := waitForPhase(t, run.Name, 20*time.Second)
	if got.Status.Phase != aeiv1.PhaseFailed {
		t.Fatalf("phase = %q, want Failed (status=%+v)", got.Status.Phase, got.Status)
	}
	cond := apimeta.FindStatusCondition(got.Status.Conditions, "Finished")
	if cond == nil || cond.Reason == "CallbackReceived" || !strings.Contains(cond.Message, "session") {
		t.Fatalf("Finished condition = %+v, want a failure naming the session limit", cond)
	}
}
