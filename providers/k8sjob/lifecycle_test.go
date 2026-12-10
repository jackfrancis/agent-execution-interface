package k8sjob

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/providers/internal/runtimespec"
)

// TestLifecycleIsPerRun: k8s-job declares a fresh, unshared, unpersisted runtime
// per run, and the workload it creates bears that out — one Job per run, no
// retries, and no writable volume that outlives the pod.
func TestLifecycleIsPerRun(t *testing.T) {
	l := testLauncher()
	shape, err := runtimespec.ParsePodShape(func(k string) string {
		return map[string]string{"scratchSize": "1Gi"}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	l.opts.Shape = shape

	var d aei.LifecycleDeclarer = l
	if got := d.Lifecycle(); got != (aei.Lifecycle{}) || !got.PerRun() {
		t.Fatalf("Lifecycle() = %+v, want a per-run, unpersisted runtime", got)
	}

	refs := map[string]bool{}
	for _, id := range []string{"run-a", "run-b"} {
		h, err := l.Dispatch(context.Background(), aei.RunSpec{ID: id, Deadline: time.Minute}, aei.Credential{Value: "t", Kind: aei.Token})
		if err != nil {
			t.Fatal(err)
		}
		refs[h.Ref] = true
		job, err := l.client.BatchV1().Jobs("aei").Get(context.Background(), h.Ref, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 {
			t.Errorf("backoffLimit = %v, want 0 (one pod per run)", job.Spec.BackoffLimit)
		}
		for _, v := range job.Spec.Template.Spec.Volumes {
			if v.EmptyDir == nil {
				t.Errorf("volume %q is not an emptyDir: it could keep state past the run", v.Name)
			}
		}
	}
	if len(refs) != 2 {
		t.Fatalf("two runs share a workload: %v", refs)
	}
}
