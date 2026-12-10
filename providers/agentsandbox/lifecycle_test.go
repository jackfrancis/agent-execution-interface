package agentsandbox

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/providers/internal/runtimespec"
)

// TestLifecycleIsPerRun: agent-sandbox declares a fresh, unshared, unpersisted
// runtime per run, and the Sandbox it creates bears that out — one Sandbox per
// run, no volume claim, and only emptyDir volumes in its pod.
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
		sb, err := l.client.Resource(sandboxGVR).Namespace("aei").Get(context.Background(), h.Ref, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if _, found, _ := unstructured.NestedFieldNoCopy(sb.Object, "spec", "volumeClaimTemplates"); found {
			t.Error("Sandbox requests a volume claim: it could keep state past the run")
		}
		vols, _, _ := unstructured.NestedSlice(sb.Object, "spec", "podTemplate", "spec", "volumes")
		for _, v := range vols {
			m := v.(map[string]any)
			if _, ok := m["emptyDir"]; !ok {
				t.Errorf("volume %v is not an emptyDir: it could keep state past the run", m["name"])
			}
		}
	}
	if len(refs) != 2 {
		t.Fatalf("two runs share a workload: %v", refs)
	}
}
