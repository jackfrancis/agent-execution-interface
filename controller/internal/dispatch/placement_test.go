package dispatch

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/control"
	"github.com/jackfrancis/agent-execution-interface/providers/k8sjob"
)

// placementKube is the cluster "test-k8s-job" creates its Jobs in; each test
// using it sets a fresh one first, so no Job outlives its test.
var placementKube *k8sfake.Clientset

// "test-k8s-job" is the real k8s-job provider over placementKube instead of an
// in-cluster client, with k8s-job's own origin binder.
func init() {
	aei.Register("test-k8s-job", func(cfg aei.Config) (aei.Launcher, error) {
		return k8sjob.New(placementKube, k8sjob.Options{Namespace: cfg.Param("namespace"), Image: "img:1", ControlURL: "http://cp/aei/v1alpha1"}), nil
	})
	aei.RegisterOriginBinder("test-k8s-job", func(cfg aei.Config, spec aei.RunSpec) bool {
		return aei.BindsOrigin("k8s-job", cfg, spec)
	})
}

// TestDispatchPlacesRunsAsTheClassIsNow: two dispatches through one class, with
// the class edited in between from a literal namespace to a per-app one. The
// second run's Job is created in the app's own runtime namespace, owned by the
// app and marked with its origin namespace's UID: the launcher that places it is
// built from the edited class, not reused from the first dispatch.
func TestDispatchPlacesRunsAsTheClassIsNow(t *testing.T) {
	ctx := context.Background()
	scheme := uidScheme(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team", UID: types.UID("uid-team")}}
	placementKube = k8sfake.NewSimpleClientset(ns.DeepCopy(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "shared"}})
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "pyfer", Namespace: "team", UID: types.UID("uid-sa")}}
	class := uidClass("placed", "test-k8s-job")
	class.Spec.Parameters = map[string]string{"namespace": "shared"}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, sa, pyferApp("placed", "pyfer"), class).Build()

	plane := control.New(control.Config{Secret: []byte("k")})
	h := NewHandler(plane, reviewed, c)
	h.SetLiveReader(c)
	mux := http.NewServeMux()
	plane.RegisterRoutes(mux)
	h.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	// dispatchJob dispatches one run and returns the Job created for that run.
	dispatchJob := func() batchv1.Job {
		t.Helper()
		resp := do(t, http.MethodPost, srv.URL+"/aei/v1alpha1/dispatch", "pyfer", dispatchRequest{App: "pyfer", TaskRef: "item://1", TimeoutSeconds: 30})
		defer resp.Body.Close()
		var accepted struct {
			RunID string `json:"runId"`
		}
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("dispatch: status %d, want 202", resp.StatusCode)
		}
		if err := json.NewDecoder(resp.Body).Decode(&accepted); err != nil || accepted.RunID == "" {
			t.Fatalf("dispatch: run id %q, %v", accepted.RunID, err)
		}
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			jobs, err := placementKube.BatchV1().Jobs("").List(ctx, metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for _, j := range jobs.Items {
				if jobRunID(j) == accepted.RunID {
					return j
				}
			}
		}
		t.Fatalf("no Job was created for run %s", accepted.RunID)
		return batchv1.Job{}
	}

	if job := dispatchJob(); job.Namespace != "shared" {
		t.Fatalf("literal class: Job in %q, want shared", job.Namespace)
	}

	class.Spec.Parameters["namespace"] = "{app}-runtime"
	if err := c.Update(ctx, class); err != nil {
		t.Fatal(err)
	}
	job := dispatchJob()
	if job.Namespace == "shared" || !strings.HasPrefix(job.Namespace, "team-pyfer-runtime-") {
		t.Fatalf("after the edit to {app}: Job in %q, want team/pyfer's own runtime namespace", job.Namespace)
	}
	placed, err := placementKube.CoreV1().Namespaces().Get(ctx, job.Namespace, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{
		"agents.x-k8s.io/runtime-origin-namespace":     "team",
		"agents.x-k8s.io/runtime-origin-app":           "pyfer",
		"agents.x-k8s.io/runtime-origin-namespace-uid": "uid-team",
	} {
		if got := placed.Annotations[k]; got != want {
			t.Errorf("runtime namespace %q: %s = %q, want %q", job.Namespace, k, got, want)
		}
	}
	if placed.Labels["agents.x-k8s.io/runtime-owner"] != "app" {
		t.Errorf("runtime namespace %q labels = %v, want an app owner", job.Namespace, placed.Labels)
	}
}

// jobRunID is the run id a Job's runtime container is given.
func jobRunID(j batchv1.Job) string {
	for _, c := range j.Spec.Template.Spec.Containers {
		for _, e := range c.Env {
			if e.Name == aei.EnvRunID {
				return e.Value
			}
		}
	}
	return ""
}
