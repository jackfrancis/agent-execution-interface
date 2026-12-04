package runtimespec

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	psaapi "k8s.io/pod-security-admission/api"
	"k8s.io/pod-security-admission/policy"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// params adapts a map to the aei.Config.Param signature ParsePodShape takes.
func params(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func testPod(t *testing.T, shape PodShape) corev1.PodSpec {
	t.Helper()
	return PodSpec(Options{Image: "img", Shape: shape},
		aei.RunSpec{ID: "run-1", App: "gofer", Isolation: "kata-vm-isolation"},
		aei.Credential{Value: "tok"}, time.Unix(1700000000, 0))
}

// restrictedViolations evaluates a pod against the Pod Security "restricted"
// profile with the upstream admission library, as the API server would.
func restrictedViolations(ps corev1.PodSpec) []string {
	eval, err := policy.NewEvaluator(policy.DefaultChecks(), nil)
	if err != nil {
		panic(err)
	}
	var out []string
	for _, r := range eval.EvaluatePod(psaapi.LevelVersion{Level: psaapi.LevelRestricted, Version: psaapi.LatestVersion()}, &metav1.ObjectMeta{Name: "p"}, &ps) {
		if !r.Allowed {
			out = append(out, r.ForbiddenReason+": "+r.ForbiddenDetail)
		}
	}
	return out
}

// TestDefaultPodShapeIsRestricted: with no class parameters, a run pod meets the
// Pod Security "restricted" profile, runs as UID/GID 65532 with RuntimeDefault
// seccomp, drops every capability, and mounts no ServiceAccount token.
func TestDefaultPodShapeIsRestricted(t *testing.T) {
	shape, err := ParsePodShape(params(nil))
	if err != nil {
		t.Fatal(err)
	}
	ps := testPod(t, shape)
	if v := restrictedViolations(ps); len(v) > 0 {
		t.Fatalf("default run pod violates restricted: %v", v)
	}
	sc := ps.SecurityContext
	if sc == nil || sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot || *sc.RunAsUser != DefaultRunAsUser || *sc.RunAsGroup != DefaultRunAsUser {
		t.Errorf("pod securityContext = %+v, want non-root UID/GID %d", sc, DefaultRunAsUser)
	}
	if sc.SeccompProfile == nil || sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("seccomp = %+v, want RuntimeDefault", sc.SeccompProfile)
	}
	if ps.AutomountServiceAccountToken == nil || *ps.AutomountServiceAccountToken {
		t.Errorf("automountServiceAccountToken = %v, want false", ps.AutomountServiceAccountToken)
	}
	c := ps.Containers[0].SecurityContext
	if c == nil || *c.AllowPrivilegeEscalation || *c.ReadOnlyRootFilesystem || len(c.Capabilities.Drop) != 1 || c.Capabilities.Drop[0] != "ALL" {
		t.Errorf("container securityContext = %+v, want no escalation, writable root, drop ALL", c)
	}
	if len(ps.Volumes) != 0 || len(ps.Containers[0].VolumeMounts) != 0 {
		t.Errorf("want no volumes by default, got %v", ps.Volumes)
	}
	if len(ps.Containers[0].Resources.Requests) != 0 || len(ps.Containers[0].Resources.Limits) != 0 {
		t.Errorf("want no resources by default, got %+v", ps.Containers[0].Resources)
	}
}

// TestPodShapeFromParameters: every parameter reaches the pod, and the result is
// still restricted.
func TestPodShapeFromParameters(t *testing.T) {
	shape, err := ParsePodShape(params(map[string]string{
		"runAsUser":                    "1000",
		"readOnlyRootFilesystem":       "true",
		"scratchSize":                  "3Gi",
		"requests":                     "cpu=250m, memory=512Mi",
		"limits":                       "memory=2Gi,ephemeral-storage=4Gi",
		"automountServiceAccountToken": "true",
	}))
	if err != nil {
		t.Fatal(err)
	}
	ps := testPod(t, shape)
	if v := restrictedViolations(ps); len(v) > 0 {
		t.Fatalf("shaped run pod violates restricted: %v", v)
	}
	if *ps.SecurityContext.RunAsUser != 1000 || *ps.SecurityContext.RunAsGroup != 1000 {
		t.Errorf("runAsUser/Group = %d/%d, want 1000", *ps.SecurityContext.RunAsUser, *ps.SecurityContext.RunAsGroup)
	}
	if !*ps.AutomountServiceAccountToken {
		t.Error("automountServiceAccountToken not set")
	}
	c := ps.Containers[0]
	if !*c.SecurityContext.ReadOnlyRootFilesystem {
		t.Error("readOnlyRootFilesystem not set")
	}
	if len(ps.Volumes) != 1 || ps.Volumes[0].EmptyDir == nil || ps.Volumes[0].EmptyDir.SizeLimit.Cmp(resource.MustParse("3Gi")) != 0 {
		t.Fatalf("volumes = %+v, want one 3Gi emptyDir", ps.Volumes)
	}
	if len(c.VolumeMounts) != 1 || c.VolumeMounts[0].MountPath != ScratchPath || c.VolumeMounts[0].Name != ps.Volumes[0].Name {
		t.Errorf("mounts = %+v, want the scratch volume at %s", c.VolumeMounts, ScratchPath)
	}
	want := map[corev1.ResourceName]string{corev1.ResourceCPU: "250m", corev1.ResourceMemory: "512Mi"}
	for n, q := range want {
		if got := c.Resources.Requests[n]; got.Cmp(resource.MustParse(q)) != 0 {
			t.Errorf("request %s = %s, want %s", n, got.String(), q)
		}
	}
	if got := c.Resources.Limits[corev1.ResourceMemory]; got.Cmp(resource.MustParse("2Gi")) != 0 {
		t.Errorf("memory limit = %s, want 2Gi", got.String())
	}
	if got := c.Resources.Limits[corev1.ResourceEphemeralStorage]; got.Cmp(resource.MustParse("4Gi")) != 0 {
		t.Errorf("ephemeral-storage limit = %s, want 4Gi", got.String())
	}
}

// TestPodShapeSharesNothingBetweenPods: two pods from one shape do not alias its
// resource lists or scratch size.
func TestPodShapeSharesNothingBetweenPods(t *testing.T) {
	shape, err := ParsePodShape(params(map[string]string{"limits": "memory=1Gi", "scratchSize": "1Gi"}))
	if err != nil {
		t.Fatal(err)
	}
	a, b := testPod(t, shape), testPod(t, shape)
	a.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("9Gi")
	*a.Volumes[0].EmptyDir.SizeLimit = resource.MustParse("9Gi")
	if got := b.Containers[0].Resources.Limits[corev1.ResourceMemory]; got.Cmp(resource.MustParse("1Gi")) != 0 {
		t.Errorf("second pod's limit changed with the first's: %s", got.String())
	}
	if got := shape.Limits[corev1.ResourceMemory]; got.Cmp(resource.MustParse("1Gi")) != 0 {
		t.Errorf("shape's limit changed with a pod's: %s", got.String())
	}
	if b.Volumes[0].EmptyDir.SizeLimit.Cmp(resource.MustParse("1Gi")) != 0 || shape.Scratch.Cmp(resource.MustParse("1Gi")) != 0 {
		t.Error("scratch size shared between pods")
	}
}

// TestParsePodShapeRejectsMalformed: a bad value fails, naming the parameter.
func TestParsePodShapeRejectsMalformed(t *testing.T) {
	for _, tc := range []struct{ param, value string }{
		{"runAsUser", "0"},
		{"runAsUser", "-1"},
		{"runAsUser", "nobody"},
		{"runAsUser", "2147483648"}, // above Kubernetes' UID range
		{"readOnlyRootFilesystem", "yes"},
		{"automountServiceAccountToken", "1"},
		{"scratchSize", "lots"},
		{"scratchSize", "0"},
		{"requests", "cpu"},
		{"requests", "gpu=1"},
		{"requests", "cpu=-1"},
		{"limits", "memory=1Gi,memory=2Gi"},
		{"limits", "memory="},
	} {
		_, err := ParsePodShape(params(map[string]string{tc.param: tc.value}))
		if err == nil || !strings.Contains(err.Error(), tc.param) {
			t.Errorf("%s=%q: err = %v, want an error naming %s", tc.param, tc.value, err, tc.param)
		}
	}
	if s, err := ParsePodShape(params(map[string]string{"runAsUser": "2147483647"})); err != nil || s.RunAsUser != 2147483647 {
		t.Errorf("runAsUser at Kubernetes' maximum UID: shape %+v, err %v", s, err)
	}
	if _, err := ParsePodShape(params(map[string]string{"requests": "memory=2Gi", "limits": "memory=1Gi"})); err == nil {
		t.Error("a request above its limit was accepted")
	}
}
