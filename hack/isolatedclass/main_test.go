package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const samplePath = "../../controller/config/samples/agentproviderclass-agent-sandbox.yaml"

// hostile is a value that would run a command if it were pasted into shell source,
// inside single quotes, double quotes or neither.
const hostile = `x'"; touch PWNED; echo "$(touch PWNED)` + "`touch PWNED`'\nnext: line"

func sample(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(samplePath)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// field returns the decoded value of the rendered manifest's "<indent><key>: " line.
func field(t *testing.T, manifest, prefix string) string {
	t.Helper()
	for _, line := range strings.Split(manifest, "\n") {
		if v, ok := strings.CutPrefix(line, prefix+": "); ok {
			var s string
			if err := json.Unmarshal([]byte(v), &s); err != nil {
				t.Fatalf("%s: %q is not a quoted string: %v", prefix, v, err)
			}
			return s
		}
	}
	t.Fatalf("no %q line in:\n%s", prefix, manifest)
	return ""
}

func envOf(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func liveJSON(t *testing.T, iso string, params map[string]string) []byte {
	t.Helper()
	var c liveClass
	c.Spec.DefaultIsolationClass, c.Spec.Parameters = iso, params
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestRenderFirstInstall: with no live class and nothing given, the sample's values.
func TestRenderFirstInstall(t *testing.T) {
	out, err := render(sample(t), nil, envOf(nil))
	if err != nil {
		t.Fatal(err)
	}
	m := string(out)
	if got := field(t, m, "  defaultIsolationClass"); got != "gvisor" {
		t.Errorf("isolation = %q, want gvisor", got)
	}
	if !strings.Contains(m, `"ISOLATION:gvisor"`) {
		t.Error("capability ISOLATION:gvisor missing")
	}
	for _, s := range settings {
		if got := field(t, m, "    "+s.param); got != "" {
			t.Errorf("%s = %q, want empty", s.param, got)
		}
	}
}

// TestRenderKeepsLiveAndOverrides: the live class's values stay unless the
// environment gives one; a given "" clears; an empty ISOLATION_CLASS is not given.
func TestRenderKeepsLiveAndOverrides(t *testing.T) {
	live := liveJSON(t, "kata-vm-isolation", map[string]string{
		"tolerations":            "sandbox=kata:NoSchedule",
		"readOnlyRootFilesystem": "true",
		"scratchSize":            "3Gi",
		"limits":                 "memory=1Gi",
	})
	out, err := render(sample(t), live, envOf(map[string]string{
		"ISOLATION_CLASS":  "",
		"RUNTIME_SCRATCH":  "5Gi",
		"RUNTIME_LIMITS":   "",
		"RUNTIME_REQUESTS": "cpu=250m",
	}))
	if err != nil {
		t.Fatal(err)
	}
	m := string(out)
	if got := field(t, m, "  defaultIsolationClass"); got != "kata-vm-isolation" {
		t.Errorf("isolation = %q, want the live kata-vm-isolation", got)
	}
	if !strings.Contains(m, `"ISOLATION:kata-vm-isolation"`) {
		t.Error("capability does not follow the isolation class")
	}
	for param, want := range map[string]string{
		"tolerations":            "sandbox=kata:NoSchedule", // live
		"readOnlyRootFilesystem": "true",                    // live
		"scratchSize":            "5Gi",                     // given
		"limits":                 "",                        // given "": cleared
		"requests":               "cpu=250m",                // given
		"runAsUser":              "",                        // neither
	} {
		if got := field(t, m, "    "+param); got != want {
			t.Errorf("%s = %q, want %q", param, got, want)
		}
	}
}

// TestRenderQuotesHostileValues: a value from the cluster or the caller comes out as
// one quoted YAML string, not as extra YAML or anything else.
func TestRenderQuotesHostileValues(t *testing.T) {
	out, err := render(sample(t), liveJSON(t, "gvisor", map[string]string{"tolerations": hostile}),
		envOf(map[string]string{"RUNTIME_LIMITS": hostile}))
	if err != nil {
		t.Fatal(err)
	}
	m := string(out)
	for _, prefix := range []string{"    tolerations", "    limits"} {
		if got := field(t, m, prefix); got != hostile {
			t.Errorf("%s = %q, want the value verbatim", prefix, got)
		}
	}
	if strings.Contains(m, "\nnext: line") {
		t.Error("a newline in a value became a YAML line")
	}
}

// TestRenderRejectsBadInput: a live class that is not JSON, a sample missing a
// setting's line, or an isolation class that is not a RuntimeClass name (from the
// cluster or the caller; one starting with "-" would reach kubectl as a flag) is an
// error rather than a silently dropped setting.
func TestRenderRejectsBadInput(t *testing.T) {
	for _, iso := range []string{"--kubeconfig=/tmp/x", "-o", "Gvisor", hostile, strings.Repeat("a", 254)} {
		if _, err := render(sample(t), liveJSON(t, iso, nil), envOf(nil)); err == nil {
			t.Errorf("live isolation class %q accepted", iso)
		}
		if _, err := render(sample(t), nil, envOf(map[string]string{"ISOLATION_CLASS": iso})); err == nil {
			t.Errorf("ISOLATION_CLASS=%q accepted", iso)
		}
	}
	if _, err := render(sample(t), liveJSON(t, "kata-vm-isolation", nil), envOf(nil)); err != nil {
		t.Errorf("kata-vm-isolation rejected: %v", err)
	}
	if _, err := render(sample(t), []byte("Error from server"), envOf(nil)); err == nil {
		t.Error("non-JSON live class accepted")
	}
	broken := strings.Replace(string(sample(t)), "    scratchSize: \"\"\n", "", 1)
	if _, err := render([]byte(broken), nil, envOf(nil)); err == nil || !strings.Contains(err.Error(), "scratchSize") {
		t.Errorf("sample without scratchSize: err = %v", err)
	}
}

// fakeKubectl serves apply.sh's calls from FAKE_DIR: "live" (and "live.code") for
// the class read, "applied" saves the manifest a create or patch was given, and
// "patched" marks a patch. The local patch that drops policy fields passes its
// input through. There is no "apply": it would erase admin-added fields.
const fakeKubectl = `#!/usr/bin/env bash
d=$FAKE_DIR
args="$*"
echo "$args" >> "$d/calls"
case "$args" in
  *"get agentproviderclasses.agents.x-k8s.io isolated"*"--ignore-not-found -o json")
    [ -f "$d/live" ] && cat "$d/live"
    exit "$(cat "$d/live.code" 2>/dev/null || echo 0)";;
  *"get agentproviderclasses.agents.x-k8s.io --ignore-not-found -o name -- isolated") [ -f "$d/live" ] && echo agentproviderclass.agents.x-k8s.io/isolated; exit 0;;
  *"create -f -"*) cat > "$d/applied";;
  *"patch --local -f - --type=merge -o json -p "*) cat;; # drops policy fields; the isolated sample sets none
  *"patch agentproviderclasses.agents.x-k8s.io --type=merge --patch-file=/dev/stdin -- isolated") cat > "$d/applied"; touch "$d/patched";;
  *"get agentproviderclasses.agents.x-k8s.io isolated"*jsonpath*) if [ -f "$d/iso" ]; then cat "$d/iso"; else printf gvisor; fi;;
  *"get runtimeclass"*) exit 0;;
  *) echo "fake kubectl: unexpected call: $args" >&2; exit 99;;
esac
`

type applyRun struct {
	out, applied, dir, calls string
	err                      error
}

func runApply(t *testing.T, live string, liveCode string, env ...string) applyRun {
	return runApplyIso(t, "", live, liveCode, env...)
}

// runApplyIso is runApply with the isolation class the fake reports after the apply
// (as if the class changed under it); "" means gvisor.
func runApplyIso(t *testing.T, iso, live, liveCode string, env ...string) applyRun {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "isolatedclass")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	kubectl := filepath.Join(dir, "kubectl")
	if err := os.WriteFile(kubectl, []byte(fakeKubectl), 0o755); err != nil {
		t.Fatal(err)
	}
	if live != "" {
		os.WriteFile(filepath.Join(dir, "live"), []byte(live), 0o644)
	}
	if liveCode != "" {
		os.WriteFile(filepath.Join(dir, "live.code"), []byte(liveCode), 0o644)
	}
	if iso != "" {
		os.WriteFile(filepath.Join(dir, "iso"), []byte(iso), 0o644)
	}
	sampleAbs, _ := filepath.Abs(samplePath)
	script, _ := filepath.Abs("apply.sh")
	cmd := exec.Command(script, sampleAbs)
	cmd.Dir = dir
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "FAKE_DIR=" + dir, "KUBECTL=" + kubectl, "RENDER=" + bin}, env...)
	out, err := cmd.CombinedOutput()
	applied, _ := os.ReadFile(filepath.Join(dir, "applied"))
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	return applyRun{out: string(out), applied: string(applied), dir: dir, calls: string(calls), err: err}
}

// TestApplyStopsWhenLiveClassUnreadable: a read failure other than NotFound (a
// timeout here) applies nothing, so a redeploy cannot reset the live settings.
func TestApplyStopsWhenLiveClassUnreadable(t *testing.T) {
	r := runApply(t, "", "1")
	if r.err == nil {
		t.Fatalf("apply.sh succeeded with an unreadable class:\n%s", r.out)
	}
	if r.applied != "" {
		t.Errorf("applied a class anyway:\n%s", r.applied)
	}
}

// TestApplyFirstInstallAndHostileValues: NotFound (empty output) applies the
// sample's defaults; a hostile live value is applied as data and runs nothing.
func TestApplyFirstInstallAndHostileValues(t *testing.T) {
	r := runApply(t, "", "")
	if r.err != nil {
		t.Fatalf("first install: %v\n%s", r.err, r.out)
	}
	if got := field(t, r.applied, "  defaultIsolationClass"); got != "gvisor" {
		t.Errorf("first install isolation = %q", got)
	}

	live := liveJSON(t, "gvisor", map[string]string{"tolerations": hostile, "scratchSize": "3Gi"})
	r = runApply(t, string(live), "", "RUNTIME_LIMITS="+hostile)
	if r.err != nil {
		t.Fatalf("redeploy: %v\n%s", r.err, r.out)
	}
	if _, err := os.Stat(filepath.Join(r.dir, "PWNED")); err == nil {
		t.Fatal("a class value ran a command")
	}
	for prefix, want := range map[string]string{"    tolerations": hostile, "    limits": hostile, "    scratchSize": "3Gi"} {
		if got := field(t, r.applied, prefix); got != want {
			t.Errorf("%s = %q, want %q", prefix, got, want)
		}
	}
}

// TestApplyRuntimeClassNameIsAnOperand: the isolation class read back from the
// cluster goes to kubectl after "--", and one that is not a RuntimeClass name (here
// a flag) never reaches kubectl at all.
func TestApplyRuntimeClassNameIsAnOperand(t *testing.T) {
	r := runApply(t, "", "")
	if r.err != nil {
		t.Fatalf("apply: %v\n%s", r.err, r.out)
	}
	if !strings.Contains(r.calls, "get runtimeclass -- gvisor") {
		t.Errorf("RuntimeClass lookup not after --:\n%s", r.calls)
	}

	r = runApplyIso(t, "--kubeconfig=/tmp/evil", "", "")
	if r.err != nil {
		t.Fatalf("apply: %v\n%s", r.err, r.out)
	}
	if strings.Contains(r.calls, "evil") || strings.Contains(r.calls, "get runtimeclass") {
		t.Errorf("a flag-shaped isolation class reached kubectl:\n%s", r.calls)
	}
	if !strings.Contains(r.out, "not a RuntimeClass name") {
		t.Errorf("no warning for a bad isolation class:\n%s", r.out)
	}
}

// TestApplyCreatesOrPatchesNeverApplies: a first install creates the class, and a
// redeploy merge-patches it, so fields the sample omits (tenants, identity grants)
// survive however an administrator wrote them. Nothing is `kubectl apply`'d.
func TestApplyCreatesOrPatchesNeverApplies(t *testing.T) {
	r := runApply(t, "", "")
	if r.err != nil {
		t.Fatalf("first install: %v\n%s", r.err, r.out)
	}
	if _, err := os.Stat(filepath.Join(r.dir, "patched")); err == nil || !strings.Contains(r.calls, "create -f -") {
		t.Errorf("first install did not create the class:\n%s", r.calls)
	}
	live := liveJSON(t, "gvisor", map[string]string{"scratchSize": "3Gi"})
	r = runApply(t, string(live), "")
	if r.err != nil {
		t.Fatalf("redeploy: %v\n%s", r.err, r.out)
	}
	if _, err := os.Stat(filepath.Join(r.dir, "patched")); err != nil || strings.Contains(r.calls, "create -f -") {
		t.Errorf("redeploy did not patch the existing class:\n%s", r.calls)
	}
	if got := field(t, r.applied, "    scratchSize"); got != "3Gi" {
		t.Errorf("patched scratchSize = %q, want the live 3Gi", got)
	}
	for _, line := range strings.Split(r.calls, "\n") {
		if strings.Contains(line, " apply ") || strings.HasPrefix(line, "apply ") {
			t.Errorf("kubectl apply was called: %q", line)
		}
	}
}
