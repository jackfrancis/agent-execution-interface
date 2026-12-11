// Package installsubstrate tests hack/install-agent-substrate.sh with every tool it
// runs stubbed (git, go, the container engine, kind, kubectl and upstream's own
// installer), so nothing is cloned, built or applied.
package installsubstrate

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const script = "../install-agent-substrate.sh"

// isolatedEnv is a subprocess environment built from nothing: none of the caller's
// variables (no KUBECTL_BIN, KUBECONFIG, PROVIDER, SUBSTRATE_REGISTRY, ...) reach
// the script. It gets the given PATH, a HOME and TMPDIR of its own, an empty
// kubeconfig of its own, and then only the variables a test sets.
func isolatedEnv(t *testing.T, root, path string, vars ...string) []string {
	t.Helper()
	home := filepath.Join(root, "home")
	tmp := filepath.Join(root, "tmp")
	for _, d := range []string{home, tmp} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	kubeconfig := filepath.Join(home, "kubeconfig")
	if err := os.WriteFile(kubeconfig, []byte("apiVersion: v1\nkind: Config\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return append([]string{"PATH=" + path, "HOME=" + home, "TMPDIR=" + tmp, "KUBECONFIG=" + kubeconfig}, vars...)
}

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
}

// TestRelativeKubectlBinReachesUpstream: with KUBECTL_BIN given as a relative path,
// the script's own kubectl calls and upstream's installer (which runs bare
// `kubectl` from PATH, from another directory) both use the selected client, never
// the one PATH would otherwise find.
func TestRelativeKubectlBinReachesUpstream(t *testing.T) {
	abs, err := filepath.Abs(script)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	log := filepath.Join(root, "calls")
	work := filepath.Join(root, "work")   // where make would run it from
	stubs := filepath.Join(root, "stubs") // git, go, engine, kind
	path := filepath.Join(root, "path")   // a fallback kubectl that must not be used
	cache := filepath.Join(root, "cache") // the substrate checkout

	ok := "#!/bin/sh\nexit 0\n"
	write(t, filepath.Join(stubs, "git"), ok)
	write(t, filepath.Join(stubs, "go"), ok)
	write(t, filepath.Join(stubs, "engine"), "#!/bin/sh\ncase \"$*\" in *State.Running*) echo true;; esac\nexit 0\n")
	write(t, filepath.Join(stubs, "kind"), "#!/bin/sh\ncase \"$*\" in *kubeconfig*) echo 'apiVersion: v1';; esac\nexit 0\n")
	write(t, filepath.Join(path, "kubectl"), "#!/bin/sh\necho \"fallback $*\" >> "+log+"\n")
	write(t, filepath.Join(work, "tools", "kubectl"), "#!/bin/sh\necho \"selected $*\" >> "+log+"\n")
	if err := os.MkdirAll(filepath.Join(cache, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(cache, "hack", "install-ate-kind.sh"), "#!/bin/sh\nkubectl upstream-call\n")

	cmd := exec.Command("bash", abs)
	cmd.Dir = work
	cmd.Env = isolatedEnv(t, root, path+":"+stubs+":/usr/bin:/bin",
		"KUBECTL_BIN=./tools/kubectl", "KIND="+filepath.Join(stubs, "kind"), "ENGINE="+filepath.Join(stubs, "engine"),
		"CACHE_DIR="+cache, "KIND_CLUSTER=dev")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("install-agent-substrate.sh: %v\n%s", err, out)
	}
	calls, _ := os.ReadFile(log)
	if strings.Contains(string(calls), "fallback") {
		t.Errorf("a call used the fallback kubectl:\n%s", calls)
	}
	for _, want := range []string{"selected upstream-call", "selected --context kind-dev apply -f -"} {
		if !strings.Contains(string(calls), want) {
			t.Errorf("missing %q in:\n%s", want, calls)
		}
	}
}

// makeState is what a calling make hands a recipe: MAKEFLAGS carries its
// command-line assignments (here a provider override), which any make run below
// would read as its own command-line variables.
var makeState = []string{"MAKEFLAGS= -- PROVIDER=review-label", "MFLAGS=-s", "MAKELEVEL=1"}

// TestUpstreamGetsNoMakeState: install-agent-substrate.sh hands upstream's
// installer none of the calling make's state.
func TestUpstreamGetsNoMakeState(t *testing.T) {
	abs, err := filepath.Abs(script)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	log := filepath.Join(root, "seen")
	stubs := filepath.Join(root, "stubs")
	cache := filepath.Join(root, "cache")
	ok := "#!/bin/sh\nexit 0\n"
	write(t, filepath.Join(stubs, "git"), ok)
	write(t, filepath.Join(stubs, "go"), ok)
	write(t, filepath.Join(stubs, "kubectl"), ok)
	write(t, filepath.Join(stubs, "engine"), "#!/bin/sh\ncase \"$*\" in *State.Running*) echo true;; esac\nexit 0\n")
	write(t, filepath.Join(stubs, "kind"), "#!/bin/sh\ncase \"$*\" in *kubeconfig*) echo 'apiVersion: v1';; esac\nexit 0\n")
	if err := os.MkdirAll(filepath.Join(cache, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(cache, "hack", "install-ate-kind.sh"),
		"#!/bin/sh\necho \"MAKEFLAGS=${MAKEFLAGS-unset} MFLAGS=${MFLAGS-unset} MAKELEVEL=${MAKELEVEL-unset}\" > "+log+"\n")
	cmd := exec.Command("bash", abs)
	cmd.Dir = root
	cmd.Env = append(isolatedEnv(t, root, stubs+":/usr/bin:/bin",
		"KUBECTL_BIN="+filepath.Join(stubs, "kubectl"), "KIND="+filepath.Join(stubs, "kind"), "ENGINE="+filepath.Join(stubs, "engine"),
		"CACHE_DIR="+cache, "KIND_CLUSTER=dev"), makeState...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("install-agent-substrate.sh: %v\n%s", err, out)
	}
	if got, _ := os.ReadFile(log); strings.TrimSpace(string(got)) != "MAKEFLAGS=unset MFLAGS=unset MAKELEVEL=unset" {
		t.Errorf("upstream's installer got the calling make's state: %s", got)
	}
}

// TestUpstreamMakeGetsNoProviderOverride: build-ateom-image.sh runs upstream's
// `make ldflags` (a real make here, in a stub checkout) without the calling make's
// state, so upstream never sees its command-line PROVIDER.
func TestUpstreamMakeGetsNoProviderOverride(t *testing.T) {
	abs, err := filepath.Abs("../build-ateom-image.sh")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	log := filepath.Join(root, "seen")
	stubs := filepath.Join(root, "stubs")
	cache := filepath.Join(root, "cache")
	write(t, filepath.Join(stubs, "go"), "#!/bin/sh\necho arm64\n")
	write(t, filepath.Join(cache, "Makefile"),
		"ldflags:\n\t@echo 'PROVIDER $(origin PROVIDER) [$(value PROVIDER)]' > "+log+"\n\t@echo -X=main.version=test\n")
	write(t, filepath.Join(cache, "hack", "run-tool.sh"), "#!/bin/sh\necho localhost:5001/ateom-gvisor-x@sha256:0\n")
	cmd := exec.Command("bash", abs)
	cmd.Dir = root
	// PATH keeps the caller's directories after the stubs, for the real make (and
	// bash, mktemp, ...) under test; no variable of the caller's comes along.
	cmd.Env = append(isolatedEnv(t, root, stubs+":"+os.Getenv("PATH"),
		"CACHE_DIR="+cache, "SUBSTRATE_REGISTRY=localhost:5001"), makeState...)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("build-ateom-image.sh: %v\n%s", err, out)
	}
	if strings.TrimSpace(string(out)) != "localhost:5001/ateom-gvisor-x@sha256:0" {
		t.Errorf("build-ateom-image.sh printed %q", out)
	}
	got, err := os.ReadFile(log)
	if err != nil {
		t.Fatalf("upstream's make ldflags did not run: %v", err)
	}
	if strings.TrimSpace(string(got)) != "PROVIDER undefined []" {
		t.Errorf("upstream's make saw the calling make's override: %s", got)
	}
}
