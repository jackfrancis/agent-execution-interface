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
	cmd.Env = append(os.Environ(),
		"PATH="+path+":"+stubs+":/usr/bin:/bin",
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
