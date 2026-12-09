package main

import (
	"bytes"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/providers/internal/runtimespec"
)

// TestRuntimeNamespaceCommand: the command prints the name AEI resolves and the
// manifest AEI would create, and refuses what AEI would not accept.
func TestRuntimeNamespaceCommand(t *testing.T) {
	want, _ := runtimespec.Namespace("{app}-runtime", aei.RunSpec{AppNamespace: "gofer", App: "gofer"})
	var out bytes.Buffer
	if err := run([]string{"-template", "{app}-runtime", "-namespace", "gofer", "-app", "gofer"}, &out); err != nil || strings.TrimSpace(out.String()) != want {
		t.Fatalf("name = %q, %v; want %q", out.String(), err, want)
	}

	out.Reset()
	if err := run([]string{"-template", "{app}-runtime", "-namespace", "gofer", "-app", "gofer", "-origin-uid", "u1", "-runtime-egress", "admin", "-o", "yaml"}, &out); err != nil {
		t.Fatal(err)
	}
	var ns corev1.Namespace
	if err := yaml.Unmarshal(out.Bytes(), &ns); err != nil {
		t.Fatal(err)
	}
	m := runtimespec.RuntimeNamespace(want, runtimespec.Owner{Namespace: "gofer", App: "gofer"}, "u1", runtimespec.EgressAdmin)
	if ns.Name != want || len(ns.Labels) != len(m.Labels) || ns.Annotations[runtimespec.RuntimeOriginNamespaceUID] != "u1" || ns.Labels[runtimespec.EgressOwnerLabel] != "" {
		t.Errorf("manifest = %+v, want %+v", ns.ObjectMeta, m.ObjectMeta)
	}

	for _, args := range [][]string{
		{"-template", "literal"},
		{"-template", "{app}-runtime", "-namespace", "gofer", "-app", "gofer", "-o", "yaml"}, // no origin UID
		{"-template", "{app}-runtime", "-runtime-egress", "nope"},
		{"-template", "{app}-runtime", "-o", "json"},
	} {
		if err := run(args, &bytes.Buffer{}); err == nil {
			t.Errorf("run(%q) succeeded", args)
		}
	}
}
