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

var goferArgs = []string{"-template", "{app}-runtime", "-namespace", "gofer", "-app", "gofer", "-origin-uid", "u1"}

func runArgs(t *testing.T, in string, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := run(args, strings.NewReader(in), &out)
	return out.String(), err
}

// TestRuntimeNamespaceCommand: the command prints the name AEI resolves and the
// manifest AEI would create, and refuses what AEI would not accept.
func TestRuntimeNamespaceCommand(t *testing.T) {
	want, _ := runtimespec.Namespace("{app}-runtime", aei.RunSpec{AppNamespace: "gofer", App: "gofer"})
	if out, err := runArgs(t, "", "-template", "{app}-runtime", "-namespace", "gofer", "-app", "gofer"); err != nil || strings.TrimSpace(out) != want {
		t.Fatalf("name = %q, %v; want %q", out, err, want)
	}

	out, err := runArgs(t, "", append(goferArgs, "-runtime-egress", "admin", "-o", "yaml")...)
	if err != nil {
		t.Fatal(err)
	}
	var ns corev1.Namespace
	if err := yaml.Unmarshal([]byte(out), &ns); err != nil {
		t.Fatal(err)
	}
	m := runtimespec.RuntimeNamespace(want, runtimespec.Owner{Namespace: "gofer", App: "gofer", NamespaceUID: "u1"}, runtimespec.EgressAdmin)
	if ns.Name != want || len(ns.Labels) != len(m.Labels) || ns.Annotations[runtimespec.RuntimeOriginNamespaceUID] != "u1" || ns.Labels[runtimespec.EgressOwnerLabel] != "" {
		t.Errorf("manifest = %+v, want %+v", ns.ObjectMeta, m.ObjectMeta)
	}

	for _, args := range [][]string{
		{"-template", "literal"},
		{"-template", "{app}-runtime", "-namespace", "gofer", "-app", "gofer", "-o", "yaml"}, // no origin UID
		{"-template", "{app}-runtime", "-namespace", "gofer", "-app", "gofer", "-verify"},    // no origin UID
		{"-template", "{app}-runtime", "-runtime-egress", "nope"},
		{"-template", "{app}-runtime", "-o", "json"},
	} {
		if _, err := runArgs(t, "", args...); err == nil {
			t.Errorf("run(%q) succeeded", args)
		}
	}
}

// TestRuntimeNamespaceVerify: -verify accepts the staged manifest and refuses a
// namespace that is unmarked, another tenant's, or marked for an origin namespace
// since deleted and created again, rather than overwriting its marks.
func TestRuntimeNamespaceVerify(t *testing.T) {
	staged, err := runArgs(t, "", append(goferArgs, "-o", "yaml")...)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := runArgs(t, staged, append(goferArgs, "-verify")...); err != nil || !strings.Contains(out, "is marked for") {
		t.Fatalf("verify staged = %q, %v", out, err)
	}
	name, _ := runtimespec.Namespace("{app}-runtime", aei.RunSpec{AppNamespace: "gofer", App: "gofer"})
	unmarked := "apiVersion: v1\nkind: Namespace\nmetadata:\n  name: " + name + "\n"
	for _, tc := range []struct {
		name, in string
		args     []string
		want     string
	}{
		{"unmarked", unmarked, goferArgs, "no AEI runtime owner"},
		{"recreated origin", staged, []string{"-template", "{app}-runtime", "-namespace", "gofer", "-app", "gofer", "-origin-uid", "u2"}, "deleted and created again"},
		{"another app's name", staged, []string{"-template", "{app}-runtime", "-namespace", "gofer", "-app", "other", "-origin-uid", "u1"}, "is not this owner's"},
		{"not a namespace", "{", goferArgs, "read the namespace"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := runArgs(t, tc.in, append(tc.args, "-verify")...); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("verify = %v, want %q", err, tc.want)
			}
		})
	}
}
