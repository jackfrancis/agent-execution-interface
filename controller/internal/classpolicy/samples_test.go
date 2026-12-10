package classpolicy

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	jsonpatch "github.com/evanphx/json-patch/v5"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

var samplesDir = filepath.Join("..", "..", "config", "samples")

// docs decodes every YAML document in a sample file.
func docs(t *testing.T, name string) []map[string]any {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(samplesDir, name))
	if err != nil {
		t.Fatal(err)
	}
	dec := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(b), 4096)
	var out []map[string]any
	for {
		raw := map[string]any{}
		if err := dec.Decode(&raw); errors.Is(err, io.EOF) {
			return out
		} else if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		out = append(out, raw)
	}
}

func sampleClassFiles(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(samplesDir, "agentproviderclass-*.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no sample classes: %v", err)
	}
	for i := range files {
		files[i] = filepath.Base(files[i])
	}
	return files
}

// sampleClass decodes the one AgentProviderClass a sample file holds.
func sampleClass(t *testing.T, name string) (aeiv1.AgentProviderClass, map[string]any) {
	t.Helper()
	ds := docs(t, name)
	if len(ds) != 1 || ds[0]["kind"] != "AgentProviderClass" {
		t.Fatalf("%s: want exactly one AgentProviderClass document, got %d documents", name, len(ds))
	}
	var c aeiv1.AgentProviderClass
	reencode(t, ds[0], &c)
	return c, ds[0]
}

// TestSampleClassesPlaceOutsideProtectedNamespaces: every sample provider class
// ships with no tenants or identity grants (so it fails closed until an
// administrator lists some, and an install never writes over them), and places
// runs where the placement policy allows.
func TestSampleClassesPlaceOutsideProtectedNamespaces(t *testing.T) {
	setManagerNamespace(t, "aei-system")
	for _, f := range sampleClassFiles(t) {
		c, _ := sampleClass(t, f)
		if len(c.Spec.Tenants) != 0 || len(c.Spec.IdentityGrants) != 0 {
			t.Errorf("%s: sample class %q lists tenants or identity grants; installs patch the fields a sample sets, so a sample must leave those to the administrator", f, c.Name)
		}
		if err := CheckPlacement(&c, sampleLauncher(&c), aei.RunSpec{App: "hello"}); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
}

// TestK8sJobSampleNamespaceIsTheSamplesOwn: the k8s-job sample places runs in the
// namespace its runtime-namespace file creates, which carries the samples' owner
// label (so make never adopts or deletes a namespace it did not create), and every
// policy goes into that namespace with the same label.
func TestK8sJobSampleNamespaceIsTheSamplesOwn(t *testing.T) {
	c, _ := sampleClass(t, "agentproviderclass-k8s-job.yaml")
	ns := c.Spec.Parameters["namespace"]
	nsDocs := docs(t, "runtime-namespace-aei-jobs.yaml")
	if len(nsDocs) != 1 || nsDocs[0]["kind"] != "Namespace" {
		t.Fatalf("runtime-namespace-aei-jobs.yaml: want exactly one Namespace, got %v", nsDocs)
	}
	meta := nsDocs[0]["metadata"].(map[string]any)
	if meta["name"] != ns {
		t.Fatalf("namespace file creates %v, class places runs in %q", meta["name"], ns)
	}
	labels := meta["labels"].(map[string]any)
	if labels["app.kubernetes.io/managed-by"] != "aei-samples" || labels["pod-security.kubernetes.io/enforce"] != "restricted" {
		t.Fatalf("namespace labels = %v", labels)
	}
	policies := docs(t, "runtime-namespace-aei-jobs-policies.yaml")
	if len(policies) == 0 {
		t.Fatal("no policies for the runtime namespace")
	}
	for _, d := range policies {
		m := d["metadata"].(map[string]any)
		l, _ := m["labels"].(map[string]any)
		if d["kind"] != "NetworkPolicy" || m["namespace"] != ns || l["app.kubernetes.io/managed-by"] != "aei-samples" {
			t.Errorf("policy %v: want a NetworkPolicy in %q labeled by the samples", m["name"], ns)
		}
	}
}

// TestReinstallKeepsAdministratorFields: make installs an existing class by
// merge-patching it with the sample less its policy fields (hack/classapply), the
// RFC 7386 semantics the API server applies for a CRD. Whatever an administrator
// added survives, including tenants written by their own `kubectl apply` (and so
// present in its last-applied configuration), and so does their placement: a
// sample's placement opt-in (the durable sample's allowUnverified) applies to a
// new class only, never over an administrator who removed it. The sample's own
// fields are restored.
func TestReinstallKeepsAdministratorFields(t *testing.T) {
	for _, f := range sampleClassFiles(t) {
		c, raw := sampleClass(t, f)
		spec := maps.Clone(raw["spec"].(map[string]any))
		for _, policy := range []string{"placement", "tenants", "identityGrants"} {
			delete(spec, policy) // as classapply's local patch does
		}
		raw = maps.Clone(raw)
		raw["spec"] = spec
		patch, err := json.Marshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		admin := c.DeepCopy()
		admin.Spec.Tenants = []aeiv1.ClassTenant{{Namespace: "qa", App: "sample"}}
		admin.Spec.IdentityGrants = []aeiv1.IdentityGrant{{Namespace: "qa", App: "sample", Audiences: []string{"qa-agent"}}}
		// The administrator's placement replaces the sample's: no allowUnverified.
		admin.Spec.Placement = aeiv1.ClassPlacement{ProtectedNamespaces: []string{"aei-system"}}
		if admin.Spec.Parameters == nil {
			admin.Spec.Parameters = map[string]string{}
		}
		admin.Spec.Parameters["adminOnly"] = "kept"
		admin.Spec.Capabilities = append(slices.Clone(admin.Spec.Capabilities), "ADMIN-EDIT")
		lastApplied, _ := json.Marshal(admin)
		admin.Annotations = map[string]string{"kubectl.kubernetes.io/last-applied-configuration": string(lastApplied)}
		live, err := json.Marshal(admin)
		if err != nil {
			t.Fatal(err)
		}

		merged, err := jsonpatch.MergePatch(live, patch)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		var got aeiv1.AgentProviderClass
		if err := json.Unmarshal(merged, &got); err != nil {
			t.Fatal(err)
		}
		if len(got.Spec.Tenants) != 1 || got.Spec.Tenants[0].Namespace != "qa" || len(got.Spec.IdentityGrants) != 1 ||
			!slices.Equal(got.Spec.Placement.ProtectedNamespaces, []string{"aei-system"}) || got.Spec.Placement.AllowUnverified ||
			got.Spec.Parameters["adminOnly"] != "kept" {
			t.Errorf("%s: reinstall dropped administrator fields: %+v", f, got.Spec)
		}
		if !slices.Equal(got.Spec.Capabilities, c.Spec.Capabilities) || got.Spec.Provider != c.Spec.Provider {
			t.Errorf("%s: reinstall did not restore the sample's own fields: %+v", f, got.Spec)
		}
		for k, v := range c.Spec.Parameters {
			if got.Spec.Parameters[k] != v {
				t.Errorf("%s: parameter %s = %q, want the sample's %q", f, k, got.Spec.Parameters[k], v)
			}
		}
	}
}

// sampleLauncher stands in for the provider a sample class names, reporting the
// placement that provider does: the class's namespace with "{app}" expanded for a
// pod-shaped provider, unknown for agent-substrate (whose actors ate places).
func sampleLauncher(c *aeiv1.AgentProviderClass) aei.Launcher {
	if c.Spec.Provider == "agent-substrate" {
		return placer{func(aei.RunSpec) aei.Placement { return aei.Placement{} }}
	}
	return placer{func(s aei.RunSpec) aei.Placement {
		return aei.Placement{Namespace: strings.ReplaceAll(c.Spec.Parameters["namespace"], "{app}", s.App), Known: true}
	}}
}

func reencode(t *testing.T, in map[string]any, out any) {
	t.Helper()
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, out); err != nil {
		t.Fatal(err)
	}
}
