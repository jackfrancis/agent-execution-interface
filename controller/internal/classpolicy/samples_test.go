package classpolicy

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

// TestSampleClassesPlaceOutsideProtectedNamespaces: every sample provider class
// decodes, ships with no tenants (so it fails closed until an administrator lists
// some), and places runs where the placement policy allows without an opt-in. The
// k8s-job sample creates its own runtime namespace in the same file.
func TestSampleClassesPlaceOutsideProtectedNamespaces(t *testing.T) {
	setManagerNamespace(t, "aei-system")
	files, err := filepath.Glob(filepath.Join("..", "..", "config", "samples", "agentproviderclass-*.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no sample classes: %v", err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		dec := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(b), 4096)
		namespaces := map[string]bool{}
		classes := 0
		for {
			var doc struct {
				metav1.TypeMeta   `json:",inline"`
				metav1.ObjectMeta `json:"metadata"`
			}
			raw := map[string]any{}
			if err := dec.Decode(&raw); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatalf("%s: %v", f, err)
			}
			reencode(t, raw, &doc)
			switch doc.Kind {
			case "Namespace":
				namespaces[doc.Name] = true
			case "AgentProviderClass":
				classes++
				var c aeiv1.AgentProviderClass
				reencode(t, raw, &c)
				if len(c.Spec.Tenants) != 0 {
					t.Errorf("%s: sample class %q lists tenants; make adds them with allow-tenant, so a re-apply never drops an administrator's", f, c.Name)
				}
				if err := CheckPlacement(&c, nil, aei.RunSpec{App: "hello"}); err != nil {
					t.Errorf("%s: %v", f, err)
				}
				if c.Spec.Provider == "k8s-job" {
					ns := c.Spec.Parameters["namespace"]
					if !namespaces[ns] {
						t.Errorf("%s: k8s-job places runs in %q, which the file does not create", f, ns)
					}
				}
			}
		}
		if classes != 1 {
			t.Errorf("%s: %d AgentProviderClasses, want 1", f, classes)
		}
	}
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
