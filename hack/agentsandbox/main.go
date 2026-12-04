// Command agentsandbox filters upstream agent-sandbox's install manifest for
// hack/agentsandbox/install.sh: it reads the manifest on stdin and prints it
// without the Namespace agent-sandbox-system, which install.sh creates and labels
// itself. Applying upstream's unlabelled Namespace could otherwise delete labels an
// earlier client-side `kubectl apply` set (a three-way merge drops what the
// last-applied configuration has and the new one lacks), Pod Security labels
// included.
//
// It splits the stream into documents the way kubectl does ("---" lines) and decodes
// each one as a Kubernetes object (YAML or JSON). It drops the Namespace
// agent-sandbox-system and passes every other object through byte for byte. It
// fails, so install.sh applies nothing, on anything it cannot be sure of: a document
// that does not decode or has no kind, a List (kubectl would apply its items, a
// Namespace among them perhaps), or any other Namespace.
package main

import (
	"fmt"
	"io"
	"os"
	"strings"

	"sigs.k8s.io/yaml"
)

const namespace = "agent-sandbox-system"

func main() {
	in, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintln(os.Stderr, "agentsandbox:", err)
		os.Exit(1)
	}
	out, err := withoutNamespace(string(in))
	if err != nil {
		fmt.Fprintln(os.Stderr, "agentsandbox:", err)
		os.Exit(1)
	}
	fmt.Print(out)
}

// object is the part of a Kubernetes object the filter reads.
type object struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name string `json:"name"`
	} `json:"metadata"`
	Items []any `json:"items"`
}

// withoutNamespace returns manifest without the Namespace agent-sandbox-system.
func withoutNamespace(manifest string) (string, error) {
	docs, err := split(manifest)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	dropped := 0
	for i, doc := range docs {
		var obj object
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			return "", fmt.Errorf("document %d does not decode: %w", i+1, err)
		}
		switch {
		case obj.Kind == "" && obj.APIVersion == "" && obj.Metadata.Name == "" && obj.Items == nil:
			continue // empty (comments only)
		case obj.Kind == "":
			return "", fmt.Errorf("document %d has no kind", i+1)
		case strings.HasSuffix(obj.Kind, "List") || obj.Items != nil:
			return "", fmt.Errorf("document %d is a %s; apply would create its items, which this filter does not check", i+1, obj.Kind)
		case obj.Kind == "Namespace" && obj.Metadata.Name == namespace:
			dropped++
			continue
		case obj.Kind == "Namespace":
			return "", fmt.Errorf("document %d is Namespace %q; only %s is expected", i+1, obj.Metadata.Name, namespace)
		}
		if b.Len() > 0 {
			b.WriteString("---\n")
		}
		b.WriteString(doc)
		if !strings.HasSuffix(doc, "\n") {
			b.WriteString("\n")
		}
	}
	if dropped > 1 {
		return "", fmt.Errorf("the manifest has %d Namespace %s documents", dropped, namespace)
	}
	return b.String(), nil
}

// split cuts a YAML stream into documents as kubectl does: at lines that start with
// "---" followed by nothing but spaces or a comment. Any other "---" line is an error,
// as it is for kubectl.
func split(manifest string) ([]string, error) {
	var docs []string
	var cur strings.Builder
	for _, line := range strings.SplitAfter(manifest, "\n") {
		if rest, ok := strings.CutPrefix(line, "---"); ok {
			if t := strings.TrimSpace(rest); t != "" && !strings.HasPrefix(t, "#") {
				return nil, fmt.Errorf("invalid document separator %q", strings.TrimRight(line, "\n"))
			}
			docs = append(docs, cur.String())
			cur.Reset()
			continue
		}
		cur.WriteString(line)
	}
	return append(docs, cur.String()), nil
}
