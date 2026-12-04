// Command agentsandbox filters upstream agent-sandbox's install manifest for
// hack/agentsandbox/install.sh: it reads the manifest on stdin and prints it
// without the Namespace agent-sandbox-system, which install.sh creates and labels
// itself. Applying upstream's unlabelled Namespace could otherwise delete labels an
// earlier client-side `kubectl apply` set (a three-way merge drops what the
// last-applied configuration has and the new one lacks), Pod Security labels
// included.
//
// It reads the stream with Kubernetes' own YAMLOrJSONDecoder, the one kubectl uses,
// to the end: YAML documents and successive JSON objects alike. It checks every
// object it decodes and prints only those, one compact JSON object per line (a JSON
// stream kubectl reads back object by object), so nothing reaches kubectl
// unchecked. It drops the Namespace agent-sandbox-system, and fails, so install.sh
// applies nothing, on anything it cannot be sure of: a stream that does not decode,
// an object with no kind, a List (kubectl would apply its items, a Namespace among
// them perhaps), or any other Namespace.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

const namespace = "agent-sandbox-system"

func main() {
	out, err := withoutNamespace(os.Stdin)
	if err != nil {
		fmt.Fprintln(os.Stderr, "agentsandbox:", err)
		os.Exit(1)
	}
	os.Stdout.Write(out)
}

// object is the part of a Kubernetes object the filter reads.
type object struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name string `json:"name"`
	} `json:"metadata"`
	Items json.RawMessage `json:"items"`
}

// withoutNamespace returns the objects in manifest, but the Namespace
// agent-sandbox-system, as a JSON stream.
func withoutNamespace(manifest io.Reader) ([]byte, error) {
	dec := utilyaml.NewYAMLOrJSONDecoder(manifest, 4096)
	var out bytes.Buffer
	dropped := 0
	for i := 1; ; i++ {
		var raw json.RawMessage
		if err := dec.Decode(&raw); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("object %d does not decode: %w", i, err)
		}
		if t := bytes.TrimSpace(raw); len(t) == 0 || string(t) == "null" {
			continue // an empty document
		}
		var obj object
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, fmt.Errorf("object %d is not a Kubernetes object: %w", i, err)
		}
		switch {
		case obj.Kind == "":
			return nil, fmt.Errorf("object %d has no kind", i)
		case strings.HasSuffix(obj.Kind, "List") || obj.Items != nil:
			return nil, fmt.Errorf("object %d is a %s; apply would create its items, which this filter does not check", i, obj.Kind)
		case obj.Kind == "Namespace" && obj.Metadata.Name == namespace:
			dropped++
			continue
		case obj.Kind == "Namespace":
			return nil, fmt.Errorf("object %d is Namespace %q; only %s is expected", i, obj.Metadata.Name, namespace)
		}
		if err := json.Compact(&out, raw); err != nil {
			return nil, fmt.Errorf("object %d: %w", i, err)
		}
		out.WriteByte('\n')
	}
	if dropped > 1 {
		return nil, fmt.Errorf("the manifest has %d Namespace %s objects", dropped, namespace)
	}
	return out.Bytes(), nil
}
