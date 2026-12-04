// Command agentsandbox filters upstream agent-sandbox's install manifest for
// hack/agentsandbox/install.sh: it reads the multi-document YAML on stdin and
// prints it without the Namespace agent-sandbox-system, which install.sh creates
// and labels itself. Applying upstream's unlabelled Namespace could otherwise
// delete labels an earlier client-side `kubectl apply` set (a three-way merge drops
// what the last-applied configuration has and the new one lacks), Pod Security
// labels included.
//
// The manifest is generated YAML, so documents are split on "---" lines and the
// Namespace is found by its "kind: Namespace" and "  name: agent-sandbox-system"
// lines. If any document still looks like a Namespace afterwards (the format
// changed), it fails rather than let one through.
package main

import (
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

const namespace = "agent-sandbox-system"

// namespaceKind matches a top-level kind line naming a Namespace, however quoted.
var namespaceKind = regexp.MustCompile(`^kind:\s*["']?Namespace["']?\s*(#.*)?$`)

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

// withoutNamespace returns manifest without the document that is the Namespace
// agent-sandbox-system.
func withoutNamespace(manifest string) (string, error) {
	var docs [][]string
	cur := []string{}
	for _, line := range strings.SplitAfter(manifest, "\n") {
		if t := strings.TrimRight(line, " \t\r\n"); t == "---" || strings.HasPrefix(t, "--- ") {
			docs = append(docs, cur)
			cur = []string{}
			continue
		}
		cur = append(cur, line)
	}
	docs = append(docs, cur)

	var b strings.Builder
	first := true
	for _, doc := range docs {
		if isNamespace(doc, namespace) {
			continue
		}
		for _, line := range doc {
			if namespaceKind.MatchString(strings.TrimRight(line, " \t\r\n")) {
				return "", fmt.Errorf("the manifest has a Namespace document this filter does not recognize; refusing to apply it")
			}
		}
		if strings.TrimSpace(strings.Join(doc, "")) == "" {
			continue
		}
		if !first {
			b.WriteString("---\n")
		}
		first = false
		for _, line := range doc {
			b.WriteString(line)
		}
		if !strings.HasSuffix(b.String(), "\n") {
			b.WriteString("\n")
		}
	}
	return b.String(), nil
}

// isNamespace reports whether doc is the Namespace named name.
func isNamespace(doc []string, name string) bool {
	kind, named := false, false
	for _, line := range doc {
		switch strings.TrimRight(line, " \t\r\n") {
		case "kind: Namespace":
			kind = true
		case "  name: " + name:
			named = true
		}
	}
	return kind && named
}
