// Command isolatedclass renders the 'isolated' (agent-sandbox) AgentProviderClass
// that `make` applies (hack/isolatedclass/apply.sh runs it). It reads the sample
// manifest named by its argument and the live class as JSON on stdin (`kubectl get
// -o json --ignore-not-found`: empty when there is none yet), and prints the sample
// with each setting filled in:
//
//   - the isolation class (defaultIsolationClass, and the class's advertised
//     "ISOLATION:" capability, so the two cannot drift) from ISOLATION_CLASS, else
//     the live class's, else the sample's (gvisor). An empty ISOLATION_CLASS counts
//     as not given, and a value that is not a RuntimeClass name is an error.
//   - each parameter in settings from its environment variable when that is set,
//     even to "" (which clears it), else the live class's value, else the sample's.
//
// The values come from the cluster and from the person running make, so they are
// written as quoted YAML strings and never pass through shell or sed source: anyone
// who can edit the class cannot run commands on the machine that deploys it.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

// settings are the class parameters make lets the caller set, by environment
// variable. The sample has each as an empty `    <param>: ""` line.
var settings = []struct{ env, param string }{
	{"RUNTIME_TOLERATIONS", "tolerations"},
	{"RUNTIME_RUN_AS_USER", "runAsUser"},
	{"RUNTIME_READ_ONLY_ROOT", "readOnlyRootFilesystem"},
	{"RUNTIME_SCRATCH", "scratchSize"},
	{"RUNTIME_REQUESTS", "requests"},
	{"RUNTIME_LIMITS", "limits"},
	{"RUNTIME_EGRESS", "runtimeEgress"},
}

// sampleIsolation is the isolation class the sample names.
const sampleIsolation = "gvisor"

// runtimeClassName is a RuntimeClass name: a DNS subdomain (RFC 1123), at most 253
// characters. The CRD takes any string, so render checks it: apply.sh passes the
// name to kubectl, which must not read it as a flag.
var runtimeClassName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: isolatedclass SAMPLE < live-class.json")
		os.Exit(2)
	}
	sample, err := os.ReadFile(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "isolatedclass:", err)
		os.Exit(1)
	}
	live, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintln(os.Stderr, "isolatedclass: read live class:", err)
		os.Exit(1)
	}
	out, err := render(sample, live, os.LookupEnv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "isolatedclass:", err)
		os.Exit(1)
	}
	os.Stdout.Write(out)
}

// liveClass is the part of a live AgentProviderClass render reads.
type liveClass struct {
	Spec struct {
		DefaultIsolationClass string            `json:"defaultIsolationClass"`
		Parameters            map[string]string `json:"parameters"`
	} `json:"spec"`
}

// render fills the sample's settings from env (an os.LookupEnv) over the live class.
func render(sample, live []byte, env func(string) (string, bool)) ([]byte, error) {
	var cur liveClass
	if len(bytes.TrimSpace(live)) > 0 {
		if err := json.Unmarshal(live, &cur); err != nil {
			return nil, fmt.Errorf("live class is not an AgentProviderClass in JSON: %w", err)
		}
	}

	iso := cur.Spec.DefaultIsolationClass
	if v, _ := env("ISOLATION_CLASS"); v != "" {
		iso = v
	}
	if iso == "" {
		iso = sampleIsolation
	}
	if len(iso) > 253 || !runtimeClassName.MatchString(iso) {
		return nil, fmt.Errorf("isolation class %q is not a RuntimeClass name (a DNS subdomain: lowercase letters, digits, '-' and '.')", iso)
	}
	out := string(sample)
	var err error
	if out, err = replaceOnce(out, "\n  defaultIsolationClass: "+sampleIsolation+"\n", "\n  defaultIsolationClass: "+quote(iso)+"\n"); err != nil {
		return nil, err
	}
	if out, err = replaceOnce(out, `"ISOLATION:`+sampleIsolation+`"`, quote("ISOLATION:"+iso)); err != nil {
		return nil, err
	}

	for _, s := range settings {
		v, given := env(s.env)
		if !given {
			v = cur.Spec.Parameters[s.param]
		}
		if out, err = replaceOnce(out, "\n    "+s.param+": \"\"\n", "\n    "+s.param+": "+quote(v)+"\n"); err != nil {
			return nil, err
		}
	}
	return []byte(out), nil
}

// replaceOnce replaces old, which must occur exactly once, so a change to the sample
// fails here instead of silently dropping a setting.
func replaceOnce(s, old, new string) (string, error) {
	if n := strings.Count(s, old); n != 1 {
		return "", fmt.Errorf("sample has %d of %q, want exactly 1", n, strings.TrimSpace(old))
	}
	return strings.Replace(s, old, new, 1), nil
}

// quote writes v as a double-quoted YAML string. A JSON string is one: YAML's
// double-quoted style takes JSON's escapes.
func quote(v string) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v) // a string always encodes
	return strings.TrimSuffix(b.String(), "\n")
}
