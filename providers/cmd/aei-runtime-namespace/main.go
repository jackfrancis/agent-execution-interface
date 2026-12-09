// Command aei-runtime-namespace prints the runtime namespace AEI places an app's
// runs in under a per-app ({app}) AgentProviderClass namespace parameter, or the
// Namespace manifest AEI would create for it, so an admin can provision the
// namespace (its owner marks, ServiceAccount, egress policy) before the first run:
//
//	go -C providers run ./cmd/aei-runtime-namespace -template '{app}-runtime' \
//	  -namespace gofer -app gofer \
//	  -origin-uid "$(kubectl get ns gofer -o jsonpath='{.metadata.uid}')" \
//	  -runtime-egress admin -o yaml | kubectl apply -f -
//
// An empty -app gives the app-less pool.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"sigs.k8s.io/yaml"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/providers/internal/runtimespec"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "aei-runtime-namespace:", err)
		os.Exit(2)
	}
}

func run(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("aei-runtime-namespace", flag.ContinueOnError)
	template := fs.String("template", "", `the class's namespace parameter; must contain {app} (e.g. "{app}-runtime")`)
	originNS := fs.String("namespace", "", "the app's namespace (the origin namespace)")
	app := fs.String("app", "", "the AgentApp's name; empty for the app-less pool")
	originUID := fs.String("origin-uid", "", "the origin namespace's UID (kubectl get ns <namespace> -o jsonpath='{.metadata.uid}'); required with -o yaml for an app with a namespace")
	egress := fs.String("runtime-egress", "", `the class's runtimeEgress parameter: "aei" (or empty) or "admin"`)
	output := fs.String("o", "name", `output: "name" or "yaml" (the Namespace manifest)`)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if !strings.Contains(*template, "{app}") {
		return fmt.Errorf("-template %q has no {app} token: a literal namespace is the admin's own, used as-is", *template)
	}
	mode, err := runtimespec.ParseEgressMode(*egress)
	if err != nil {
		return err
	}
	spec := aei.RunSpec{AppNamespace: *originNS, App: *app}
	name, _ := runtimespec.Namespace(*template, spec)
	switch *output {
	case "name":
		_, err = fmt.Fprintln(out, name)
		return err
	case "yaml":
		owner := runtimespec.RunOwner(spec)
		if !owner.Pool && owner.Namespace != "" && *originUID == "" {
			return fmt.Errorf("-origin-uid is required: AEI accepts the namespace only for the origin namespace with that UID")
		}
		if owner.Pool {
			*originUID = ""
		}
		b, err := yaml.Marshal(runtimespec.RuntimeNamespace(name, owner, *originUID, mode))
		if err != nil {
			return err
		}
		_, err = out.Write(b)
		return err
	}
	return fmt.Errorf("-o %q is not name or yaml", *output)
}
