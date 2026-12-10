// Command aei-runtime-namespace prints the runtime namespace AEI places an app's
// runs in under a per-app ({app}) AgentProviderClass namespace parameter, prints the
// Namespace manifest AEI would create for it, or checks an existing namespace's
// owner marks. An admin uses it to provision a namespace (its owner marks,
// ServiceAccount, egress policy) before the first run.
//
// Stage a namespace with kubectl create, never apply, so an existing namespace's
// owner marks are never overwritten:
//
//	origin_uid="$(kubectl get ns gofer -o jsonpath='{.metadata.uid}')"
//	ARGS=(-template '{app}-runtime' -namespace gofer -app gofer -origin-uid "$origin_uid" -runtime-egress aei)
//	go -C providers run ./cmd/aei-runtime-namespace "${ARGS[@]}" -o yaml | kubectl create -f -
//
// If it already exists, check its marks instead (it prints why AEI would refuse it,
// and, given -runtime-egress, whether the namespace's egress owner differs):
//
//	kubectl get ns "$(go -C providers run ./cmd/aei-runtime-namespace "${ARGS[@]}")" -o yaml |
//	  go -C providers run ./cmd/aei-runtime-namespace "${ARGS[@]}" -verify
//
// Adopting a namespace AEI refuses is a separate, deliberate step: AEI's refusal
// prints the kubectl label and annotate command for it. An empty -app gives the
// app-less pool.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/providers/internal/runtimespec"
)

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "aei-runtime-namespace:", err)
		os.Exit(1)
	}
}

// egressProblem says how ns's egress owner differs from mode, or "" if it does not.
func egressProblem(ns *corev1.Namespace, mode runtimespec.EgressMode) string {
	label := runtimespec.EgressOwnerLabel + "=" + runtimespec.EgressOwnerAEI
	switch has := ns.Labels[runtimespec.EgressOwnerLabel] == runtimespec.EgressOwnerAEI; {
	case mode != runtimespec.EgressAdmin && !has:
		return fmt.Sprintf("it lacks %s, so AEI would install no egress policy there (add it with kubectl label ns %s %s, or pass -runtime-egress admin)", label, ns.Name, label)
	case mode == runtimespec.EgressAdmin && has:
		return fmt.Sprintf("it has %s, so AEI, not the admin, owns its egress policy. Pass -runtime-egress aei, or take egress back as the README describes: pause the namespace's runs, install your own policy, then remove both the label and the aei-runtime-egress NetworkPolicy, whose allow rules apply with or without the label", label)
	}
	return ""
}

func run(args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("aei-runtime-namespace", flag.ContinueOnError)
	template := fs.String("template", "", `the class's namespace parameter; must contain {app} (e.g. "{app}-runtime")`)
	originNS := fs.String("namespace", "", "the app's namespace (the origin namespace)")
	app := fs.String("app", "", "the AgentApp's name; empty for the app-less pool")
	originUID := fs.String("origin-uid", "", "the origin namespace's UID (kubectl get ns <namespace> -o jsonpath='{.metadata.uid}'); required with -o yaml and -verify for an app")
	egress := fs.String("runtime-egress", "", `who owns the namespace's egress: "aei" (or empty) or "admin". When moving from an old runtime namespace, use its own agents.x-k8s.io/runtime-egress label ("aei" only if it has runtime-egress=aei), not the class's runtimeEgress`)
	output := fs.String("o", "name", `output: "name", or "yaml" (the Namespace manifest, for kubectl create)`)
	verify := fs.Bool("verify", false, "read an existing Namespace (YAML or JSON) on stdin and check that AEI would place this owner's runs there and, with -runtime-egress, that its egress owner is the one given")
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
	spec := aei.RunSpec{AppNamespace: *originNS, AppNamespaceUID: *originUID, App: *app}
	name, _ := runtimespec.Namespace(*template, spec)
	owner := runtimespec.RunOwner(spec)
	needUID := func() error {
		if !owner.Pool && owner.Namespace != "" && owner.NamespaceUID == "" {
			return errors.New("-origin-uid is required: AEI accepts the namespace only for the origin namespace with that UID")
		}
		return nil
	}

	if *verify {
		if err := needUID(); err != nil {
			return err
		}
		b, err := io.ReadAll(in)
		if err != nil {
			return err
		}
		var ns corev1.Namespace
		if err := yaml.Unmarshal(b, &ns); err != nil {
			return fmt.Errorf("read the namespace on stdin: %w", err)
		}
		if ns.Name != name {
			return fmt.Errorf("namespace %q is not this owner's runtime namespace, %q", ns.Name, name)
		}
		if problem := runtimespec.OwnershipProblem(&ns, owner); problem != "" {
			return fmt.Errorf("AEI would refuse namespace %q for %s: it has %s", name, owner, problem)
		}
		// -runtime-egress given: the namespace must have that egress owner too.
		egressGiven := false
		fs.Visit(func(f *flag.Flag) { egressGiven = egressGiven || f.Name == "runtime-egress" })
		if problem := egressProblem(&ns, mode); egressGiven && problem != "" {
			return fmt.Errorf("namespace %q is marked for %s, but %s", name, owner, problem)
		}
		_, err = fmt.Fprintf(out, "namespace %q is marked for %s\n", name, owner)
		return err
	}

	switch *output {
	case "name":
		_, err = fmt.Fprintln(out, name)
		return err
	case "yaml":
		if err := needUID(); err != nil {
			return err
		}
		b, err := yaml.Marshal(runtimespec.RuntimeNamespace(name, owner, mode))
		if err != nil {
			return err
		}
		_, err = out.Write(b)
		return err
	}
	return fmt.Errorf("-o %q is not name or yaml", *output)
}
