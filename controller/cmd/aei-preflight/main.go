// Command aei-preflight checks a cluster, before AEI is upgraded onto it, for what
// the provider-class policy would refuse once the new controller is running.
//
// A provider class refuses every run from a namespace/app its spec.tenants does not
// list, and every placement in a protected namespace, under a named ServiceAccount,
// or that AEI cannot verify, unless its spec.placement allows it. An existing class
// lists none of that, so an upgrade with no preparation stops every app. This reads
// the cluster's classes, AgentApps, AgentRuns and namespaces, as one JSON list on
// stdin, and applies the controller's own checks to each app and pending run:
//
//	kubectl get agentproviderclasses,agentapps,agentruns,namespaces -A -o json \
//	  | go -C controller run ./cmd/aei-preflight
//
// It prints one line per finding and exits 1 when anything in use would be
// refused (BLOCK), 0 otherwise. WARN lines need an administrator's look but do not
// stop runs; NOTE lines are informational. It reads only its input and changes
// nothing.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
	"github.com/jackfrancis/agent-execution-interface/controller/internal/classpolicy"
	"github.com/jackfrancis/agent-execution-interface/providers/agentsandbox"
	"github.com/jackfrancis/agent-execution-interface/providers/k8sjob"
	"github.com/jackfrancis/agent-execution-interface/providers/substrate"
)

func main() {
	managerNS := flag.String("manager-namespace", "aei-system", "the namespace the controller runs in (protected like aei-system)")
	flag.Parse()
	os.Exit(run(os.Stdin, os.Stdout, *managerNS))
}

// Severities, in the order findings print.
const (
	block = "BLOCK"
	warn  = "WARN"
	note  = "NOTE"
)

type finding struct {
	severity, text string
}

// runtimeOwnerLabel marks a runtime namespace AEI created for an owner; a
// namespace without it was named by an older AEI, which this one does not reuse.
const runtimeOwnerLabel = "agents.x-k8s.io/runtime-owner"

// legacyPool is the shared namespace older AEIs placed app-less runs in.
const legacyPool = "aei-runtime"

// user is something that dispatches through a class: an AgentApp (app set) or a
// declarative AgentRun still waiting to start (app "").
type user struct {
	namespace, app, class, what string
}

func run(in io.Reader, out io.Writer, managerNS string) int {
	if managerNS != "" {
		// classpolicy protects the controller's own namespace, which it learns from
		// POD_NAMESPACE; outside the cluster that is the only way to tell it.
		os.Setenv("POD_NAMESPACE", managerNS)
	}
	state, err := decode(in)
	if err != nil {
		fmt.Fprintf(out, "aei-preflight: %v\n", err)
		return 2
	}
	findings := check(state)
	sort.SliceStable(findings, func(i, j int) bool { return rank(findings[i].severity) < rank(findings[j].severity) })
	blocked := 0
	for _, f := range findings {
		fmt.Fprintf(out, "%-5s %s\n", f.severity, f.text)
		if f.severity == block {
			blocked++
		}
	}
	switch {
	case blocked > 0:
		fmt.Fprintf(out, "\n%d use(s) of a provider class would be refused after the upgrade. Fix them (the lines above say how) before upgrading the controller.\n", blocked)
		return 1
	case len(findings) == 0:
		fmt.Fprintln(out, "OK    nothing in use would be refused by the provider-class policy.")
	default:
		fmt.Fprintln(out, "\nNothing in use would be refused; review the WARN lines before upgrading.")
	}
	return 0
}

func rank(s string) int {
	switch s {
	case block:
		return 0
	case warn:
		return 1
	}
	return 2
}

type cluster struct {
	classes    map[string]*aeiv1.AgentProviderClass
	apps       []aeiv1.AgentApp
	runs       []aeiv1.AgentRun
	namespaces map[string]*corev1.Namespace
}

// decode reads a kubectl List of mixed kinds.
func decode(in io.Reader) (*cluster, error) {
	var list struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := json.NewDecoder(in).Decode(&list); err != nil {
		return nil, fmt.Errorf("read the kubectl JSON list on stdin: %w", err)
	}
	c := &cluster{classes: map[string]*aeiv1.AgentProviderClass{}, namespaces: map[string]*corev1.Namespace{}}
	for _, raw := range list.Items {
		var meta struct {
			Kind string `json:"kind"`
		}
		if err := json.Unmarshal(raw, &meta); err != nil {
			return nil, err
		}
		var err error
		switch meta.Kind {
		case "AgentProviderClass":
			var o aeiv1.AgentProviderClass
			if err = json.Unmarshal(raw, &o); err == nil {
				c.classes[o.Name] = &o
			}
		case "AgentApp":
			var o aeiv1.AgentApp
			if err = json.Unmarshal(raw, &o); err == nil {
				c.apps = append(c.apps, o)
			}
		case "AgentRun":
			var o aeiv1.AgentRun
			if err = json.Unmarshal(raw, &o); err == nil {
				c.runs = append(c.runs, o)
			}
		case "Namespace":
			var o corev1.Namespace
			if err = json.Unmarshal(raw, &o); err == nil {
				c.namespaces[o.Name] = &o
			}
		}
		if err != nil {
			return nil, fmt.Errorf("decode %s: %w", meta.Kind, err)
		}
	}
	return c, nil
}

func check(c *cluster) []finding {
	var fs []finding
	add := func(sev, format string, a ...any) { fs = append(fs, finding{sev, fmt.Sprintf(format, a...)}) }

	def := defaultClass(c.classes)
	var users []user
	for _, a := range c.apps {
		users = append(users, user{a.Namespace, a.Name, a.Spec.ProviderClassName, "AgentApp " + a.Namespace + "/" + a.Name})
	}
	for _, r := range c.runs {
		// A run already dispatched keeps the settings it started with; only one
		// still to be admitted meets the new policy.
		if p := r.Status.Phase; p == "" || p == aeiv1.PhasePending {
			users = append(users, user{r.Namespace, "", r.Spec.ProviderClassName, "AgentRun " + r.Namespace + "/" + r.Name})
		}
	}

	used := map[string]bool{}
	legacySeen := map[string]bool{}
	for _, u := range users {
		name := u.class
		if name == "" {
			name = def
		}
		class := c.classes[name]
		if class == nil {
			if u.class == "" {
				add(warn, "%s names no class and the cluster has no default class, so it cannot dispatch at all.", u.what)
			} else {
				add(warn, "%s uses class %q, which does not exist, so it cannot dispatch at all.", u.what, u.class)
			}
			continue
		}
		used[class.Name] = true
		launcher, known := placer(class)
		if !known {
			add(note, "class %q uses provider %q, which this check does not know: its placement is judged as unverified.", class.Name, class.Spec.Provider)
		}
		spec := aei.RunSpec{App: u.app, AppNamespace: u.namespace}
		if err := classpolicy.Admit(class, launcher, u.namespace, u.app, spec); err != nil {
			add(block, "%s would be refused by class %q: %s. %s", u.what, class.Name, detail(err), fix(class, u, err))
		}
		if p, ok := launcher.(aei.Placer); ok {
			checkLegacyNamespace(c, class, u, p.Placement(spec), legacySeen, add)
		}
	}

	names := make([]string, 0, len(c.classes))
	for n := range c.classes {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if !used[n] && len(c.classes[n].Spec.Tenants) == 0 {
			add(note, "class %q lists no tenants, so it will refuse every run; nothing uses it now.", n)
		}
	}
	return fs
}

// placer returns the provider for class as AEI's controller would place runs with
// it, built offline: the pod providers' Placement depends only on their namespace
// and serviceAccount parameters, read the way the providers read them. known is
// false for a provider this check does not ship.
func placer(class *aeiv1.AgentProviderClass) (aei.Launcher, bool) {
	p := class.Spec.Parameters
	ns := p["namespace"]
	if ns == "" {
		ns = "default"
	}
	switch class.Spec.Provider {
	case "k8s-job":
		return k8sjob.New(nil, k8sjob.Options{Namespace: ns, ServiceAccount: p["serviceAccount"]}), true
	case "agent-sandbox":
		return agentsandbox.New(nil, agentsandbox.Options{Namespace: ns, ServiceAccount: p["serviceAccount"]}), true
	case "agent-substrate":
		return substrate.New(nil, substrate.Options{}), true
	}
	return nil, false
}

// detail is the refusal's reason without its sentinel prefix.
func detail(err error) string {
	var r *classpolicy.Refusal
	if errors.As(err, &r) {
		if _, after, ok := strings.Cut(err.Error(), ": "); ok {
			return after
		}
	}
	return err.Error()
}

func fix(class *aeiv1.AgentProviderClass, u user, err error) string {
	switch {
	case errors.Is(err, classpolicy.ErrClassNotPermitted):
		cmd := fmt.Sprintf("make allow-tenant CLASS=%s TENANT_NS=%s", class.Name, u.namespace)
		if u.app != "" {
			cmd += " TENANT_APP=" + u.app
		}
		return "Fix: " + cmd
	case errors.Is(err, classpolicy.ErrPlacementNotPermitted):
		return fmt.Sprintf("Fix: move the class's placement, or allow it in spec.placement (kubectl edit agentproviderclass %s).", class.Name)
	}
	return ""
}

// checkLegacyNamespace warns when an older AEI's runtime namespace for this use
// exists: the new controller does not reuse it (it carries no owner), so policies,
// ServiceAccounts or secrets added to it must be recreated in the new one first.
func checkLegacyNamespace(c *cluster, class *aeiv1.AgentProviderClass, u user, p aei.Placement, seen map[string]bool, add func(string, string, ...any)) {
	param := class.Spec.Parameters["namespace"]
	if !strings.Contains(param, "{app}") || !p.Known {
		return
	}
	old := legacyPool
	if u.app != "" {
		old = legacySanitize(strings.ReplaceAll(param, "{app}", legacySanitize(u.app)))
	}
	ns := c.namespaces[old]
	if ns == nil || ns.Labels[runtimeOwnerLabel] != "" || old == p.Namespace || seen[old+"\x00"+p.Namespace] {
		return
	}
	seen[old+"\x00"+p.Namespace] = true
	who := u.what
	if u.app == "" {
		who = "app-less AgentRuns"
	}
	add(warn, "%s will run in namespace %q, not the old %q. Recreate anything you added to the old one (egress policies, ServiceAccounts, secrets) in the new one before upgrading: README, \"Upgrading from an AEI that named these <app>-runtime\".", who, p.Namespace, old)
}

var nonDNS = regexp.MustCompile(`[^a-z0-9-]+`)

// legacySanitize is how AEI before per-origin runtime namespaces named them.
func legacySanitize(s string) string {
	s = strings.Trim(nonDNS.ReplaceAllString(strings.ToLower(s), "-"), "-")
	if len(s) > 63 {
		s = strings.Trim(s[:63], "-")
	}
	return s
}

func defaultClass(classes map[string]*aeiv1.AgentProviderClass) string {
	var names []string
	for n, c := range classes {
		if c.Annotations[aeiv1.IsDefaultClassAnnotation] == "true" && c.DeletionTimestamp == nil {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	if len(names) == 0 {
		return ""
	}
	return names[0]
}
