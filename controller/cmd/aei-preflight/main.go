// Command aei-preflight checks a cluster, before AEI is upgraded onto it, for what
// the provider-class policy would refuse once the new controller is running.
//
// A provider class refuses every run from a namespace/app its spec.tenants does not
// list, and every placement in a protected namespace, under a named ServiceAccount,
// or that AEI cannot verify, unless its spec.placement allows it. An existing class
// lists none of that, so an upgrade with no preparation stops every app. This reads
// the cluster's classes, AgentApps, AgentRuns and namespaces, as one JSON list on
// stdin, and applies the controller's own checks to each app and unfinished run.
// A Running AgentRun counts: a replacement controller admits it again.
//
// hack/preflight/preflight.sh does the read (and refuses a partial one); run it
// through `make preflight`, which also tells this which cluster the printed fixes
// must target (-kubeconfig and -context, or -kind-cluster).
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
	var o options
	flag.StringVar(&o.managerNS, "manager-namespace", "aei-system", "the namespace the controller runs in (protected like aei-system)")
	flag.StringVar(&o.kubeconfig, "kubeconfig", "", "the kubeconfig file of the checked cluster, for the fixes this prints")
	flag.StringVar(&o.context, "context", "", "the context within -kubeconfig (or, alone, of the default kubeconfig), for the fixes this prints")
	flag.StringVar(&o.kindCluster, "kind-cluster", "", "the kind cluster checked, for the fixes this prints (instead of -kubeconfig)")
	flag.StringVar(&o.kubectlBin, "kubectl-bin", "", "the kubectl executable the check read with, when not the default, for the fixes this prints")
	flag.Parse()
	os.Exit(run(os.Stdin, os.Stdout, o))
}

type options struct {
	managerNS, kubeconfig, context, kindCluster, kubectlBin string
}

// bin is the kubectl executable the fixes run.
func (o options) bin() string {
	if o.kubectlBin == "" {
		return "kubectl"
	}
	return o.kubectlBin
}

// binArg is the make argument that selects the same kubectl, when not the default.
func (o options) binArg() string {
	if o.bin() == "kubectl" {
		return ""
	}
	return " KUBECTL_BIN=" + shellQuote(o.kubectlBin)
}

// makeArgs selects the checked cluster on a make command line; unknown, it is a
// placeholder the operator must fill in.
func (o options) makeArgs() string {
	switch {
	case o.kubeconfig != "":
		s := "KUBECONFIG=" + shellQuote(o.kubeconfig)
		if o.context != "" {
			s += " KUBE_CONTEXT=" + shellQuote(o.context)
		}
		return s + o.binArg()
	case o.context != "":
		return "KUBE_CONTEXT=" + shellQuote(o.context) + o.binArg()
	case o.kindCluster != "":
		return "KIND_CLUSTER=" + shellQuote(o.kindCluster) + o.binArg()
	}
	return "KUBECONFIG=<the checked cluster's kubeconfig>" + o.binArg()
}

// makeSelector is what the Makefile accepts as a kubeconfig path, context or kind
// cluster (SELECTOR_CHARS there): it writes them into shell commands, so it refuses
// anything else before any shell sees it.
var makeSelector = regexp.MustCompile(`^[A-Za-z0-9._:@/+=,-]*$`)

// makeSafe reports whether the cluster selection can ride a make command line.
func (o options) makeSafe() bool {
	for _, s := range []string{o.kubeconfig, o.context, o.kindCluster, o.kubectlBin} {
		if !makeSelector.MatchString(s) {
			return false
		}
	}
	return true
}

// renameHint says how to give the checked cluster a selection make accepts.
func (o options) renameHint() string {
	var steps []string
	if !makeSelector.MatchString(o.kubeconfig) {
		steps = append(steps, "move the kubeconfig file to a plain path")
	}
	if !makeSelector.MatchString(o.context) {
		kubectl := shellQuote(o.bin())
		if o.kubeconfig != "" {
			kubectl += " --kubeconfig " + shellQuote(o.kubeconfig)
		}
		steps = append(steps, fmt.Sprintf("rename the context (%s config rename-context %s <plain-name>)", kubectl, shellQuote(o.context)))
	}
	if !makeSelector.MatchString(o.kindCluster) {
		steps = append(steps, "use a kind cluster with a plain name")
	}
	if !makeSelector.MatchString(o.kubectlBin) {
		steps = append(steps, "move the kubectl executable to a plain path")
	}
	return strings.Join(steps, " and ")
}

// kubectl is kubectl aimed at the checked cluster.
func (o options) kubectl() string {
	k := shellQuote(o.bin())
	switch {
	case o.kubeconfig != "":
		s := k + " --kubeconfig " + shellQuote(o.kubeconfig)
		if o.context != "" {
			s += " --context " + shellQuote(o.context)
		}
		return s
	case o.context != "":
		return k + " --context " + shellQuote(o.context)
	case o.kindCluster != "":
		return k + " --context " + shellQuote("kind-"+o.kindCluster)
	}
	return k + " --kubeconfig <the checked cluster's kubeconfig>"
}

var shellSafe = regexp.MustCompile(`^[A-Za-z0-9_./:@%+=,-]+$`)

func shellQuote(s string) string {
	if shellSafe.MatchString(s) {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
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
// declarative AgentRun that is not finished (app "").
type user struct {
	namespace, app, class, what string
}

func run(in io.Reader, out io.Writer, o options) int {
	if o.managerNS != "" {
		// classpolicy protects the controller's own namespace, which it learns from
		// POD_NAMESPACE; outside the cluster that is the only way to tell it.
		os.Setenv("POD_NAMESPACE", o.managerNS)
	}
	state, err := decode(in)
	if err != nil {
		fmt.Fprintf(out, "aei-preflight: %v\n", err)
		return 2
	}
	findings := check(state, o)
	sort.SliceStable(findings, func(i, j int) bool { return rank(findings[i].severity) < rank(findings[j].severity) })
	count := map[string]int{}
	for _, f := range findings {
		fmt.Fprintf(out, "%-5s %s\n", f.severity, f.text)
		count[f.severity]++
	}
	switch {
	case count[block] > 0:
		fmt.Fprintf(out, "\n%d use(s) of a provider class would be refused after the upgrade. Resolve each before upgrading the controller.\n", count[block])
		return 1
	case count[warn] > 0:
		fmt.Fprintln(out, "\nNothing in use would be refused; review the WARN lines before upgrading.")
	default:
		fmt.Fprintln(out, "OK    nothing in use would be refused by the provider-class policy.")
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
			APIVersion string `json:"apiVersion"`
			Kind       string `json:"kind"`
		}
		if err := json.Unmarshal(raw, &meta); err != nil {
			return nil, err
		}
		// AEI's kinds come only from its own API group: another group's AgentApp
		// standing in for AEI's would make an inventory look clean that is not.
		switch meta.Kind {
		case "AgentProviderClass", "AgentApp", "AgentRun":
			if meta.APIVersion != "" && !strings.HasPrefix(meta.APIVersion, aeiv1.GroupVersion.Group+"/") {
				return nil, fmt.Errorf("the input has a %s from API group %q, not %s: read AEI's resources by their group-qualified names", meta.Kind, meta.APIVersion, aeiv1.GroupVersion.Group)
			}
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

func check(c *cluster, o options) []finding {
	var fs []finding
	add := func(sev, format string, a ...any) { fs = append(fs, finding{sev, fmt.Sprintf(format, a...)}) }

	def := defaultClass(c.classes)
	var users []user
	for _, a := range c.apps {
		users = append(users, user{a.Namespace, a.Name, a.Spec.ProviderClassName, "AgentApp " + a.Namespace + "/" + a.Name})
	}
	for _, r := range c.runs {
		// The controller skips only finished runs: a Running one is admitted again
		// by a replacement controller, under the new policy, and can be failed by it.
		if p := r.Status.Phase; p != aeiv1.PhaseSucceeded && p != aeiv1.PhaseFailed {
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
			add(block, "%s would be refused by class %q: %s. %s", u.what, class.Name, detail(err), fix(class, u, err, o))
		}
		if p, ok := launcher.(aei.Placer); ok && u.app != "" {
			checkLegacyAppNamespace(c, class, u, p.Placement(spec), legacySeen, add)
		}
	}
	checkLegacyPool(c, add)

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

// fix says how to resolve a refusal on the checked cluster. A class reference is
// the tenant's choice, not the administrator's, so a grant is offered only for an
// app or namespace that is meant to use the class; the alternative is to correct
// or remove the reference.
func fix(class *aeiv1.AgentProviderClass, u user, err error, o options) string {
	switch {
	case errors.Is(err, classpolicy.ErrClassNotPermitted):
		grant := fmt.Sprintf("CLASS=%s TENANT_NS=%s", class.Name, u.namespace)
		who := "namespace " + u.namespace + "'s AgentRuns are"
		if u.app != "" {
			grant += " TENANT_APP=" + u.app
			who = u.namespace + "/" + u.app + " is"
		}
		if !o.makeSafe() {
			// make refuses this cluster's selection, and a grant command without it
			// would act on make's default cluster instead: print none.
			return fmt.Sprintf("If %s meant to use this class, it needs a grant, but make targets cannot name the checked cluster as it is selected: %s, then re-run make preflight for a grant command aimed at it. If not, correct or remove its providerClassName instead of granting it.", who, o.renameHint())
		}
		return fmt.Sprintf("If %s meant to use this class: make allow-tenant %s %s. If not, correct or remove its providerClassName instead of granting it.", who, o.makeArgs(), grant)
	case errors.Is(err, classpolicy.ErrPlacementNotPermitted):
		return fmt.Sprintf("Move the class's placement, or allow it in spec.placement (%s edit agentproviderclasses.agents.x-k8s.io %s).", o.kubectl(), class.Name)
	}
	return ""
}

// checkLegacyAppNamespace warns when an older AEI's runtime namespace for this app
// exists: the new controller does not reuse it (it carries no owner), so policies,
// ServiceAccounts or secrets added to it must be recreated in the new one first.
func checkLegacyAppNamespace(c *cluster, class *aeiv1.AgentProviderClass, u user, p aei.Placement, seen map[string]bool, add func(string, string, ...any)) {
	param := class.Spec.Parameters["namespace"]
	if !strings.Contains(param, "{app}") || !p.Known {
		return
	}
	old := legacySanitize(strings.ReplaceAll(param, "{app}", legacySanitize(u.app)))
	if !unowned(c, old) || old == p.Namespace || seen[old+"\x00"+p.Namespace] {
		return
	}
	seen[old+"\x00"+p.Namespace] = true
	add(warn, "%s will run in namespace %q, not the old %q. Recreate anything you added to the old one (egress policies, ServiceAccounts, secrets) in the new one before upgrading: README, \"Upgrading from an AEI that named these <app>-runtime\".", u.what, p.Namespace, old)
}

// checkLegacyPool warns about an older AEI's shared pool whether or not any run
// is waiting: the next declarative run on a per-app class lands in the new pool,
// without what an operator installed in the old one.
func checkLegacyPool(c *cluster, add func(string, string, ...any)) {
	if !unowned(c, legacyPool) {
		return
	}
	var classes []string
	newPool := ""
	for name, class := range c.classes {
		if !strings.Contains(class.Spec.Parameters["namespace"], "{app}") {
			continue
		}
		launcher, _ := placer(class)
		p, ok := launcher.(aei.Placer)
		if !ok {
			continue
		}
		if pl := p.Placement(aei.RunSpec{}); pl.Known && pl.Namespace != legacyPool {
			classes = append(classes, name)
			newPool = pl.Namespace
		}
	}
	if len(classes) == 0 {
		return
	}
	sort.Strings(classes)
	add(warn, "app-less AgentRuns on class %s will run in namespace %q, not the old %q. Recreate anything you added to the old one (egress policies, ServiceAccounts, secrets) in the new one before upgrading: README, \"Upgrading from an AEI that named these <app>-runtime\".",
		strings.Join(quoted(classes), ", "), newPool, legacyPool)
}

func unowned(c *cluster, name string) bool {
	ns := c.namespaces[name]
	return ns != nil && ns.Labels[runtimeOwnerLabel] == ""
}

func quoted(ss []string) []string {
	out := make([]string, len(ss))
	for i, s := range ss {
		out[i] = fmt.Sprintf("%q", s)
	}
	return out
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
