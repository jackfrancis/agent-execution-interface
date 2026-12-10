package substrate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestResolveActorHost covers namespace-free direct runs, which keep the original
// per-app, app-less, and literal-actor routing behavior; a run with a session
// under a {session} template gets an owner-scoped label (the hash suffix).
func TestResolveActorHost(t *testing.T) {
	const suffix = "aei.actors.resources.substrate.ate.dev" // defaultAtespace.defaultDNSSuffix

	cases := []struct {
		name    string
		params  map[string]string
		app     string
		session string
		want    string
		// scoped: want is the readable label, followed by the owner-scoped hash.
		scoped bool
	}{
		{
			name:   "per-app template resolves to the app",
			params: map[string]string{"actor": "{app}"},
			app:    "gofer",
			want:   "gofer." + suffix,
		},
		{
			name:   "per-app template, app-less run pools into the shared default actor",
			params: map[string]string{"actor": "{app}"},
			app:    "",
			want:   "aei-runtime." + suffix,
		},
		{
			name:   "literal actor is shared across apps",
			params: map[string]string{"actor": "aei-runtime"},
			app:    "gofer",
			want:   "aei-runtime." + suffix,
		},
		{
			name:   "default actor (no param) is the shared pool",
			params: nil,
			app:    "gofer",
			want:   "aei-runtime." + suffix,
		},
		{
			name:   "template with suffix keeps the suffix and sanitizes the app",
			params: map[string]string{"actor": "{app}-runtime"},
			app:    "Gofer",
			want:   "gofer-runtime." + suffix,
		},
		{
			name:   "app is sanitized to a DNS-1123 label",
			params: map[string]string{"actor": "{app}"},
			app:    "My App!",
			want:   "my-app." + suffix,
		},
		{
			name:   "custom atespace and dnsSuffix compose",
			params: map[string]string{"actor": "{app}", "atespace": "prod", "dnsSuffix": "x.example.com"},
			app:    "gofer",
			want:   "gofer.prod.x.example.com",
		},
		{
			name:   "actorHost override wins and ignores the composed form",
			params: map[string]string{"actorHost": "custom.example.com", "actor": "{app}"},
			app:    "gofer",
			want:   "custom.example.com",
		},
		{
			name:   "actorHost override still expands {app} and keeps its dots",
			params: map[string]string{"actorHost": "{app}.pool.example.com"},
			app:    "gofer",
			want:   "gofer.pool.example.com",
		},
		{
			name:    "per-session template resolves each conversation to its own actor",
			params:  map[string]string{"actor": "{app}-{session}"},
			app:     "gofer",
			session: "T123",
			want:    "gofer-t123",
			scoped:  true,
		},
		{
			name:    "per-session template, session-less run pools into the shared default",
			params:  map[string]string{"actor": "{app}-{session}"},
			app:     "gofer",
			session: "",
			want:    "gofer-aei-runtime." + suffix,
		},
		{
			name:    "session-only template targets the session actor",
			params:  map[string]string{"actor": "{session}"},
			session: "T123",
			want:    "t123",
			scoped:  true,
		},
		{
			name:    "session is sanitized to a DNS-1123 label",
			params:  map[string]string{"actor": "{session}"},
			session: "Thread #7",
			want:    "thread-7",
			scoped:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := optionsFromConfig(aei.Config{Params: tc.params})
			spec := aei.RunSpec{App: tc.app, Session: tc.session}
			if tc.scoped {
				tc.want += "-" + ownerSessionDigest(tc.params["actor"], spec) + "." + suffix
			}
			if got := opts.resolveActorHost(spec); got != tc.want {
				t.Errorf("resolveActorHost(app=%q) = %q, want %q", tc.app, got, tc.want)
			}
		})
	}
}

// TestWarmsSession: agent-substrate declares the SessionWarmable capability (it is a
// durable serve-loop actor), so a caller can feature-detect warm session affinity.
func TestWarmsSession(t *testing.T) {
	var l aei.Launcher = New(nil, Options{})
	sw, ok := l.(aei.SessionWarmable)
	if !ok {
		t.Fatal("substrate.Launcher must implement aei.SessionWarmable")
	}
	if !sw.WarmsSession() {
		t.Error("agent-substrate should report WarmsSession() == true")
	}
}

func TestTicketTargetsResolvedActor(t *testing.T) {
	opts := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "{app}"}})
	launcher := New(nil, opts)
	spec := aei.RunSpec{App: "gofer", AppNamespace: "team-a"}
	if got, want := launcher.TicketActorHost(spec), opts.resolveActorHost(spec); got != want || got == "" {
		t.Fatalf("ticket target %q does not match dispatch host %q", got, want)
	}
}

// TestOptionsFromConfigDefaults: an empty config yields the actor parts (not a
// pre-composed host), so resolveActorHost can expand a template per run.
func TestOptionsFromConfigDefaults(t *testing.T) {
	opts := optionsFromConfig(aei.Config{})
	if opts.RouterURL != defaultRouterURL {
		t.Errorf("RouterURL = %q, want %q", opts.RouterURL, defaultRouterURL)
	}
	if opts.Actor != defaultActor {
		t.Errorf("Actor = %q, want %q", opts.Actor, defaultActor)
	}
	if opts.Atespace != defaultAtespace || opts.DNSSuffix != defaultDNSSuffix {
		t.Errorf("atespace/dnsSuffix = %q/%q, want %q/%q", opts.Atespace, opts.DNSSuffix, defaultAtespace, defaultDNSSuffix)
	}
	if opts.ActorHost != "" {
		t.Errorf("ActorHost = %q, want empty (compose from parts)", opts.ActorHost)
	}
	if id := opts.actorIdentity(); id != defaultActor {
		t.Errorf("actorIdentity = %q, want %q", id, defaultActor)
	}
	custom := optionsFromConfig(aei.Config{Params: map[string]string{
		"ateApiAudience": "custom-token-audience", "ateApiCAFile": "/etc/ate/ca.pem", "ateApiServerName": "api.custom.svc",
	}})
	if custom.APIAudience != "custom-token-audience" || custom.APICAFile != "/etc/ate/ca.pem" || custom.APIServerName != "api.custom.svc" {
		t.Errorf("ate-api class parameters were not wired independently: %+v", custom)
	}
}

// TestCheckIsolation: a durable actor's isolation is fixed at provisioning, so the
// provider accepts only the class's own sandboxClass (or no request at all) and
// rejects anything else instead of running under isolation the app did not name.
func TestCheckIsolation(t *testing.T) {
	opts := Options{SandboxClass: defaultSandboxClass}
	for _, tc := range []struct {
		isolation string
		wantErr   bool
	}{
		{"", false},
		{"gvisor", false},
		{"microvm", true},
		{"kata", true},
	} {
		err := opts.checkIsolation(tc.isolation)
		if (err != nil) != tc.wantErr {
			t.Errorf("checkIsolation(%q) error = %v, wantErr %v", tc.isolation, err, tc.wantErr)
		}
	}
	if err := (Options{SandboxClass: "microvm"}).checkIsolation("microvm"); err != nil {
		t.Errorf("a class configured for microvm should satisfy microvm: %v", err)
	}
}

func TestUnsetActorMatchesExplicitDefault(t *testing.T) {
	spec := aei.RunSpec{AppNamespace: "team-a", App: "gofer"}
	implicit := Options{}
	explicit := Options{Actor: defaultActor}
	got, _ := implicit.resolveActor(spec)
	want, _ := explicit.resolveActor(spec)
	if got != want || got == "" {
		t.Fatalf("unset actor = %q, want explicit default %q", got, want)
	}
}

func TestNamespacedActorIdentity(t *testing.T) {
	perApp := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "{app}"}})
	first := aei.RunSpec{App: "gofer", AppNamespace: "team-a"}
	otherTenant := aei.RunSpec{App: "gofer", AppNamespace: "team-b"}
	firstHost := perApp.resolveActorHost(first)
	if firstHost == perApp.resolveActorHost(otherTenant) || firstHost != perApp.resolveActorHost(first) {
		t.Fatalf("same-named apps must have distinct, stable actor hosts: %q, %q", firstHost, perApp.resolveActorHost(otherTenant))
	}
	actor, _ := perApp.resolveActor(first)
	if errs := validation.IsDNS1123Label(actor); len(errs) != 0 {
		t.Fatalf("actor %q is not a DNS label: %v", actor, errs)
	}
	if firstHost != actor+"."+defaultAtespace+"."+defaultDNSSuffix {
		t.Fatalf("host %q does not route to actor %q", firstHost, actor)
	}
	if legacy := perApp.resolveActorHost(aei.RunSpec{App: first.App}); legacy != "gofer."+defaultAtespace+"."+defaultDNSSuffix {
		t.Fatalf("app without a namespace changed host: %q", legacy)
	}

	longA := aei.RunSpec{AppNamespace: "team-a", App: strings.Repeat("a", 62) + "x"}
	longB := aei.RunSpec{AppNamespace: "team-a", App: strings.Repeat("a", 62) + "y"}
	if perApp.resolveActorHost(longA) == perApp.resolveActorHost(longB) {
		t.Fatal("truncation merged two app identities")
	}
	ambiguousA := aei.RunSpec{AppNamespace: "a-b", App: "c"}
	ambiguousB := aei.RunSpec{AppNamespace: "a", App: "b-c"}
	actorA, _ := perApp.resolveActor(ambiguousA)
	actorB, _ := perApp.resolveActor(ambiguousB)
	if actorA == actorB || actorA[:strings.LastIndexByte(actorA, '-')] != actorB[:strings.LastIndexByte(actorB, '-')] {
		t.Fatalf("equal readable prefixes must retain distinct namespace/app hashes: %q, %q", actorA, actorB)
	}

	perSession := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "{app}-{session}"}})
	sessionA := aei.RunSpec{AppNamespace: "team-a", App: "gofer", Session: "Thread #7"}
	sessionB := aei.RunSpec{AppNamespace: "team-a", App: "gofer", Session: "Thread 7"}
	if perSession.resolveActorHost(sessionA) == perSession.resolveActorHost(sessionB) {
		t.Fatal("normalized sessions merged into one actor")
	}

	shared := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "aei-runtime"}})
	if shared.resolveActorHost(first) != shared.resolveActorHost(aei.RunSpec{AppNamespace: "team-a", App: "other"}) {
		t.Fatal("literal actor must still pool apps within its namespace")
	}
	if shared.resolveActorHost(first) == shared.resolveActorHost(otherTenant) {
		t.Fatal("literal actor must not pool apps across namespaces")
	}
	if shared.resolveActorHost(aei.RunSpec{AppNamespace: "team-a"}) == shared.resolveActorHost(aei.RunSpec{AppNamespace: "team-b"}) {
		t.Fatal("app-less AgentRuns must not share an actor across namespaces")
	}

	override := optionsFromConfig(aei.Config{Params: map[string]string{"actorHost": "{app}.pool.example.com"}})
	if hostA, hostB := override.resolveActorHost(first), override.resolveActorHost(otherTenant); hostA == hostB || !strings.HasSuffix(hostA, ".pool.example.com") {
		t.Fatalf("actorHost override lost namespace isolation or suffix: %q, %q", hostA, hostB)
	}
	literalHost := optionsFromConfig(aei.Config{Params: map[string]string{"actorHost": "fixed.pool.example.com"}})
	if hostA, hostB := literalHost.resolveActorHost(first), literalHost.resolveActorHost(otherTenant); hostA == hostB || !strings.HasSuffix(hostA, ".pool.example.com") {
		t.Fatalf("literal actorHost override lost namespace isolation: %q, %q", hostA, hostB)
	}
	if literalHost.resolveActorHost(first) != literalHost.resolveActorHost(aei.RunSpec{AppNamespace: "team-a", App: "other"}) {
		t.Fatal("literal actorHost must pool apps only within one namespace")
	}
	singleLabel := optionsFromConfig(aei.Config{Params: map[string]string{"actorHost": "fixed"}})
	if hostA, hostB := singleLabel.resolveActorHost(first), singleLabel.resolveActorHost(otherTenant); hostA == hostB || strings.Contains(hostA, ".") || len(validation.IsDNS1123Label(hostA)) != 0 {
		t.Fatalf("single-label actorHost was not scoped to a DNS label: %q, %q", hostA, hostB)
	}
	if got := singleLabel.resolveActorHost(aei.RunSpec{App: "gofer"}); got != "fixed" {
		t.Fatalf("namespace-free single-label override changed: %q", got)
	}
}

// TestSessionActorBoundToOwner: a per-session actor is keyed by the session's
// owner, so a different subject, app or namespace that reuses a session key is
// routed (and its ticket bound) to a different actor, while the same owner's
// turns keep landing on one stable actor. Session-less and literal pooling are
// unchanged.
func TestSessionActorBoundToOwner(t *testing.T) {
	run := func(ns, app, sub, session string) aei.RunSpec {
		return aei.RunSpec{AppNamespace: ns, App: app, Session: session, Identity: aei.IdentityRequest{Subject: sub}}
	}
	alice := run("team-a", "gofer", "alice", "thread-1")
	others := map[string]aei.RunSpec{
		"subject":    run("team-a", "gofer", "bob", "thread-1"),
		"no subject": run("team-a", "gofer", "", "thread-1"),
		"app":        run("team-a", "scout", "alice", "thread-1"),
		"namespace":  run("team-b", "gofer", "alice", "thread-1"),
	}
	for _, params := range []map[string]string{
		{"actor": "{session}"},
		{"actor": "{app}-{session}"},
		{"actorHost": "{session}.pool.example.com"},
	} {
		l := New(nil, optionsFromConfig(aei.Config{Params: params}))
		host := l.TicketActorHost(alice)
		if host != l.TicketActorHost(alice) || host != l.opts.resolveActorHost(alice) {
			t.Fatalf("%v: the same owner's session must keep one actor", params)
		}
		for name, other := range others {
			if l.TicketActorHost(other) == host {
				t.Errorf("%v: a different %s reusing the session key routed to the same actor %q", params, name, host)
			}
		}
		label, _, _ := strings.Cut(host, ".")
		if errs := validation.IsDNS1123Label(label); len(errs) != 0 {
			t.Errorf("%v: actor label %q is not a DNS label: %v", params, label, errs)
		}
	}

	// Session-less runs keep the shared-pool name, and the expected digest input
	// is the session scope (docs/hello-world.md, the migration recipe).
	perSession := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "{app}-{session}"}})
	noSession := run("team-a", "gofer", "alice", "")
	if perSession.resolveActorHost(noSession) != perSession.resolveActorHost(run("team-a", "gofer", "bob", "")) {
		t.Fatal("session-less runs of one app must still pool")
	}
	if actor, _ := perSession.resolveActor(alice); !strings.HasSuffix(actor, "-"+ownerSessionDigest("{app}-{session}", alice)) {
		t.Fatalf("actor %q does not use the documented owner-bound digest", actor)
	}
	literal := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "aei-runtime"}})
	if literal.resolveActorHost(alice) != literal.resolveActorHost(others["subject"]) {
		t.Fatal("a literal actor still pools within its namespace (the runtime cache separates owners)")
	}
}

// ownerSessionDigest is the documented hash suffix of an owner-scoped per-session
// actor (docs/hello-world.md): SHA-256 of the domain prefix, namespace, template,
// app (for an {app} template) and the session's owner-bound scope, first 12 bytes.
func ownerSessionDigest(template string, spec aei.RunSpec) string {
	key := "\x01aei-owner-session-v1\x00" + spec.AppNamespace + "\x00" + template
	if strings.Contains(template, "{app}") {
		key += "\x00" + spec.App
	}
	sum := sha256.Sum256([]byte(key + "\x00" + spec.SessionScope()))
	return hex.EncodeToString(sum[:12])
}

// TestOwnerSessionNamesNeverMatchLegacy: before owner scoping, a namespaced
// per-session actor hashed the raw session where the scope now goes. A raw
// session chosen to equal a new scope must still produce a different name, so an
// upgrade never reuses a pre-upgrade snapshot; session-less names are unchanged.
func TestOwnerSessionNamesNeverMatchLegacy(t *testing.T) {
	const template = "{app}-{session}"
	legacy := func(spec aei.RunSpec) string {
		sum := sha256.Sum256([]byte(spec.AppNamespace + "\x00" + template + "\x00" + spec.App + "\x00" + spec.Session))
		name := sanitizeLabel(spec.AppNamespace + "-" + expandTokens(template, spec))
		if len(name) > 38 {
			name = strings.Trim(name[:38], "-")
		}
		return name + "-" + hex.EncodeToString(sum[:12])
	}
	opts := optionsFromConfig(aei.Config{Params: map[string]string{"actor": template}})
	victim := aei.RunSpec{AppNamespace: "team-a", App: "a-very-long-application-name-for-truncation", Session: "thread",
		Identity: aei.IdentityRequest{Subject: "alice"}}
	crafted := victim
	crafted.Session = victim.SessionScope() // an old-style raw session equal to the new scope
	got, _ := opts.resolveActor(victim)
	if got == legacy(crafted) {
		t.Fatalf("owner-scoped name %q equals a legacy name", got)
	}
	sessionless := aei.RunSpec{AppNamespace: "team-a", App: "gofer"}
	if got, _ := opts.resolveActor(sessionless); got != legacy(sessionless) {
		t.Fatalf("session-less name changed: %q, legacy %q", got, legacy(sessionless))
	}
}

// TestNamespaceFreeSessionActorBoundToOwner: a direct (namespace-free) run with a
// session under a {session} template is still routed by its owner, so distinct
// subjects or apps never receive tickets for one actor; namespace-free runs
// without a session keep their legacy names.
func TestNamespaceFreeSessionActorBoundToOwner(t *testing.T) {
	alice := aei.RunSpec{App: "gofer", Session: "thread", Identity: aei.IdentityRequest{Subject: "alice"}}
	bob := alice
	bob.Identity.Subject = "bob"
	scout := alice
	scout.App = "scout"
	for _, params := range []map[string]string{
		{"actor": "{session}"},
		{"actorHost": "{session}.pool.example.com"},
		{"actorHost": "{session}"},
	} {
		l := New(nil, optionsFromConfig(aei.Config{Params: params}))
		host := l.TicketActorHost(alice)
		if host == l.TicketActorHost(bob) || host == l.TicketActorHost(scout) || host != l.TicketActorHost(alice) {
			t.Errorf("%v: namespace-free session actors not bound to their owner: %q", params, host)
		}
		label, _, _ := strings.Cut(host, ".")
		if errs := validation.IsDNS1123Label(label); len(errs) != 0 {
			t.Errorf("%v: label %q is not a DNS label: %v", params, label, errs)
		}
	}
	perApp := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "{app}"}})
	if got := perApp.resolveActorHost(alice); got != "gofer."+defaultAtespace+"."+defaultDNSSuffix {
		t.Fatalf("namespace-free per-app actor changed: %q", got)
	}
}

// TestOwnerlessSessionRefused: a run with a session but no owner (no namespace,
// app or subject) gets no ticket target and is refused at dispatch under a
// {session} class, before the router is contacted, so unrelated direct callers
// can never share a per-session actor by picking the same key. Without a
// session, or under a class with no {session} token, ownerless runs still route.
func TestOwnerlessSessionRefused(t *testing.T) {
	var routed atomic.Int32
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		routed.Add(1)
		http.Error(w, "unexpected", http.StatusTeapot)
	}))
	defer router.Close()

	ownerless := aei.RunSpec{ID: "r-ownerless", Session: "thread"}
	for _, params := range []map[string]string{
		{"actor": "{session}"},
		{"actor": "{app}-{session}"},
		{"actorHost": "{session}.pool.example.com"},
	} {
		opts := optionsFromConfig(aei.Config{Params: params})
		opts.RouterURL = router.URL
		l := New(router.Client(), opts)
		if got := l.TicketActorHost(ownerless); got != "" {
			t.Errorf("%v: ownerless session got ticket target %q", params, got)
		}
		if _, err := l.Dispatch(context.Background(), ownerless, aei.Credential{Value: "t", Kind: aei.Ticket}); err == nil ||
			!strings.Contains(err.Error(), "owner") {
			t.Errorf("%v: ownerless session dispatch err = %v, want an owner refusal", params, err)
		}
		for name, ok := range map[string]aei.RunSpec{
			"subject":    {Session: "thread", Identity: aei.IdentityRequest{Subject: "alice"}},
			"app":        {Session: "thread", App: "gofer"},
			"namespace":  {Session: "thread", AppNamespace: "team-a"},
			"no session": {},
		} {
			if l.TicketActorHost(ok) == "" {
				t.Errorf("%v: a run with %s lost its ticket target", params, name)
			}
		}
	}
	if n := routed.Load(); n != 0 {
		t.Fatalf("router received %d request(s) for refused runs", n)
	}
	literal := New(nil, optionsFromConfig(aei.Config{Params: map[string]string{"actor": "aei-runtime"}}))
	if literal.TicketActorHost(ownerless) == "" {
		t.Fatal("a class without {session} must still route ownerless runs")
	}
}
