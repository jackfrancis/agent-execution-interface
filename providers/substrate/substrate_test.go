package substrate

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestResolveActorHost covers namespace-free direct runs, which keep the original
// per-app, app-less, and literal-actor routing behavior.
func TestResolveActorHost(t *testing.T) {
	const suffix = "aei.actors.resources.substrate.ate.dev" // defaultAtespace.defaultDNSSuffix

	cases := []struct {
		name    string
		params  map[string]string
		app     string
		session string
		want    string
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
			want:    "gofer-t123." + suffix,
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
			want:    "t123." + suffix,
		},
		{
			name:    "session is sanitized to a DNS-1123 label",
			params:  map[string]string{"actor": "{session}"},
			session: "Thread #7",
			want:    "thread-7." + suffix,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := optionsFromConfig(aei.Config{Params: tc.params})
			if got := opts.resolveActorHost(aei.RunSpec{App: tc.app, Session: tc.session}); got != tc.want {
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
	sum := sha256.Sum256([]byte("team-a\x00{app}-{session}\x00gofer\x00" + alice.SessionScope()))
	if actor, _ := perSession.resolveActor(alice); !strings.HasSuffix(actor, "-"+hex.EncodeToString(sum[:12])) {
		t.Fatalf("actor %q does not use the documented owner-bound digest", actor)
	}
	literal := optionsFromConfig(aei.Config{Params: map[string]string{"actor": "aei-runtime"}})
	if literal.resolveActorHost(alice) != literal.resolveActorHost(others["subject"]) {
		t.Fatal("a literal actor still pools within its namespace (the runtime cache separates owners)")
	}
}
