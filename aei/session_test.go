package aei_test

import (
	"strings"
	"testing"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestSessionScopeBindsOwner: a session's scope is stable for one owner and
// distinct for a different namespace, app or subject that reuses the session key.
func TestSessionScopeBindsOwner(t *testing.T) {
	base := aei.RunSpec{AppNamespace: "team-a", App: "gofer", Session: "thread-1",
		Identity: aei.IdentityRequest{Subject: "alice"}}
	scope := base.SessionScope()
	if scope == "" || !strings.HasPrefix(scope, "v1:") {
		t.Fatalf("scope = %q, want a versioned digest", scope)
	}
	again := base
	again.ID, again.TaskRef, again.Identity.Scopes = "other-run", "other-task", []string{"x"}
	if again.SessionScope() != scope {
		t.Fatal("the same owner and session must keep one scope across runs")
	}
	if strings.Contains(scope, "thread-1") || strings.Contains(scope, "alice") {
		t.Fatalf("scope %q leaks its inputs", scope)
	}

	variants := map[string]aei.RunSpec{}
	v := base
	v.AppNamespace = "team-b"
	variants["namespace"] = v
	v = base
	v.App = "scout"
	variants["app"] = v
	v = base
	v.Identity.Subject = "bob"
	variants["subject"] = v
	v = base
	v.Identity.Subject = ""
	variants["no subject"] = v
	v = base
	v.Session = "thread-2"
	variants["session"] = v
	for name, spec := range variants {
		if spec.SessionScope() == scope {
			t.Errorf("a different %s shares the scope", name)
		}
	}

	// Field boundaries are unambiguous: shifting bytes between fields changes it.
	if aei.SessionScope("a", "bc", "", "s") == aei.SessionScope("ab", "c", "", "s") ||
		aei.SessionScope("", "", "x", "s") == aei.SessionScope("", "x", "", "s") {
		t.Fatal("scope fields are not length-delimited")
	}
}

// TestSessionScopeEmptySession: a session-less run has no scope.
func TestSessionScopeEmptySession(t *testing.T) {
	if got := (aei.RunSpec{AppNamespace: "team-a", App: "gofer"}).SessionScope(); got != "" {
		t.Fatalf("scope = %q, want empty for a session-less run", got)
	}
}
