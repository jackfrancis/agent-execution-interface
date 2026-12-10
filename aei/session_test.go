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

// TestWorkingSetScopeBindsAuthority: the working-set scope adds the run's
// audience and canonical scope set to the owner and session, so a turn with less
// (or different) authority never shares a set built under more.
func TestWorkingSetScopeBindsAuthority(t *testing.T) {
	base := aei.WorkingSetScope("team-a", "gofer", "alice", "aud", []string{"repo:read", "signals:read"}, "thread")
	if base == "" || !strings.HasPrefix(base, "v1:") {
		t.Fatalf("scope = %q", base)
	}
	if aei.WorkingSetScope("team-a", "gofer", "alice", "aud", []string{"signals:read", "repo:read", "repo:read"}, "thread") != base {
		t.Fatal("scope order and duplicates must not change the working-set scope")
	}
	for name, other := range map[string]string{
		"fewer scopes": aei.WorkingSetScope("team-a", "gofer", "alice", "aud", []string{"signals:read"}, "thread"),
		"no scopes":    aei.WorkingSetScope("team-a", "gofer", "alice", "aud", nil, "thread"),
		"audience":     aei.WorkingSetScope("team-a", "gofer", "alice", "aud2", []string{"repo:read", "signals:read"}, "thread"),
		"subject":      aei.WorkingSetScope("team-a", "gofer", "bob", "aud", []string{"repo:read", "signals:read"}, "thread"),
		"app":          aei.WorkingSetScope("team-a", "scout", "alice", "aud", []string{"repo:read", "signals:read"}, "thread"),
		"namespace":    aei.WorkingSetScope("team-b", "gofer", "alice", "aud", []string{"repo:read", "signals:read"}, "thread"),
		"session":      aei.WorkingSetScope("team-a", "gofer", "alice", "aud", []string{"repo:read", "signals:read"}, "thread-2"),
		"owner scope":  aei.SessionScope("team-a", "gofer", "alice", "thread"),
		"scope shift":  aei.WorkingSetScope("team-a", "gofer", "alice", "aud", []string{"repo:readsignals:read"}, "thread"),
	} {
		if other == base {
			t.Errorf("a different %s shares the working-set scope", name)
		}
	}
	if aei.WorkingSetScope("team-a", "gofer", "alice", "aud", nil, "") != "" {
		t.Fatal("a session-less run has no working-set scope")
	}
}

// TestValidateSession: sessions up to MaxSessionLength bytes are admitted.
func TestValidateSession(t *testing.T) {
	if err := aei.ValidateSession(strings.Repeat("s", aei.MaxSessionLength)); err != nil {
		t.Fatalf("max-length session refused: %v", err)
	}
	if err := aei.ValidateSession(""); err != nil {
		t.Fatalf("empty session refused: %v", err)
	}
	if aei.ValidateSession(strings.Repeat("s", aei.MaxSessionLength+1)) == nil {
		t.Fatal("oversized session admitted")
	}
}
