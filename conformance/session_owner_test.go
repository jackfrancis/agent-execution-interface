package conformance

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackfrancis/agent-execution-interface/aei"
	"github.com/jackfrancis/agent-execution-interface/aeiruntime"
	"github.com/jackfrancis/agent-execution-interface/control"
)

// capturingPull is a pull-credential async provider that hands each dispatch's
// AEI_* injection (ticket included) to the test, as a durable provider would
// forward it in the A2A metadata.
type capturingPull struct {
	controlURL string
	sent       chan map[string]string
}

func (c *capturingPull) Launch(ctx context.Context, spec aei.RunSpec, cred aei.Credential) (aei.Handle, error) {
	return c.Dispatch(ctx, spec, cred)
}

func (c *capturingPull) Dispatch(_ context.Context, spec aei.RunSpec, cred aei.Credential) (aei.Handle, error) {
	c.sent <- aei.Injection(spec, cred, c.controlURL, "", time.Now())
	return aei.Handle{Provider: "capture", Ref: spec.ID}, nil
}

func (c *capturingPull) Await(ctx context.Context, _ aei.Handle) (aei.Result, error) {
	<-ctx.Done()
	return aei.Result{Err: ctx.Err()}, nil
}

func (c *capturingPull) PullsCredential() bool { return true }

// TestSessionWorkingSetBoundToOwner runs the whole path: the control plane mints
// tickets for runs that share one session key, the runtime redeems each at the
// real /redeem, and the working-set cache serves a warm set only to the owner
// that built it, with the same authority. A different subject, app or namespace
// reusing the key — or the same owner without the scopes the set was built
// under — rebuilds its own set; the same owner's next turn is warm.
func TestSessionWorkingSetBoundToOwner(t *testing.T) {
	plane := control.New(control.Config{Secret: []byte(strings.Repeat("test-key-", 4))})
	srv := httptest.NewServer(plane.Handler())
	defer srv.Close()
	launcher := &capturingPull{controlURL: srv.URL + "/aei/v1alpha1", sent: make(chan map[string]string, 1)}

	// Unique per invocation: the runtime cache is process-global, so a repeated
	// run (-count=N) must not find an earlier invocation's warm entries.
	session := fmt.Sprintf("conformance-shared-session-%d", time.Now().UnixNano())
	type origin struct {
		ns, app, sub string
		scopes       []string
	}
	turn := func(o origin) (string, bool) {
		t.Helper()
		if _, err := plane.Submit(context.Background(), launcher, aei.RunSpec{
			AppNamespace: o.ns, App: o.app, Session: session, Deadline: 2 * time.Second,
			Identity: aei.IdentityRequest{Subject: o.sub, Audience: "aud", Scopes: o.scopes},
		}); err != nil {
			t.Fatal(err)
		}
		var md map[string]string
		select {
		case md = <-launcher.sent:
		case <-time.After(2 * time.Second):
			t.Fatal("run was not dispatched")
		}
		// The runtime's trusted environment names the broker, as a standing
		// actor's does; only then may an attested scope key the shared cache.
		env := map[string]string{aeiruntime.EnvControlURL: launcher.controlURL}
		rt, err := aeiruntime.Load(context.Background(), func(k string) string { return env[k] }, md)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		s := rt.Session()
		v, err := aeiruntime.Working(context.Background(), s, func(context.Context) (string, error) {
			return "private-to-" + o.ns + "/" + o.app + "/" + o.sub, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return v, s.Warm()
	}

	alice := origin{"team-a", "gofer", "alice", []string{"repo:read"}}
	if v, warm := turn(alice); warm || v != "private-to-team-a/gofer/alice" {
		t.Fatalf("alice turn 1 = %q warm=%v", v, warm)
	}
	for _, o := range []origin{
		{"team-a", "gofer", "bob", alice.scopes},
		{"team-a", "gofer", "", alice.scopes},
		{"team-a", "scout", "alice", alice.scopes},
		{"team-b", "gofer", "alice", alice.scopes},
		{"team-a", "gofer", "alice", nil}, // same owner, without the delegated permission
	} {
		want := "private-to-" + o.ns + "/" + o.app + "/" + o.sub
		if v, warm := turn(o); warm || v != want {
			t.Errorf("%+v reusing alice's session key got %q warm=%v; want its own cold %q", o, v, warm, want)
		}
	}
	if v, warm := turn(alice); !warm || v != "private-to-team-a/gofer/alice" {
		t.Fatalf("alice turn 2 = %q warm=%v; want her warm set", v, warm)
	}
}
