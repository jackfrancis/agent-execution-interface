package launchercache

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

// builtLauncher records the class content it was built from.
type builtLauncher struct {
	provider string
	params   map[string]string
}

func (*builtLauncher) Launch(context.Context, aei.RunSpec, aei.Credential) (aei.Handle, error) {
	return aei.Handle{}, nil
}

func recordingBuilder(builds *atomic.Int64) Builder {
	return func(c *aeiv1.AgentProviderClass) (aei.Launcher, error) {
		builds.Add(1)
		return &builtLauncher{provider: c.Spec.Provider, params: maps.Clone(c.Spec.Parameters)}, nil
	}
}

func baseClass() *aeiv1.AgentProviderClass {
	return &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "standard", UID: types.UID("uid-1"), Generation: 1},
		Spec: aeiv1.AgentProviderClassSpec{
			Provider: "k8s-job",
			Parameters: map[string]string{
				"namespace":      "agents",
				"serviceAccount": "agent-runner",
				"endpoint":       "https://router.agents.svc",
				"caBundle":       "trusted-ca",
			},
			IdentityGrants: []aeiv1.IdentityGrant{{Namespace: "team", App: "pyfer", Audiences: []string{"pyfer-agent"}}},
		},
	}
}

func TestUnchangedClassReusesLauncher(t *testing.T) {
	var builds atomic.Int64
	c := New(recordingBuilder(&builds))
	first, fp1, err := c.Get(baseClass())
	if err != nil {
		t.Fatal(err)
	}
	// A fresh copy of the same object (as each informer read returns), plus metadata
	// churn no launcher is built from, still reuses the launcher.
	again := baseClass()
	again.ResourceVersion = "42"
	again.Annotations = map[string]string{aeiv1.IsDefaultClassAnnotation: "true"}
	second, fp2, err := c.Get(again)
	if err != nil {
		t.Fatal(err)
	}
	if first != second || fp1 != fp2 || builds.Load() != 1 {
		t.Fatalf("unchanged class: same launcher %v, same fingerprint %v, builds %d; want reuse and 1 build",
			first == second, fp1 == fp2, builds.Load())
	}
}

// Every security-relevant edit to the class, and a delete-and-recreate under the
// same name, gets a launcher built from the class as it is now.
func TestChangedClassGetsNewLauncher(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*aeiv1.AgentProviderClass)
	}{
		{"provider", func(c *aeiv1.AgentProviderClass) { c.Spec.Provider = "agent-sandbox" }},
		{"namespace", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["namespace"] = "other" }},
		{"service account", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["serviceAccount"] = "restricted" }},
		{"endpoint", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["endpoint"] = "https://new.router" }},
		{"trust revoked", func(c *aeiv1.AgentProviderClass) { delete(c.Spec.Parameters, "caBundle") }},
		{"identity grant revoked", func(c *aeiv1.AgentProviderClass) { c.Spec.IdentityGrants = nil }},
		{"isolation", func(c *aeiv1.AgentProviderClass) { c.Spec.DefaultIsolationClass = "gvisor" }},
		{"recreated", func(c *aeiv1.AgentProviderClass) { c.UID = "uid-2" }},
		// generation is not trusted to move: a spec change is enough on its own.
		{"same generation", func(c *aeiv1.AgentProviderClass) { c.Spec.Parameters["namespace"] = "other"; c.Generation = 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var builds atomic.Int64
			c := New(recordingBuilder(&builds))
			old, oldFP, err := c.Get(baseClass())
			if err != nil {
				t.Fatal(err)
			}
			edited := baseClass()
			tc.edit(edited)
			if oldFP.Matches(edited) {
				t.Fatal("fingerprint of the old class matches the edited class")
			}
			got, fp, err := c.Get(edited)
			if err != nil {
				t.Fatal(err)
			}
			if got == old || builds.Load() != 2 || !fp.Matches(edited) {
				t.Fatalf("edited class reused the stale launcher (same %v, builds %d)", got == old, builds.Load())
			}
			bl := got.(*builtLauncher)
			if bl.provider != edited.Spec.Provider || !maps.Equal(bl.params, edited.Spec.Parameters) {
				t.Fatalf("launcher built from %s %v, want %s %v", bl.provider, bl.params, edited.Spec.Provider, edited.Spec.Parameters)
			}
			// The new launcher is reused while the class stays as edited.
			if again, _, _ := c.Get(edited); again != got || builds.Load() != 2 {
				t.Fatal("edited class did not reuse its own launcher")
			}
			// Reverting is another change: the superseded launcher is gone for good.
			if back, _, _ := c.Get(baseClass()); back == old {
				t.Fatal("superseded launcher was handed out again")
			}
		})
	}
}

func TestBuildErrorIsNotCachedAndDropsStale(t *testing.T) {
	fail := errors.New("bad endpoint")
	var builds atomic.Int64
	ok := recordingBuilder(&builds)
	failing := false
	c := New(func(cl *aeiv1.AgentProviderClass) (aei.Launcher, error) {
		if failing {
			return nil, fail
		}
		return ok(cl)
	})
	old, _, err := c.Get(baseClass())
	if err != nil {
		t.Fatal(err)
	}
	failing = true
	edited := baseClass()
	edited.Spec.Parameters["endpoint"] = "::bad"
	if _, _, err := c.Get(edited); !errors.Is(err, fail) {
		t.Fatalf("Get(edited) = %v, want the build error", err)
	}
	failing = false
	if got, _, _ := c.Get(baseClass()); got == old {
		t.Fatal("a failed rebuild left the superseded launcher in the cache")
	}
}

func TestMatchesNilClass(t *testing.T) {
	fp, err := Of(baseClass())
	if err != nil {
		t.Fatal(err)
	}
	if fp.Matches(nil) {
		t.Fatal("a deleted (nil) class matched")
	}
	if !fp.Matches(baseClass()) {
		t.Fatal("an identical class did not match")
	}
}

// Lookups racing class edits never hand out a launcher built from another spec
// than the class they were asked for. Run with -race.
func TestConcurrentGetDuringEdits(t *testing.T) {
	var builds atomic.Int64
	c := New(recordingBuilder(&builds))
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				cl := baseClass()
				cl.Spec.Parameters["namespace"] = fmt.Sprintf("ns-%d", (g+i)%3)
				l, fp, err := c.Get(cl)
				if err != nil {
					t.Error(err)
					return
				}
				if got := l.(*builtLauncher).params["namespace"]; got != cl.Spec.Parameters["namespace"] || !fp.Matches(cl) {
					t.Errorf("Get(namespace %s) returned a launcher built for %s", cl.Spec.Parameters["namespace"], got)
					return
				}
			}
		}()
	}
	wg.Wait()
}
