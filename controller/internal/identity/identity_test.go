package identity

import (
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

func TestAuthorizeExactOriginAndCeilings(t *testing.T) {
	class := &aeiv1.AgentProviderClass{
		ObjectMeta: metav1.ObjectMeta{Name: "standard"},
		Spec: aeiv1.AgentProviderClassSpec{IdentityGrants: []aeiv1.IdentityGrant{{
			Namespace: "team", App: "pyfer", Audiences: []string{"pyfer-agent"},
			MaxScopes: []string{"signals:read"}, Subjects: []string{"github:1"},
			SubjectPrefixes: []string{"github:user/"},
		}}},
	}
	valid := aei.IdentityRequest{Subject: "github:1", Scopes: []string{"signals:read"}, Audience: "pyfer-agent"}
	for _, tc := range []struct {
		name, namespace, app string
		request              aei.IdentityRequest
		wantErr              bool
	}{
		{"approved exact subject", "team", "pyfer", valid, false},
		{"approved dynamic subject", "team", "pyfer", aei.IdentityRequest{Subject: "github:user/42", Scopes: []string{"signals:read"}, Audience: "pyfer-agent"}, false},
		{"other namespace", "other", "pyfer", valid, true},
		{"other app", "team", "victim", valid, true},
		{"declarative run cannot use app grant", "team", "", valid, true},
		{"other audience", "team", "pyfer", aei.IdentityRequest{Subject: "github:1", Scopes: []string{"signals:read"}, Audience: "victim-agent"}, true},
		{"scope outside grant", "team", "pyfer", aei.IdentityRequest{Subject: "github:1", Scopes: []string{"admin:write"}, Audience: "pyfer-agent"}, true},
		{"subject outside grant", "team", "pyfer", aei.IdentityRequest{Subject: "github:2", Scopes: []string{"signals:read"}, Audience: "pyfer-agent"}, true},
		{"missing delegated subject", "team", "pyfer", aei.IdentityRequest{Scopes: []string{"signals:read"}, Audience: "pyfer-agent"}, true},
		{"no audience for privileged request", "team", "pyfer", aei.IdentityRequest{Subject: "github:1"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := Authorize(class, tc.namespace, tc.app, tc.request)
			if (err != nil) != tc.wantErr {
				t.Fatalf("Authorize(%s/%s, %+v) = %v, wantErr %v", tc.namespace, tc.app, tc.request, err, tc.wantErr)
			}
		})
	}
}

func TestAuthorizeDeclarativeGrantAndEmptyIdentity(t *testing.T) {
	class := &aeiv1.AgentProviderClass{Spec: aeiv1.AgentProviderClassSpec{IdentityGrants: []aeiv1.IdentityGrant{{
		Namespace: "team", Audiences: []string{"pipeline"}, MaxScopes: []string{"model:invoke"}, Subjects: []string{"user:1"},
	}}}}
	req := aei.IdentityRequest{Subject: "user:1", Scopes: []string{"model:invoke"}, Audience: "pipeline"}
	if err := Authorize(class, "team", "", req); err != nil {
		t.Fatalf("declarative grant denied: %v", err)
	}
	if err := Authorize(class, "team", "hello", req); err == nil {
		t.Fatal("AgentApp borrowed the declarative grant")
	}
	class.Spec.IdentityGrants = nil
	if err := Authorize(class, "team", "", aei.IdentityRequest{}); err != nil {
		t.Fatalf("lifecycle-only run needs no identity grant: %v", err)
	}
	class.Name = "internal-default-class"
	if err := Authorize(class, "team", "", req); err == nil || strings.Contains(err.Error(), class.Name) {
		t.Fatalf("missing grant exposed the default class or was accepted: %v", err)
	}
	class.Spec.IdentityGrants = []aeiv1.IdentityGrant{{Namespace: "team", Audiences: []string{"pipeline"}, Subjects: []string{""}}}
	if err := Authorize(class, "team", "", aei.IdentityRequest{Audience: "pipeline"}); err != nil {
		t.Fatalf("explicit workload-only subject was denied: %v", err)
	}
}

func TestAuthorizeRejectsAmbiguousOrUnboundedGrants(t *testing.T) {
	g := aeiv1.IdentityGrant{Namespace: "team", App: "pyfer", Audiences: []string{"pyfer-agent"}, SubjectPrefixes: []string{"github:"}}
	class := &aeiv1.AgentProviderClass{Spec: aeiv1.AgentProviderClassSpec{IdentityGrants: []aeiv1.IdentityGrant{g, g}}}
	req := aei.IdentityRequest{Subject: "github:1", Audience: "pyfer-agent"}
	if err := Authorize(class, "team", "pyfer", req); !errors.Is(err, ErrMalformedGrant) {
		t.Fatalf("duplicate grants should be classified as malformed: %v", err)
	}
	g.SubjectPrefixes = []string{""}
	class.Spec.IdentityGrants = []aeiv1.IdentityGrant{g}
	if err := Authorize(class, "team", "pyfer", req); !errors.Is(err, ErrMalformedGrant) {
		t.Fatalf("empty subject prefix should be classified as malformed: %v", err)
	}
	g.SubjectPrefixes = []string{"github:user/"}
	g.Audiences = []string{""}
	class.Spec.IdentityGrants = []aeiv1.IdentityGrant{g}
	if err := Authorize(class, "team", "pyfer", req); !errors.Is(err, ErrMalformedGrant) {
		t.Fatalf("empty audience should be classified as malformed: %v", err)
	}
	g.Audiences = []string{"pyfer-agent"}
	g.MaxScopes = []string{""}
	class.Spec.IdentityGrants = []aeiv1.IdentityGrant{g}
	if err := Authorize(class, "team", "pyfer", req); !errors.Is(err, ErrMalformedGrant) {
		t.Fatalf("empty scope should be classified as malformed: %v", err)
	}
	g.MaxScopes = nil
	class.Spec.IdentityGrants = []aeiv1.IdentityGrant{g}
	if err := Authorize(class, "team", "pyfer", aei.IdentityRequest{Subject: "other", Audience: "pyfer-agent"}); err == nil || errors.Is(err, ErrMalformedGrant) {
		t.Fatalf("out-of-policy request was misclassified: %v", err)
	}
}
