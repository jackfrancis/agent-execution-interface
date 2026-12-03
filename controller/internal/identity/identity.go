// Package identity enforces administrator-owned run identity grants at both
// Kubernetes tenant ingresses before either one calls the shared control plane.
package identity

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackfrancis/agent-execution-interface/aei"
	aeiv1 "github.com/jackfrancis/agent-execution-interface/controller/api/v1alpha1"
)

// ErrMalformedGrant distinguishes administrator configuration errors from
// tenant requests outside an otherwise valid grant.
var ErrMalformedGrant = errors.New("malformed identity grant")

// Authorize checks a request against the exact namespace/app grant on an
// administrator-owned provider class. Empty identity remains usable for runs
// that need only their lifecycle credential; nonempty identity fails closed.
func Authorize(class *aeiv1.AgentProviderClass, namespace, app string, req aei.IdentityRequest) error {
	if class == nil || namespace == "" {
		return fmt.Errorf("identity authorization requires a class and namespace")
	}
	if req.Subject == "" && len(req.Scopes) == 0 && req.Audience == "" {
		return nil
	}
	var grant *aeiv1.IdentityGrant
	for i := range class.Spec.IdentityGrants {
		g := &class.Spec.IdentityGrants[i]
		if g.Namespace == namespace && g.App == app {
			if grant != nil {
				return fmt.Errorf("%w: duplicate grants for %s/%s on class %q", ErrMalformedGrant, namespace, app, class.Name)
			}
			grant = g
		}
	}
	if grant == nil {
		return fmt.Errorf("no administrator identity grant for %s/%s", namespace, app)
	}
	for _, audience := range grant.Audiences {
		if audience == "" {
			return fmt.Errorf("%w: grant for %s/%s has an empty audience", ErrMalformedGrant, namespace, app)
		}
	}
	for _, scope := range grant.MaxScopes {
		if scope == "" {
			return fmt.Errorf("%w: grant for %s/%s has an empty scope", ErrMalformedGrant, namespace, app)
		}
	}
	for _, prefix := range grant.SubjectPrefixes {
		if prefix == "" {
			return fmt.Errorf("%w: grant for %s/%s has an empty subject prefix", ErrMalformedGrant, namespace, app)
		}
	}
	if req.Audience == "" || !slices.Contains(grant.Audiences, req.Audience) {
		return fmt.Errorf("audience is not authorized for %s/%s", namespace, app)
	}
	for _, scope := range req.Scopes {
		if scope == "" || !slices.Contains(grant.MaxScopes, scope) {
			return fmt.Errorf("scope is not authorized for %s/%s", namespace, app)
		}
	}
	if !slices.Contains(grant.Subjects, req.Subject) {
		allowed := false
		for _, prefix := range grant.SubjectPrefixes {
			if req.Subject != "" && strings.HasPrefix(req.Subject, prefix) {
				allowed = true
				break
			}
		}
		if !allowed {
			return fmt.Errorf("subject is not authorized for %s/%s", namespace, app)
		}
	}
	return nil
}
