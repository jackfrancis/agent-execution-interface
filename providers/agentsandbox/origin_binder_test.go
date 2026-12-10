package agentsandbox

import (
	"testing"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestOriginBinderRegistered: the provider tells a dispatcher, from a class's
// parameters alone, that a per-app namespace binds an app's runs to their origin
// namespace, and that a literal namespace, the default and the pool do not.
func TestOriginBinderRegistered(t *testing.T) {
	app := aei.RunSpec{App: "gofer", AppNamespace: "team"}
	for _, tc := range []struct {
		namespace string
		spec      aei.RunSpec
		want      bool
	}{
		{"{app}-runtime", app, true},
		{"shared", app, false},
		{"", app, false},
		{"{app}-runtime", aei.RunSpec{AppNamespace: "team"}, false},
	} {
		cfg := aei.Config{Params: map[string]string{"namespace": tc.namespace}}
		if got := aei.BindsOrigin(providerName, cfg, tc.spec); got != tc.want {
			t.Errorf("BindsOrigin(namespace %q, %+v) = %v, want %v", tc.namespace, tc.spec, got, tc.want)
		}
	}
}
