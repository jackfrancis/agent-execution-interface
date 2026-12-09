package substrate

import (
	"testing"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestPlacementIsTemplateNamespace: the app's actor (its ActorTemplate and the
// WorkerPool AEI provisions) lives in templateNamespace, aei-actors by default.
func TestPlacementIsTemplateNamespace(t *testing.T) {
	for param, want := range map[string]string{"": "aei-actors", "kube-system": "kube-system"} {
		l := New(nil, optionsFromConfig(aei.Config{Params: map[string]string{"templateNamespace": param}}))
		if got := l.Placement(aei.RunSpec{App: "gofer"}); got != (aei.Placement{Namespace: want}) {
			t.Errorf("templateNamespace %q: Placement = %+v, want namespace %q", param, got, want)
		}
	}
}
