package substrate

import (
	"testing"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestPlacementIsUnverified: a durable run executes on an ate worker AEI does not
// place, whatever templateNamespace, actorHost or provisioning settings say, so the
// provider never reports a known placement.
func TestPlacementIsUnverified(t *testing.T) {
	for _, params := range []map[string]string{
		{},
		{"templateNamespace": "aei-actors", "snapshotLocation": "gs://s/", "ateomImage": "ateom@sha256:abc"},
		{"actorHost": "standing.aei.svc"},
	} {
		l := New(nil, optionsFromConfig(aei.Config{Params: params}))
		if got := l.Placement(aei.RunSpec{App: "gofer", Image: "reg/gofer@sha256:abc"}); got.Known {
			t.Errorf("params %v: Placement = %+v, want unknown", params, got)
		}
	}
}
