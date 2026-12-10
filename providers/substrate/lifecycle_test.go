package substrate

import (
	"testing"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestLifecycleIsDurable: agent-substrate declares a durable, multiplexed,
// snapshotted runtime under every actor configuration — a per-app or per-session
// actor still serves more than one run — so admission never treats it as per-run.
func TestLifecycleIsDurable(t *testing.T) {
	for _, params := range []map[string]string{
		nil,
		{"actor": "{app}"},
		{"actor": "{app}-{session}"},
		{"actorHost": "{app}.example"},
		{"sandboxClass": "microvm"},
		{"maxConcurrentRuns": "1"},
	} {
		var l aei.Launcher = New(nil, optionsFromConfig(aei.Config{Params: params}))
		d, ok := l.(aei.LifecycleDeclarer)
		if !ok {
			t.Fatal("substrate.Launcher must implement aei.LifecycleDeclarer")
		}
		got := d.Lifecycle()
		if got.PerRun() || !got.Durable || !got.Multiplexed || !got.PersistsState {
			t.Errorf("params %v: Lifecycle() = %+v, want durable, multiplexed and persisted", params, got)
		}
	}
}
