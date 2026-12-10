package dispatch

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jackfrancis/agent-execution-interface/aei"
)

// TestDispatchRejectsOversizedSession: a session longer than aei.MaxSessionLength
// is refused with 400 before any run is created or credential minted.
func TestDispatchRejectsOversizedSession(t *testing.T) {
	srv := newTestServer(t)
	resp := do(t, http.MethodPost, srv.URL+"/aei/v1alpha1/dispatch", "pyfer", dispatchRequest{
		App: "pyfer", Session: strings.Repeat("s", aei.MaxSessionLength+1),
	})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("oversized session dispatch = %d, want 400", resp.StatusCode)
	}
}
