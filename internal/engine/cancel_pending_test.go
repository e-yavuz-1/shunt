package engine

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func TestCancelWaitsForVisibleRun(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.StaleWorkflows = "gate"
	e.cfg.BotUser = "bot"
	drive(e, 1)
	if _, err := s.Apply(q, "alice", hold.Command{ID: "pause", Scope: "pr", PR: 1, Action: "hold", Reason: "review", Cancel: true}); err != nil {
		t.Fatal(err)
	}
	if err := e.refreshHolds(t.Context()); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"workflow_runs":[],"total_count":0}`)
	}))
	defer server.Close()
	e.fc = forge.New(server.URL, "")
	if _, err := e.checkActive(t.Context()); err != nil || len(e.active) != 1 || len(e.pending) != 0 {
		t.Fatalf("requeued before observing a run: active=%d pending=%v err=%v", len(e.active), e.pending, err)
	}
}
