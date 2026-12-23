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

func TestCleanupRechecksHoldAndOptionalWorkflow(t *testing.T) {
	for _, mode := range []string{"optional", "running", "replaced"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			e, s, q := holdEngine(t, 0, m)
			e.cfg.StaleWorkflows, e.cfg.BotUser = "optional", "bot"
			drive(e, 1)
			a := e.active[0]
			pause := hold.Command{ID: "pause", Scope: "pr", PR: 1, Action: "hold", Reason: "review", Cancel: true}
			for _, c := range []hold.Command{pause, {ID: "stop", Scope: "queue", Action: "drain", Reason: "maintenance"}} {
				if _, err := s.Apply(q, "op", c); err != nil {
					t.Fatal(err)
				}
			}
			if err := e.refreshHolds(t.Context()); err != nil {
				t.Fatal(err)
			}
			workflow, status := "gate", "running"
			if mode == "optional" {
				status = "success"
			} else if mode == "replaced" {
				workflow = "optional"
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "GET /api/v1/repos/o/r/actions/runs":
					fmt.Fprintf(w, `{"workflow_runs":[{"id":42,"workflow_id":%q,"commit_sha":%q,"prettyref":%q,"trigger_user":{"login":"bot"},"trigger_event":"push","event":"push","status":%q}],"total_count":1}`, workflow, a.stagingSHA, a.stagingBranch, status)
				case "GET /api/v1/repos/o/r/actions/runs/42/jobs":
					if _, err := s.Apply(q, "op", hold.Command{ID: "release", Scope: "pr", PR: 1, Action: "unhold", Reason: "resume", IfHold: "op/pause"}); err != nil {
						t.Error(err)
					}
					pause.ID = "new"
					if _, err := s.Apply(q, "op", pause); err != nil {
						t.Error(err)
					}
					fmt.Fprint(w, `[{"run_id":42,"attempt":1}]`)
				case "GET /api/v1/repos/o/r/branches/" + a.stagingBranch, "DELETE /api/v1/repos/o/r/branches/" + a.stagingBranch:
					http.NotFound(w, r)
				default:
					t.Error("unexpected cancellation")
				}
			}))
			defer server.Close()
			e.fc = forge.New(server.URL, "bot")
			if _, err := e.checkActive(t.Context()); err != nil || (len(e.active) == 0) != (mode == "optional") {
				t.Fatalf("active=%d err=%v", len(e.active), err)
			}
			if mode == "optional" {
				e.fc = m
				drive(e, 4)
				if fmt.Sprint(m.merged) != "[2]" {
					t.Fatal(m.merged)
				}
			}
		})
	}
}
