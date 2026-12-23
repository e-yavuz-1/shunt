package engine

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func TestCancellationSkipsOnlyOverlappingHeads(t *testing.T) {
	for _, maxBatch := range []int{1, 2} {
		for _, pending := range []bool{false, true} {
			m := newMock(-1, 1, 2)
			e, s, q := holdEngine(t, 0, m)
			e.cfg.MaxBatch = maxBatch
			if pending {
				e.enqueue([]int{1, 2})
			}
			if _, err := s.TrackCleanup(q, "old", "tip", 42, map[int]string{1: m.prs[1].Head.Sha}); err != nil {
				t.Fatal(err)
			}
			drive(e, 2)
			if fmt.Sprint(m.staged) != "[[2]]" {
				t.Errorf("max=%d pending=%t staged %v", maxBatch, pending, m.staged)
			}
		}
	}
}

func TestResolvedCleanupRetiresHeldGroup(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.StaleWorkflows, e.cfg.BotUser = "gate", "bot"
	s.MaxTests = 1
	drive(e, 1)
	a := e.active[0]
	if _, err := s.Apply(q, "alice", hold.Command{ID: "pause", Scope: "pr", PR: 1, Action: "hold", Reason: "review", Cancel: true}); err != nil {
		t.Fatal(err)
	}
	if err := e.refreshHolds(t.Context()); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v1/repos/o/r/actions/runs":
			fmt.Fprintf(w, `{"workflow_runs":[{"id":42,"workflow_id":"gate","commit_sha":%q,"prettyref":%q,"trigger_user":{"login":"bot"},"trigger_event":"push","event":"push","status":"running"}],"total_count":1}`, a.stagingSHA, a.stagingBranch)
		case "GET /api/v1/repos/o/r/actions/runs/42/jobs":
			fmt.Fprint(w, `[{"run_id":42,"attempt":1}]`)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	e.fc = forge.New(server.URL, "bot")
	if _, err := e.checkActive(t.Context()); err == nil {
		t.Fatal("expected a lost cancellation response")
	}
	state, err := s.Read(q)
	if err != nil || len(state.Pending) != 1 {
		t.Fatalf("missing intent: %+v, %v", state, err)
	}
	p := state.Pending[0]
	p.Result = "unknown"
	if err := s.Finish(p); err != nil {
		t.Fatal(err)
	}
	state, err = s.Read(q)
	if err != nil {
		t.Fatal(err)
	}
	p = state.Pending[0]
	c := hold.Command{ID: "ack", Scope: "queue", Action: "resolve_cancel", Run: p.Run, IfHold: p.Actor + "/" + p.ID, Reason: "verified stopped"}
	if _, err := s.ResolveCancel(q, "operator", c, p); err != nil {
		t.Fatal(err)
	}
	empty := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"workflow_runs":[],"total_count":0}`)
	}))
	defer empty.Close()
	e.fc = forge.New(empty.URL, "bot")
	if err := e.refreshHolds(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := e.checkActive(t.Context()); err != nil || len(e.active) != 0 {
		t.Fatalf("resolved cleanup did not retire the group: %v %v", e.active, err)
	}
	if err := e.recoverSlots(t.Context()); err != nil {
		t.Fatal(err)
	}
	e.fc = m
	drive(e, 1)
	if fmt.Sprint(m.staged) != "[[1 2] [2]]" || !e.holds.Match(1, m.prs[1].Head.Sha).Held {
		t.Fatalf("wrong retry or lost hold: %v", m.staged)
	}
}

func TestResolvedCleanupAfterTakeoverWithoutCapacity(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Checkpoint = &memoryCheckpointStore{}
	e.cfg.GateTimeout = time.Second
	drive(e, 1)
	a := e.active[0]
	p, err := s.TrackCleanup(q, a.stagingBranch, a.stagingSHA, 42, a.members())
	if err != nil {
		t.Fatal(err)
	}
	p.Result = "unknown"
	if err := s.Finish(p); err != nil {
		t.Fatal(err)
	}
	state, err := s.Read(q)
	if err != nil || len(state.Pending) != 1 {
		t.Fatal(state, err)
	}
	c := hold.Command{ID: "ack", Scope: "queue", Action: "resolve_cancel", Run: p.Run, IfHold: p.Actor + "/" + p.ID, Reason: "verified stopped"}
	if _, err := s.ResolveCancel(q, "operator", c, state.Pending[0]); err != nil {
		t.Fatal(err)
	}
	m.runStatusErr = forge.ErrNoStagingRuns
	if err := New(e.cfg, m, m).Reconcile(t.Context()); err != nil || len(m.staged) != 2 {
		t.Fatal(m.staged, err)
	}
}

func TestDrainPreservesCancellationRemainder(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Checkpoint = &memoryCheckpointStore{}
	drive(e, 1)
	a := e.active[0]
	for _, c := range []hold.Command{{ID: "d", Action: "drain", Scope: "queue", Reason: "maintenance"}, {ID: "h", Action: "hold", Scope: "pr", PR: 1, Reason: "review"}} {
		if _, err := s.Apply(q, "op", c); err != nil {
			t.Fatal(err)
		}
	}
	p, err := s.TrackCleanup(q, a.stagingBranch, a.stagingSHA, 42, a.members())
	if err != nil {
		t.Fatal(err)
	}
	e.requeueChangedActive(t.Context(), a)
	m.addPR(3)
	drive(e, 1)
	if len(m.staged) != 1 {
		t.Fatal(m.staged)
	}
	e = New(e.cfg, m, m)
	p.Result = "cancelled"
	if err := s.Finish(p); err != nil {
		t.Fatal(err)
	}
	drive(e, 4)
	if fmt.Sprint(m.merged) != "[2]" {
		t.Fatal(m.merged)
	}
}
