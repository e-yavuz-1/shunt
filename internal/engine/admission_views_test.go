package engine

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
	"github.com/rbtr/shunt/internal/metrics"
)

func TestRunNowLimitsOnlyWindowMembers(t *testing.T) {
	m := newMock(-1, 1, 2, 3)
	m.automerge[1] = false
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	e.cfg.BatchLinger, e.cfg.MaxBatch = time.Hour, 1
	s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
	drive(e, 1)
	c := hold.Command{ID: "once", Action: "run_now", Scope: "queue", Reason: "ready", Window: s.Window(q).ID}
	if _, err := s.Apply(q, "operator", c); err != nil {
		t.Fatal(err)
	}
	m.automerge[1] = true
	v, err := s.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	batch := v.(map[string]any)["batch"]
	drive(e, 1)
	receipt, err := s.Receipt(q, "operator", c)
	if err != nil || receipt.Result != "linger_ended" || fmt.Sprint(batch) != "[2]" || fmt.Sprint(m.staged) != "[[2]]" {
		t.Fatalf("preview %v, actual %v, result %q, err %v", batch, m.staged, receipt.Result, err)
	}
}

type missingLaterSchedule struct{ *mock }

func (m missingLaterSchedule) AutomergeState(ctx context.Context, owner, repo string, n int) (forge.AutomergeState, error) {
	if n == 2 {
		return forge.AutomergeState{}, forge.ErrUnavailable
	}
	return m.mock.AutomergeState(ctx, owner, repo, n)
}

func TestPreviewUnknownLaterSplit(t *testing.T) {
	m := newMock(2, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	drive(e, 2)
	e.fc = missingLaterSchedule{m}
	e.publishReport()
	v, err := s.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	out := v.(map[string]any)
	rows := out["prs"].([]Explanation)
	drive(e, 1)
	if len(rows) != 2 || rows[1].Code != "unknown" || fmt.Sprint(out["batch"]) != "[1]" || fmt.Sprint(m.staged) != "[[1 2] [1]]" {
		t.Fatalf("preview %v, actual %v", out, m.staged)
	}
}

type timedInfraForge struct {
	infraForge
	client *forge.Client
}

func (f timedInfraForge) RunStatus(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	return f.client.RunStatus(ctx, owner, repo, sha, branch)
}

func TestInfrastructureErrorCountsObservedRuntime(t *testing.T) {
	m := newMock(-1, 1)
	e, s, _ := holdEngine(t, 0, m)
	s.InfraThreshold, s.Cooldown = 2, time.Minute
	e.cfg.Metrics = metrics.New()
	drive(e, 1)
	if len(e.active) != 1 {
		t.Fatal("missing initial attempt")
	}
	a := e.active[0]
	sha, branch := a.stagingSHA, a.stagingBranch
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"total_count":1,"workflow_runs":[{"id":1,"index_in_repo":1,"event":"push",
			"commit_sha":%q,"prettyref":%q,"workflow_id":"signal","status":"error",
			"started_at":"2025-01-01T00:00:00Z","stopped_at":"2025-01-01T00:01:00Z"}]}`, sha, branch)
	}))
	defer srv.Close()
	cfg := forge.DefaultConfig()
	cfg.Gate = &forge.Gate{Signal: "signal"}
	client, err := forge.NewWithConfig(srv.URL, "", cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.fc = timedInfraForge{infraForge{m}, client}
	if err := e.Reconcile(t.Context()); err != nil || a.outcome != "infrastructure_error" {
		t.Fatalf("outcome %q: %v", a.outcome, err)
	}
	assertMetric(t, e.cfg.Metrics, `shunt_cost_seconds_count{owner="o",repo="r",base="main",phase="test"} 1`)
	assertMetric(t, e.cfg.Metrics, `shunt_cost_seconds_sum{owner="o",repo="r",base="main",phase="test"} 60`)
}
