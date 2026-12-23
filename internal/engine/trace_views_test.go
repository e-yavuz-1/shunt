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

func TestExplainRunNowPosition(t *testing.T) {
	m := newMock(-1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	e.cfg.BatchLinger = time.Hour
	s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
	drive(e, 1)
	c := hold.Command{ID: "once", Action: "run_now", Scope: "queue", Reason: "ready", Window: s.Window(q).ID}
	if _, err := s.Apply(q, "operator", c); err != nil {
		t.Fatal(err)
	}
	m.addPR(1)
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil {
		t.Fatal(err)
	}
	drive(e, 1)
	if len(rows) != 2 || fmt.Sprint(m.staged) != "[[2]]" {
		t.Fatal(rows, m.staged)
	}
	for _, row := range rows {
		if row.PR == 2 && (row.Position != 1 || row.Code != "ready") ||
			row.PR == 1 && (row.Position != 2 || row.Code != "waiting") {
			t.Fatal(rows)
		}
	}
}

func TestPreviewInfrastructureRetryDelay(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	e.fc = infraForge{m}
	s.InfraThreshold, s.Cooldown = 2, time.Minute
	now := time.Now()
	e.now = func() time.Time { return now }
	m.runStatus = "infrastructure_error"
	drive(e, 2)
	v, err := s.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	out := v.(map[string]any)
	rows := out["prs"].([]Explanation)
	drive(e, 1)
	if len(rows) != 2 || rows[0].Code != "retry_delay" || rows[1].Code != "retry_delay" ||
		fmt.Sprint(out["batch"]) != "[]" || len(m.staged) != 1 {
		t.Fatal(out, m.staged)
	}
	now = now.Add(time.Minute)
	m.runStatus = "running"
	drive(e, 1)
	if len(m.staged) != 2 {
		t.Fatal(m.staged)
	}
}

func TestWastedRuntimeAfterBaseChange(t *testing.T) {
	m := newMock(-1, 1)
	e, _, _ := holdEngine(t, 0, m)
	e.cfg.Metrics = metrics.New()
	drive(e, 1)
	a := e.active[0]
	sha, branch := a.stagingSHA, a.stagingBranch
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"total_count":1,"workflow_runs":[{"id":1,"index_in_repo":1,"event":"push",
			"commit_sha":%q,"prettyref":%q,"workflow_id":"gate","status":"success",
			"started_at":"2025-01-01T00:00:00Z","stopped_at":"2025-01-01T00:01:00Z"}]}`, sha, branch)
	}))
	defer srv.Close()
	client, err := forge.NewWithConfig(srv.URL, "", forge.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	e.fc = timedInfraForge{infraForge{m}, client}
	e.baseGen++
	drive(e, 1)
	if a.outcome != "success" || len(e.pending) != 1 || len(m.merged) != 0 {
		t.Fatal(a.outcome, e.pending, m.merged)
	}
	assertMetric(t, e.cfg.Metrics, `shunt_cost_seconds_sum{owner="o",repo="r",base="main",phase="test"} 60`)
	assertMetric(t, e.cfg.Metrics, `shunt_cost_seconds_sum{owner="o",repo="r",base="main",phase="wasted"} 60`)
}
