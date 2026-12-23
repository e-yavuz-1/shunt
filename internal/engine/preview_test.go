package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func TestPreviewExpiredRunNowFallsBackToNormalAdmission(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	e.cfg.BatchLinger = time.Hour
	now := time.Now()
	e.now = func() time.Time { return now }
	s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
	drive(e, 1)
	c := hold.Command{ID: "once", Action: "run_now", Scope: "queue", Reason: "ready", Window: s.Window(q).ID}
	if _, err := s.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	m.prs[1].Head.Sha = "new"
	now = now.Add(e.cfg.BatchLinger)
	v, err := s.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	batch := v.(map[string]any)["batch"]
	drive(e, 1)
	if fmt.Sprint(batch) != "[1]" || fmt.Sprint(m.staged) != "[[1]]" {
		t.Fatalf("preview %v, actual batches %v", batch, m.staged)
	}
}

func TestExplainChangedHeadInLaterSplit(t *testing.T) {
	m := newMock(2, 1, 2)
	e, _, _ := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	drive(e, 2)
	m.prs[2].Head.Sha = "new"
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || len(rows) != 2 || rows[0].Code != "pending" || rows[1].PR != 2 || rows[1].SHA != "new" || rows[1].Code != "changed" {
		t.Fatalf("later split head changed: %v, %v", rows, err)
	}
}

func TestPreviewPendingSplit(t *testing.T) {
	m := newMock(2, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	drive(e, 2)
	if _, err := s.Apply(q, "alice", hold.Command{ID: "stop", Action: "drain", Scope: "queue", Reason: "maintenance"}); err != nil {
		t.Fatal(err)
	}
	v, err := s.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	batch := v.(map[string]any)["batch"]
	drive(e, 1)
	if fmt.Sprint(batch) != "[1]" || fmt.Sprint(m.staged) != "[[1 2] [1]]" {
		t.Fatalf("preview %v, actual batches %v", batch, m.staged)
	}
}

type gatedMock struct {
	*mock
	*forge.Gate
}

func TestExplainRequiredGate(t *testing.T) {
	gate, err := forge.ParseGate("lint", "tests:unit", "full|quick:one,quick:two")
	if err != nil {
		t.Fatal(err)
	}
	m := newMock(-1, 1)
	e := New(Config{Base: "main", Reports: &Reports{}}, gatedMock{m, gate}, m)
	e.publishReport()
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || len(rows) != 1 || fmt.Sprint(rows[0].Required) != "[lint tests:unit full|quick:one,quick:two]" {
		t.Fatalf("gate requirements: %v, %v", rows, err)
	}
}

func TestPreviewSkipsMissingHead(t *testing.T) {
	m := newMock(-1)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	drive(e, 1)
	m.addPR(1)
	m.addPR(2)
	m.prs[2].Head.Sha = ""
	v, err := s.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	drive(e, 1)
	if fmt.Sprint(v.(map[string]any)["batch"]) != "[1]" || fmt.Sprint(m.staged) != "[[1]]" {
		t.Fatal(v, m.staged)
	}
}
