package engine

import (
	"fmt"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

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
