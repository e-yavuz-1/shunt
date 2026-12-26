package engine

import (
	"slices"
	"strings"
	"testing"
)

func TestPausedGatePreviewWithWaitingSibling(t *testing.T) {
	e, m, _ := exhaustedGateWithWaitingSibling(t)
	e.cfg.MaxBatch = 1
	e.cfg.Reports = &Reports{}
	m.addPR(3)
	previewFor := func(slots int) preview {
		t.Helper()
		e.cfg.BisectFanout = slots
		e.publishReport()
		raw, _ := e.cfg.Reports.queues.Load(e.metricLabels())
		result, err := raw.(view).report(t.Context(), true)
		if err != nil {
			t.Fatal(err)
		}
		return result.(preview)
	}
	if out := previewFor(1); len(out.Batch) != 0 {
		t.Errorf("full queue: %+v", out)
	}
	out := previewFor(2)
	before := len(m.staged)
	drive(t, e, 1)
	if len(m.staged) != before+1 || !slices.Equal(m.staged[before], []int{3}) {
		t.Fatalf("expected PR 3 in the free slot, staged %v", m.staged)
	}
	if !slices.Equal(out.Batch, m.staged[before]) || len(out.Rows) != 3 || out.Rows[1].Position != 0 ||
		out.Rows[2].Code != "ready" || out.Rows[2].Position != 1 {
		t.Errorf("preview disagrees with staging: %+v", out)
	}
}

func TestPausedGateReports(t *testing.T) {
	m := newMock(1, 1, 2)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", StatusCtx: "queue", Reports: &Reports{}}, m, m)
	drive(t, e, 3)
	if len(e.active) != 1 || len(e.pending) != 1 {
		t.Fatal("expected one active and one pending split child")
	}
	e.active[0].phase = "gate_exhausted"
	e.cfg.MaxBatch = 1
	m.addPR(3)
	e.publishReport()
	statuses, err := e.queueCommentStatuses(t.Context())
	if err != nil || len(statuses) < 2 {
		t.Fatalf("comments: %v, %v", statuses, err)
	}
	body := e.queueCommentBody(statuses[0])
	if !strings.Contains(body, "rerun") || strings.Contains(body, "testing") || strings.Contains(body, "running") {
		t.Errorf("paused gate: %s", body)
	}

	// The snapshot must keep the pause even after a manual rerun.
	e.active[0].phase = "testing"
	raw, _ := e.cfg.Reports.queues.Load(e.metricLabels())
	result, err := raw.(view).report(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	out := result.(preview)
	if len(out.Rows) != 3 || out.Rows[0].Code != "gate_exhausted" || !strings.Contains(out.Rows[0].Next, "rerun") ||
		out.Rows[0].Eligible || out.Rows[1].Eligible || out.Rows[2].Code != "ready" || !slices.Equal(out.Batch, []int{3}) {
		t.Errorf("paused split should leave room for unrelated work: %+v", out)
	}
	e.publishReport()
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || len(rows) != 3 || rows[0].Code != "active" || rows[2].Code != "waiting" {
		t.Fatalf("resumed: %v, %v", rows, err)
	}
}
