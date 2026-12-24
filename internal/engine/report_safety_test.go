package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/rbtr/shunt/internal/hold"
)

func TestQueueHoldBlocksLeafFinalizationReport(t *testing.T) {
	e, m := readyPrefix()
	_, store, q := holdEngine(t, 0, m)
	e.cfg.Policy.Holds = store
	e.cfg.Reports = &Reports{}
	e.publishReport()
	if _, err := store.Apply(q, "operator", hold.Command{ID: "pause", Action: "hold", Scope: "queue", Reason: "review"}); err != nil {
		t.Fatal(err)
	}
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := store.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	out := raw.(preview)
	if len(out.Batch) != 0 {
		t.Fatalf("held batch: %v", out.Batch)
	}
	for _, result := range [][]Explanation{rows, out.Rows} {
		if len(result) != 3 {
			t.Fatalf("expected three open PRs: %v", result)
		}
		for _, row := range result {
			if row.Code != "held" || row.Status != "success" || row.Eligible || row.Position != 0 {
				t.Errorf("queue hold obscured or gate outcome lost: %+v", row)
			}
		}
	}
}

func TestHistoryLeaseLostDuringSnapshotRead(t *testing.T) {
	e := traceEngine(newMock(-1, 1), 1)
	reports, key := e.cfg.Reports, e.metricLabels()
	e.history = journal{Attempts: []Attempt{{ID: "one"}}, dirty: true}
	e.publishReport()
	raw, _ := reports.queues.Load(key)
	v := raw.(view)
	owned := true
	v.owned = func(context.Context) bool {
		previous := owned
		owned = false
		return previous
	}
	reports.queues.Store(key, v)
	page, err := reports.History(t.Context(), key, HistoryFilter{})
	if !errors.Is(err, ErrNoReport) || len(page.Attempts) != 0 {
		t.Fatalf("snapshot returned after lease loss: %+v, %v", page, err)
	}
}
