package engine

import "testing"

func TestReportsWaitForBisectionFinalization(t *testing.T) {
	e, m := readyPrefix()
	_, store, q := holdEngine(t, 0, m)
	e.cfg.Policy.Holds = store
	e.cfg.Reports = &Reports{}
	tree := e.trees["run"]
	tree.held[1].outcome = "failure"
	e.publishReport()
	// The published view must not change when the live tree advances.
	tree.cursor = 1
	check := func(rows []Explanation) {
		t.Helper()
		if len(rows) != 3 {
			t.Fatalf("expected three open PRs, got %v", rows)
		}
		for _, row := range rows {
			want := "success"
			if row.PR == 3 {
				want = "failure"
			}
			if row.Code != "finalizing" || row.Status != want || row.Eligible || row.Position != 0 {
				t.Errorf("held bisection result: %+v", row)
			}
		}
	}
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil {
		t.Fatal(err)
	}
	check(rows)
	raw, err := store.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	out := raw.(preview)
	check(out.Rows)
	if len(out.Batch) != 0 {
		t.Fatalf("dry run would restage held leaves: %v", out.Batch)
	}

	e.publishReport()
	m.prs[3].Head.Sha = "replacement"
	rows, err = e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row.Code == "finalizing" {
			t.Errorf("reported a finalized leaf or stale revision: %+v", row)
		}
	}
}
