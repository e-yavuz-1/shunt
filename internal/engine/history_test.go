package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func traceEngine(m *mock, limit int) *Engine {
	return New(Config{Owner: "example", Repo: "project", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		Reports: &Reports{TraceAttempts: limit}, Checkpoint: &memoryCheckpointStore{}}, m, m)
}

func TestTraceSplitAndHistory(t *testing.T) {
	m := newMock(2, 1, 2)
	e := traceEngine(m, 12)
	drive(e, 2)
	key, reports := e.metricLabels(), e.cfg.Reports
	page, err := reports.History(key, HistoryFilter{})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].Gate != "failure" {
		t.Fatalf("failed parent: %+v %v", page, err)
	}
	parent := page.Attempts[0]
	if parent.ID == "" || parent.Batch == "" || len(parent.Members) != 2 {
		t.Fatal(parent)
	}
	if p, err := reports.History(key, HistoryFilter{PR: 1, Commit: "head-2"}); err != nil || len(p.Attempts) != 0 {
		t.Fatal("attributed sibling head to wrong PR")
	}
	// The children have not been staged yet. Recover from the pending split.
	e = New(e.cfg, m, m)
	drive(e, 14)
	m.prs[1].Head.Sha = "later"
	page, err = reports.History(key, HistoryFilter{PR: 1, Limit: 1})
	if err != nil || len(page.Attempts) != 1 || page.Next == "" {
		t.Fatalf("missing child or cursor: %+v %v", page, err)
	}
	child := page.Attempts[0]
	if child.ID == parent.ID || child.Parent != parent.ID || child.Batch == parent.Batch || child.Split != 1 ||
		len(child.Members) != 1 || child.Members[0].SHA != "head-1" || child.Members[0].MergedAt.IsZero() {
		t.Fatal(child)
	}
	page, err = reports.History(key, HistoryFilter{PR: 1, Before: page.Next})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].ID != parent.ID {
		t.Fatalf("wrong previous page: %+v %v", page, err)
	}
	page, err = reports.History(key, HistoryFilter{Commit: "head-2", Attempt: child.ID})
	if err != nil || len(page.Attempts) != 0 {
		t.Fatal("filters did not intersect")
	}
	key.Base = "other"
	if _, err := reports.History(key, HistoryFilter{}); !errors.Is(err, ErrNoReport) {
		t.Fatal("cross-queue history")
	}
}

func TestTraceRetry(t *testing.T) {
	m := newMock(-1, 1)
	e := traceEngine(m, 2)
	e.cfg.GateTimeout = time.Second
	m.runStatus = "running"
	drive(e, 1)
	first, err := e.cfg.Reports.History(e.metricLabels(), HistoryFilter{})
	if err != nil || len(first.Attempts) != 1 {
		t.Fatal(first, err)
	}
	for range 2 {
		e.active[0].phaseSince = time.Now().Add(-time.Minute)
		drive(e, 1)
	}
	page, err := e.cfg.Reports.History(e.metricLabels(), HistoryFilter{})
	if err != nil || len(page.Attempts) != 2 {
		t.Fatal(page, err)
	}
	a, b := page.Attempts[0], page.Attempts[1]
	if a.Previous != b.ID || a.Number != 3 || a.Batch != first.Attempts[0].Batch || b.ID == first.Attempts[0].ID {
		t.Fatal(page)
	}
	if _, err := e.cfg.Reports.History(e.metricLabels(), HistoryFilter{Before: first.Attempts[0].ID}); !errors.Is(err, ErrHistoryCursor) {
		t.Fatal("evicted cursor accepted")
	}
}

func BenchmarkTrace(b *testing.B) {
	for _, size := range []int{3, 44, 250} {
		for _, limit := range []int{0, 32} {
			b.Run(fmt.Sprintf("members=%d/retain=%d", size, limit), func(b *testing.B) {
				b.ReportAllocs()
				ids := make([]int, size)
				for i := range ids {
					ids[i] = i + 1
				}
				for i := 0; i < b.N; i++ {
					m := newMock(-1, ids...)
					e := traceEngine(m, limit)
					e.logger = slog.New(slog.DiscardHandler)
					if err := e.Reconcile(b.Context()); err != nil {
						b.Fatal(err)
					}
					raw, err := json.Marshal(e.snapshot())
					if err != nil {
						b.Fatal(err)
					}
					b.ReportMetric(float64(len(raw)), "checkpoint-B")
					b.ReportMetric(float64(m.listCalls), "lists/op")
					b.ReportMetric(float64(len(m.calls)), "writes/op")
				}
			})
		}
	}
}

func TestTraceParallelRetention(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := traceEngine(m, 1)
	e.cfg.BisectFanout = 2
	e.enqueue([]int{1}, []int{2})
	m.runStatus = "running"
	drive(e, 2)
	key := e.metricLabels()
	page, err := e.cfg.Reports.History(key, HistoryFilter{})
	if err != nil || len(page.Attempts) != 2 || page.Attempts[0].ID == page.Attempts[1].ID {
		t.Fatal(page, err)
	}
	v, _ := e.cfg.Reports.queues.Load(key)
	expired := v.(view)
	expired.expires = time.Now().Add(-time.Second)
	e.cfg.Reports.queues.Store(key, expired)
	if _, err := e.cfg.Reports.History(key, HistoryFilter{}); !errors.Is(err, ErrNoReport) {
		t.Fatal("served expired view")
	}
}

func TestTracePartialLanding(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := traceEngine(m, 8)
	e.cfg.PublicURL = "https://forge.example.org/sub"
	m.prs[1].MergeCommitSHA = strings.Repeat("a", 40)
	drive(e, 2)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	key := e.metricLabels()
	page, err := e.cfg.Reports.History(key, HistoryFilter{Commit: m.prs[1].MergeCommitSHA})
	if err != nil || len(page.Attempts) != 1 || len(page.Attempts[0].Members) != 2 {
		t.Fatal(page, err)
	}
	a := page.Attempts[0]
	first, second := a.Members[0], a.Members[1]
	if first.MergedAt.IsZero() || first.ReleasedAt.IsZero() || !second.MergedAt.IsZero() ||
		first.MergedURL != "https://forge.example.org/sub/example/project/commit/"+first.MergedSHA ||
		second.URL != "https://forge.example.org/sub/example/project/pulls/2" || second.HeadURL != "" {
		t.Fatal(a)
	}
	e = New(e.cfg, m, m)
	drive(e, 1)
	page, err = e.cfg.Reports.History(key, HistoryFilter{Attempt: a.ID})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].Decision != "interrupted" ||
		!page.Attempts[0].Members[1].MergedAt.IsZero() || page.Attempts[0].Members[0] != first {
		t.Fatal(page, err)
	}
}

func TestTraceCancellation(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, _, _ := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{TraceAttempts: 3}
	m.runStatus = "cancelled"
	drive(e, 2)
	page, err := e.cfg.Reports.History(e.metricLabels(), HistoryFilter{})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].Decision != "cancelled" ||
		page.Attempts[0].Gate != "cancelled" || len(m.bounced) != 0 {
		t.Fatal(page, err)
	}
}

func TestTraceConflict(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := traceEngine(m, 8)
	m.conflictPR = 2
	drive(e, 2)
	page, err := e.cfg.Reports.History(e.metricLabels(), HistoryFilter{})
	if err != nil || len(page.Attempts) != 2 {
		t.Fatal(page, err)
	}
	parent, child := page.Attempts[1], page.Attempts[0]
	if parent.Conflict != 2 || parent.Gate != "" || child.Parent != parent.ID || child.Reason != "conflict" {
		t.Fatal(parent, child)
	}
}

// Fill a complete history window with synthetic staging retries before timing
// an unchanged, still-running gate. Include snapshot serialization in the cost.
func BenchmarkTraceWarm(b *testing.B) {
	for _, size := range []int{3, 44, 250} {
		for _, limit := range []int{0, 32} {
			b.Run(fmt.Sprintf("members=%d/retain=%d", size, limit), func(b *testing.B) {
				m := newMock(-1)
				for n := 1; n <= size; n++ {
					m.addPR(n)
					m.prs[n].Head.Sha = fmt.Sprintf("%040x", n)
				}
				m.runStatus = "running"
				e := traceEngine(m, limit)
				e.logger = slog.New(slog.DiscardHandler)
				e.cfg.GateTimeout = time.Minute
				for i := 0; i < 32; i++ {
					if i > 0 {
						e.active[0].gateRetries = 0
						e.active[0].phaseSince = time.Now().Add(-time.Hour)
					}
					if err := e.Reconcile(b.Context()); err != nil {
						b.Fatal(err)
					}
				}
				if len(m.staged) != 32 {
					b.Fatal(len(m.staged))
				}
				e.cfg.GateTimeout = 0
				gets, runs, writes, size := 0, 0, len(m.calls), 0
				m.beforeGetPR = func(int) { gets++ }
				m.beforeRunStatus = func(string) { runs++ }
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := e.Reconcile(b.Context()); err != nil {
						b.Fatal(err)
					}
					raw, err := json.Marshal(e.snapshot())
					if err != nil {
						b.Fatal(err)
					}
					size = len(raw)
				}
				b.ReportMetric(float64(size), "checkpoint-B")
				b.ReportMetric(float64(gets+runs)/float64(b.N), "reads/op")
				b.ReportMetric(float64(len(m.calls)-writes)/float64(b.N), "writes/op")
			})
		}
	}
}

func TestTraceUnchangedCheckpoint(t *testing.T) {
	m := newMock(-1, 1)
	m.runStatus = "running"
	e := traceEngine(m, 8)
	drive(e, 2)
	store := e.cfg.Checkpoint.(*memoryCheckpointStore)
	saves := store.saves
	drive(e, 3)
	if store.saves != saves {
		t.Fatalf("unchanged gate rewrote history %d times", store.saves-saves)
	}
	m.runStatus = "success"
	drive(e, 1)
	if store.saves == saves || !strings.Contains(string(store.saved.Trace), "success") {
		t.Fatal("lost gate transition")
	}
}
