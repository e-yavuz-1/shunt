package engine

import (
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

func lateSchedules(n int) (*Engine, *mock, *int) {
	m := newMock(-1)
	for i := 1; i <= 200; i++ {
		m.addPR(i)
		m.automerge[i] = i > 200-n
		m.prs[i].UpdatedAt = time.Unix(100, 0)
	}
	reads := 0
	m.beforeAutomergeState = func(int) { reads++ }
	cfg := Config{Base: "main", StatusCtx: "queue", MaxBatch: 4, Logger: slog.New(slog.DiscardHandler),
		Policy: Policy{UnscheduledTTL: time.Minute, ScheduleVersion: new(atomic.Uint64)}}
	return New(cfg, m, m), m, &reads
}

func TestAdmissionHistoryBudget(t *testing.T) {
	e, m, reads := lateSchedules(0)
	now := time.Unix(200, 0)
	e.now = func() time.Time { return now }
	check := func(count, first int) {
		t.Helper()
		*reads = 0
		prs, err := e.readyPRs(t.Context(), e.logger)
		if err != nil || *reads != count || first == 0 && len(prs) > 0 || first != 0 && (len(prs) == 0 || prs[0].Number != first) {
			t.Fatalf("reads=%d want=%d ready=%v want first=%d err=%v", *reads, count, numbersOf(prs), first, err)
		}
	}
	check(200, 0)
	check(0, 0)
	m.automerge[200] = true
	m.prs[200].UpdatedAt = now
	check(1, 200)
	m.automerge[200] = false
	check(1, 0) // never reuse a positive result
	m.automerge[199] = true
	e.cfg.Policy.ScheduleVersion.Add(1)
	check(200, 199)
	m.prs[198].Head.Sha = "replacement"
	m.automerge[198] = true
	check(2, 198)
	m.automerge[197] = true
	now = now.Add(time.Minute)
	check(200, 197)
	m.prs[196].UpdatedAt = time.Time{}
	check(4, 197)
	check(4, 197)
	e.cfg.Policy.UnscheduledTTL = 0
	m.automerge[195] = true
	check(199, 195)
}

func BenchmarkAdmissionHistory(b *testing.B) {
	for _, n := range []int{0, 20} {
		for _, warm := range []bool{false, true} {
			b.Run(fmt.Sprintf("last=%d/warm=%t", n, warm), func(b *testing.B) {
				e, _, reads := lateSchedules(n)
				if !warm {
					e.cfg.Policy.UnscheduledTTL = 0
				}
				if _, err := e.readyPRs(b.Context(), e.logger); err != nil {
					b.Fatal(err)
				}
				*reads = 0
				for b.Loop() {
					if prs, err := e.readyPRs(b.Context(), e.logger); err != nil || len(prs) != min(n, 4) {
						b.Fatal(err, len(prs))
					}
				}
				b.ReportMetric(float64(*reads)/float64(b.N), "schedule-reads/op")
			})
		}
	}
}
