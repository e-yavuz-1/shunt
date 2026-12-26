package engine

import (
	"fmt"
	"log/slog"
	"testing"
)

// Measure a complete green queue, including rediscovery between four-PR batches.
// The mock has no network latency. Report API work separately from CPU cost.
func BenchmarkGreenQueue(b *testing.B) {
	for _, size := range [][3]int{{72, 44, 0}, {72, 44, 28}, {200, 20, 0}, {200, 20, 180}, {200, 0, 0}} {
		open, scheduled, offset := size[0], size[1], size[2]
		b.Run(fmt.Sprintf("%d-open-%d-scheduled-offset%d", open, scheduled, offset), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				m := newMock(-1)
				for i := 1; i <= open; i++ {
					m.addPR(i)
					m.automerge[i] = i > offset && i <= offset+scheduled
				}
				m.protection.EnableStatusCheck = true
				m.protection.StatusCheckContexts = []string{"queue"}
				reads := 0
				m.beforeAutomergeState = func(int) { reads++ }
				e := New(Config{Logger: slog.New(slog.DiscardHandler), Base: "main", StatusCtx: "queue", StagingBranch: "stage", MaxBatch: 4}, m, m)
				e.cfg.Policy.builtInForge = true
				for i := 0; i == 0 || i < 4*scheduled && len(m.merged) < scheduled; i++ {
					if err := e.Reconcile(b.Context()); err != nil {
						b.Fatal(err)
					}
					m.advanceNative()
				}
				if len(m.merged) != scheduled || len(m.staged) != scheduled/4 {
					b.Fatalf("merged %d, staged %d", len(m.merged), len(m.staged))
				}
				b.ReportMetric(float64(reads), "schedule-reads/op")
				b.ReportMetric(float64(m.statusReads), "status-reads/op")
				b.ReportMetric(float64(m.listCalls), "lists/op")
			}
		})
	}
}
