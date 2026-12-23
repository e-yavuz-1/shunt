package engine

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"
)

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
				e.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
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
