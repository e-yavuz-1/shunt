package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

type pagedQueue struct {
	*mock
	client          *forge.Client
	protectionReads *int
}

func (p pagedQueue) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	return p.client.ListOpenPRs(ctx, owner, repo, base)
}

func (p pagedQueue) ProtectedBranch(ctx context.Context, owner, repo, branch string) (forge.BranchProtection, error) {
	*p.protectionReads++
	return p.mock.ProtectedBranch(ctx, owner, repo, branch)
}

func queueCPU() int64 {
	var r syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &r)
	return (r.Utime.Nano() + r.Stime.Nano()) / 1000
}

func TestQueuePages(t *testing.T) {
	capacity := 50
	if os.Getenv("PAGE_CAP") == "100" {
		capacity = 100
	}
	for _, tc := range []struct{ open, scheduled, delay, rate int }{
		{72, 44, 0, 100000},
		{250, 150, 0, 100000},
		{72, 44, 10, 100000},
		{72, 44, 0, 2},
	} {
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprint(tc, enabled), func(t *testing.T) {
				m := newMock(-1)
				for n := 1; n <= tc.open; n++ {
					m.addPR(n)
					m.automerge[n] = n <= tc.scheduled
					m.scheduleLive[n] = m.automerge[n]
				}
				var pages atomic.Int64
				gets, gates, rules, schedules := 0, 0, 0, 0
				m.beforeAutomergeState = func(int) { schedules++ }
				m.beforeRunStatus = func(string) { gates++ }
				m.beforeGetPR = func(int) { gets++ }
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					pages.Add(1)
					time.Sleep(time.Duration(tc.delay) * time.Millisecond)
					p, _ := strconv.Atoi(r.URL.Query().Get("page"))
					items, _ := m.ListOpenPRs(r.Context(), "", "", "")
					limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
					if os.Getenv("REPORT_TOTAL") == "true" {
						w.Header().Set("X-Total-Count", strconv.Itoa(len(items)))
					}
					size := min(capacity, limit)
					lo := min((p-1)*size, len(items))
					json.NewEncoder(w).Encode(append([]forge.PullRequest{}, items[lo:min(lo+size, len(items))]...))
				}))
				defer server.Close()
				cfg := forge.DefaultConfig()
				cfg.RatePerSecond = float64(tc.rate)
				client, err := forge.NewWithConfig(server.URL, "", cfg)
				if err != nil {
					t.Fatal(err)
				}
				e, _, _ := holdEngine(t, 0, m)
				config := e.cfg
				config.MaxBatch = 10
				if !enabled {
					config.Policy.Holds = nil
				}
				policy := os.Getenv("GUARD_POLICY")
				config.Policy.ExternalMerger = policy == "external"
				config.Policy.RejectBouncedHeads = policy == "reject"
				e = New(config, pagedQueue{m, client, &rules}, m)
				e.logger = slog.New(slog.DiscardHandler)
				var a, b runtime.MemStats
				runtime.GC()
				runtime.ReadMemStats(&a)
				cpu := queueCPU()
				start := time.Now()
				var first, second int64
				target := tc.scheduled
				if tc.rate == 2 {
					target = 11
				}
				for i := 0; i < tc.open*5 && len(m.merged) < target; i++ {
					if err := e.Reconcile(t.Context()); err != nil {
						t.Fatal(err)
					}
					m.advanceNative()
					if first == 0 && len(m.merged) > 0 {
						first = time.Since(start).Microseconds()
					}
					if second == 0 && len(m.staged) >= 2 {
						second = time.Since(start).Microseconds()
					}
				}
				elapsed := time.Since(start).Microseconds()
				cpu = queueCPU() - cpu
				runtime.ReadMemStats(&b)
				t.Logf("sample open=%d scheduled=%d delay=%d rate=%d hold=%t merged=%d pages=%d first_us=%d second_us=%d elapsed_us=%d cpu_us=%d alloc_KiB=%d gets=%d cap=%d gates=%d policy=%s total=%s rules=%d schedules=%d statuses=%d writes=%d", tc.open, tc.scheduled, tc.delay, tc.rate, enabled, len(m.merged), pages.Load(), first, second, elapsed, cpu, (b.TotalAlloc-a.TotalAlloc)/1024, gets, capacity, gates, policy, os.Getenv("REPORT_TOTAL"), rules, schedules, m.statusReads, len(m.statuses))
				if tc.rate == 2 && (enabled || policy != "") && elapsed < (pages.Load()-4)*500000-100000 {
					t.Fatal("expected the process-wide rate limit to delay requests beyond the initial burst")
				}
				if len(m.merged) != target || first == 0 || second == 0 {
					t.Fatal("incomplete queue")
				}
			})
		}
	}
}

func TestAdmissionCost(t *testing.T) {
	for _, n := range []int{72, 250} {
		for _, comments := range []bool{false, true} {
			for _, linger := range []bool{false, true} {
				m := newMock(-1)
				for i := 1; i <= n; i++ {
					m.addPR(i)
					m.automerge[i] = linger
					m.scheduleLive[i] = linger
				}
				e, _, _ := holdEngine(t, 0, m)
				e.logger = slog.New(slog.DiscardHandler)
				e.cfg.QueueComments = comments
				e.cfg.BatchLinger, e.cfg.BatchTarget = time.Hour, n+1
				reads := 0
				m.beforeAutomergeState = func(int) { reads++ }
				for range 10 {
					if err := e.Reconcile(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				if len(m.staged) != 0 {
					t.Fatal("unexpected staging")
				}
				t.Logf("idle open=%d comments=%t linger=%t lists=%d schedules=%d", n, comments, linger, m.listCalls, reads)
			}
		}
	}
}

func TestSharedHeadProgress(t *testing.T) {
	policy := os.Getenv("GUARD_POLICY")
	m := newMock(1, 1, 2, 3)
	m.prs[2].Base.Ref, m.prs[2].Head.Sha = "other", m.prs[1].Head.Sha
	e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", MaxBatch: 1,
		Policy: Policy{ExternalMerger: policy == "external", RejectBouncedHeads: policy == "reject"}}, m, m)
	for range 5 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		m.advanceNative()
	}
	t.Logf("conflict policy=%s lists=%d stages=%v merged=%v", policy, m.listCalls, m.staged, m.merged)
}
