package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/checkpoint/postgres"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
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
	page, err := reports.History(t.Context(), key, HistoryFilter{})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].Gate != "failure" {
		t.Fatalf("failed parent: %+v %v", page, err)
	}
	parent := page.Attempts[0]
	if parent.ID == "" || parent.Batch == "" || len(parent.Members) != 2 {
		t.Fatal(parent)
	}
	if p, err := reports.History(t.Context(), key, HistoryFilter{PR: 1, Commit: "head-2"}); err != nil || len(p.Attempts) != 0 {
		t.Fatal("attributed sibling head to wrong PR")
	}
	// The children have not been staged yet. Recover from the pending split.
	e = New(e.cfg, m, m)
	drive(e, 14)
	m.prs[1].Head.Sha = "later"
	page, err = reports.History(t.Context(), key, HistoryFilter{PR: 1, Limit: 1})
	if err != nil || len(page.Attempts) != 1 || page.Next == "" {
		t.Fatalf("missing child or cursor: %+v %v", page, err)
	}
	child := page.Attempts[0]
	if child.ID == parent.ID || child.Parent != parent.ID || child.Batch == parent.Batch || child.Split != 1 ||
		len(child.Members) != 1 || child.Members[0].SHA != "head-1" || child.Members[0].MergedAt.IsZero() {
		t.Fatal(child)
	}
	page, err = reports.History(t.Context(), key, HistoryFilter{PR: 1, Before: page.Next})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].ID != parent.ID {
		t.Fatalf("wrong previous page: %+v %v", page, err)
	}
	page, err = reports.History(t.Context(), key, HistoryFilter{Commit: "head-2", Attempt: child.ID})
	if err != nil || len(page.Attempts) != 0 {
		t.Fatal("filters did not intersect")
	}
	key.Base = "other"
	if _, err := reports.History(t.Context(), key, HistoryFilter{}); !errors.Is(err, ErrNoReport) {
		t.Fatal("cross-queue history")
	}
}

func TestTraceRetry(t *testing.T) {
	m := newMock(-1, 1)
	e := traceEngine(m, 2)
	e.cfg.GateTimeout = time.Second
	m.runStatus = "running"
	drive(e, 1)
	first, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{})
	if err != nil || len(first.Attempts) != 1 {
		t.Fatal(first, err)
	}
	e.active[0].phaseSince = time.Now().Add(-time.Minute)
	drive(e, 1)
	if len(m.staged) != 1 {
		t.Fatal("busy attempt was replaced")
	}
	m.runStatus = "skipped"
	for range 2 {
		e.active[0].phaseSince = time.Now().Add(-time.Minute)
		drive(e, 1)
	}
	page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{})
	if err != nil || len(page.Attempts) != 2 {
		t.Fatal(page, err)
	}
	a, b := page.Attempts[0], page.Attempts[1]
	if a.Previous != b.ID || a.Number != 3 || a.Batch != first.Attempts[0].Batch || b.ID == first.Attempts[0].ID {
		t.Fatal(page)
	}
	if _, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{Before: first.Attempts[0].ID}); !errors.Is(err, ErrHistoryCursor) {
		t.Fatal("evicted cursor accepted")
	}
}

type unavailableStager struct{}

func (unavailableStager) BuildStaging(context.Context, string, string, []gitops.MergedRef) (string, int, error) {
	return "", 0, errors.New("push response lost")
}

func TestTraceTimeoutAfterUnknownPush(t *testing.T) {
	m := newMock(-1, 1)
	e := traceEngine(m, 8)
	m.runStatus = "unknown"
	e.cfg.GateTimeout = time.Minute
	drive(e, 1)
	a := e.active[0]
	first := a.traceID
	a.phaseSince = time.Now().Add(-time.Hour)
	e.st = unavailableStager{}
	if err := e.Reconcile(t.Context()); err == nil || a.traceID != first {
		t.Fatalf("failed push changed active attempt: %v, %q", err, a.traceID)
	}
	e.st = m
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{})
	if err != nil || len(page.Attempts) != 3 {
		t.Fatal(page, err)
	}
	next, failed, original := page.Attempts[0], page.Attempts[1], page.Attempts[2]
	if failed.Decision != "staging_unknown" || failed.Number != 2 || failed.Previous != first ||
		next.Number != 3 || next.Previous != failed.ID || next.Batch != original.Batch ||
		original.ID != first || original.Decision != "superseded" {
		t.Fatalf("broken timeout chain: %+v", page)
	}
}

func TestTraceReadmissionAfterDroppedSplit(t *testing.T) {
	m := newMock(2, 1, 2)
	e := traceEngine(m, 8)
	drive(e, 2)
	if len(e.history.Pending) != 2 {
		t.Fatal("missing split")
	}
	m.automerge[1], m.automerge[2] = false, false
	drive(e, 2)
	m.addPR(2)
	m.prs[2].Head.Sha = "replacement"
	drive(e, 1)
	page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{Commit: "replacement"})
	if err != nil || len(page.Attempts) != 1 {
		t.Fatal(page, err)
	}
	if a := page.Attempts[0]; a.Parent != "" || a.Split != 0 || a.Reason != "admitted" {
		t.Fatalf("new admission inherited discarded split: %+v", a)
	}
}

func TestTraceJobsAfterShortCircuit(t *testing.T) {
	for _, attempt := range []int{1, 2, 0} {
		t.Run(fmt.Sprint(attempt), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1/repos/example/project/actions/runs" {
					t.Errorf("unexpected request: %s", r.URL.Path)
					http.NotFound(w, r)
					return
				}
				_, _ = fmt.Fprintf(w, `{"total_count":2,"workflow_runs":[
					{"id":1,"run_attempt":%d,"index_in_repo":1,"event":"push","commit_sha":"sha","prettyref":"stage","workflow_id":"build","status":"success"},
					{"id":2,"run_attempt":1,"index_in_repo":2,"event":"push","commit_sha":"sha","prettyref":"stage","workflow_id":"lint","status":"running"}]}`, attempt)
			}))
			defer srv.Close()
			cfg := forge.DefaultConfig()
			gate, err := forge.ParseGate("", "build:unit", "")
			if err != nil {
				t.Fatal(err)
			}
			cfg.Gate = gate
			e := traceEngine(newMock(-1), 8)
			e.fc, err = forge.NewWithConfig(srv.URL, "test", cfg)
			if err != nil {
				t.Fatal(err)
			}
			old := forge.RunEvidence{ID: 1, Attempt: 1, Workflow: "build", Status: "success", Jobs: map[string]string{"unit": "success"}}
			e.history.Attempts = []Attempt{{ID: "test", Runs: []forge.RunEvidence{old}}}
			status, err := e.runStatus(t.Context(), &activeBatch{traceID: "test", stagingSHA: "sha", stagingBranch: "stage"})
			if err != nil || status != "running" {
				t.Fatal(status, err)
			}
			runs := e.history.Attempts[0].Runs
			if runs[0].Jobs["unit"] != "success" {
				t.Fatal("lost previously observed jobs", runs)
			}
			if attempt != 1 && (len(runs) != 3 || runs[1].Attempt != attempt || runs[1].Jobs != nil) {
				t.Fatal("carried jobs into a new or unknown attempt", runs)
			}
		})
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
	page, err := e.cfg.Reports.History(t.Context(), key, HistoryFilter{})
	if err != nil || len(page.Attempts) != 2 || page.Attempts[0].ID == page.Attempts[1].ID {
		t.Fatal(page, err)
	}
	v, _ := e.cfg.Reports.queues.Load(key)
	expired := v.(view)
	expired.expires = time.Now().Add(-time.Second)
	e.cfg.Reports.queues.Store(key, expired)
	if _, err := e.cfg.Reports.History(t.Context(), key, HistoryFilter{}); !errors.Is(err, ErrNoReport) {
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
	page, err := e.cfg.Reports.History(t.Context(), key, HistoryFilter{Commit: m.prs[1].MergeCommitSHA})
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
	page, err = e.cfg.Reports.History(t.Context(), key, HistoryFilter{Attempt: a.ID})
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
	page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{})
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
	page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{})
	if err != nil || len(page.Attempts) != 2 {
		t.Fatal(page, err)
	}
	parent, child := page.Attempts[1], page.Attempts[0]
	if parent.Conflict != 2 || parent.Gate != "" || child.Parent != parent.ID || child.Reason != "conflict" {
		t.Fatal(parent, child)
	}
}

type measuredCheckpoint struct {
	memoryCheckpointStore
	bytes int
}

func (s *measuredCheckpoint) SaveQueue(_ context.Context, snap checkpoint.QueueSnapshot) error {
	raw, err := json.Marshal(snap)
	s.bytes += len(raw)
	s.saves++
	return err
}

// Serialize only when the engine actually saves the checkpoint.
func BenchmarkTraceWarm(b *testing.B) {
	for _, size := range []int{3, 44, 250} {
		for _, limit := range []int{0, 32} {
			b.Run(fmt.Sprintf("members=%d/retain=%d", size, limit), func(b *testing.B) {
				m := newMock(-1)
				for n := 1; n <= size; n++ {
					m.addPR(n)
					m.prs[n].Head.Sha = fmt.Sprintf("%040x", n)
				}
				// Only idle stages can be replaced during warm-up.
				m.runStatus = "pending"
				e := traceEngine(m, limit)
				store := &measuredCheckpoint{}
				e.cfg.Checkpoint = store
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
				m.runStatus = "running"
				if err := e.Reconcile(b.Context()); err != nil {
					b.Fatal(err)
				}
				store.bytes, store.saves = 0, 0
				gets, runs, writes := 0, 0, len(m.calls)
				m.beforeGetPR = func(int) { gets++ }
				m.beforeRunStatus = func(string) { runs++ }
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := e.Reconcile(b.Context()); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(store.bytes)/float64(b.N), "checkpoint-B/op")
				b.ReportMetric(float64(store.saves)/float64(b.N), "saves/op")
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

type retryCheckpoint struct {
	memoryCheckpointStore
	fail bool
}

func (s *retryCheckpoint) SaveQueue(ctx context.Context, snapshot checkpoint.QueueSnapshot) error {
	if s.fail {
		return errors.New("offline")
	}
	return s.memoryCheckpointStore.SaveQueue(ctx, snapshot)
}

func TestTraceRetrySave(t *testing.T) {
	m := newMock(-1, 1)
	m.runStatus = "running"
	e := traceEngine(m, 8)
	store := &retryCheckpoint{}
	e.cfg.Checkpoint = store
	drive(e, 1)
	saves := store.saves
	store.fail = true
	if err := e.Reconcile(t.Context()); err == nil {
		t.Fatal("expected failed write")
	}
	store.fail = false
	drive(e, 1)
	if store.saves != saves+1 || !strings.Contains(string(store.saved.Trace), "running") {
		t.Fatal("failed checkpoint was not retried")
	}
}

func TestTracePostgresLeadership(t *testing.T) {
	if os.Getenv("SHUNT_TEST_POSTGRES") != "1" {
		t.Skip("requires a disposable PostgreSQL cluster")
	}
	m := newMock(-1)
	m.runStatus = "running"
	for n := 1; n <= 44; n++ {
		m.addPR(n)
	}
	ctx := t.Context()
	var db *sql.DB
	var engines []*Engine
	for _, holder := range []string{"first", "second"} {
		conn, err := sql.Open("pgx", "sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		db = conn
		store := postgres.New(conn, "trace_load")
		if err := store.ApplyMigrations(ctx); err != nil {
			t.Fatal(err)
		}
		cfg := traceEngine(m, 32).cfg
		cfg.Checkpoint, cfg.Lease, cfg.LeaseHolderID = store, store, holder
		engines = append(engines, New(cfg, m, m))
	}
	var previous string
	for i := range 40 {
		leader, follower := engines[i%2], engines[1-i%2]
		drive(leader, 1)
		done := make(chan error, 1)
		go func() { done <- follower.Reconcile(ctx) }()
		drive(leader, 2)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		page, err := leader.cfg.Reports.History(t.Context(), leader.metricLabels(), HistoryFilter{Limit: 50})
		if err != nil || len(page.Attempts) != min(i+1, 32) || len(m.staged) != i+1 {
			t.Fatalf("handoff %d: %v, attempts %d, builds %d", i, err, len(page.Attempts), len(m.staged))
		}
		a := page.Attempts[0]
		if a.Previous != previous || len(a.Members) != 44 || a.Gate != "running" {
			t.Fatalf("handoff %d lost lineage or membership", i)
		}
		previous = a.ID
		if _, err := db.ExecContext(ctx, "UPDATE shunt_queue_leases_trace_load SET expires_at = now()"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTraceRendering(t *testing.T) {
	m := newMock(-1, 1)
	e := traceEngine(m, 3)
	e.cfg.PublicURL = "https://forge.example.org"
	drive(e, 1)
	sha := strings.Repeat("a", 40)
	e.history.Attempts[0].StagingSHA = sha
	rows, err := e.queueCommentStatuses(t.Context())
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	body := e.queueCommentBody(rows[0])
	link := "https://forge.example.org/example/project/commit/" + sha
	if !strings.Contains(body, "](<"+link+">)") {
		t.Fatal("missing staging link in active PR comment")
	}
	e.cfg.PublicURL = "https://user@forge.example.org"
	unsafeRows, err := e.queueCommentStatuses(t.Context())
	if err != nil || len(unsafeRows) != 1 || strings.Contains(unsafeRows[0].state, "https://") {
		t.Fatal("unexpected staging link")
	}
	if os.Getenv("SHUNT_TEST_RENDER") != "1" {
		return
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1:3000/api/v1/markdown/raw", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("Authorization", "token "+os.Getenv("SHUNT_TEST_RENDER_TOKEN"))
	client := http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	html, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != 200 || !strings.Contains(string(html), "MQ-") ||
		!strings.Contains(string(html), "href=\""+link+"\"") {
		t.Fatalf("render failed: %s, %v", resp.Status, err)
	}
}

func TestTraceGateTransitions(t *testing.T) {
	m := newMock(-1, 1)
	e := traceEngine(m, 8)
	m.runStatus = "running"
	drive(e, 4)
	m.runStatus = "success"
	drive(e, 1)
	page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{})
	raw, _ := json.Marshal(page)
	if err != nil || !strings.Contains(string(raw), `"queued_at"`) || strings.Count(string(raw), `"status":"running"`) != 1 || !strings.Contains(string(raw), `"status":"success"`) {
		t.Fatalf("missing or repeated transitions: %s, %v", raw, err)
	}
}

func TestTraceTreeComparison(t *testing.T) {
	sha, tree := strings.Repeat("a", 40), strings.Repeat("b", 40)
	response := sha
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/example/project/git/commits/"+sha {
			t.Error(r.URL.Path)
		}
		requests++
		_, _ = fmt.Fprintf(w, `{"sha":"%s","commit":{"tree":{"sha":"%s"}}}`, response, tree)
	}))
	defer srv.Close()
	e := traceEngine(newMock(-1), 1)
	e.fc = forge.New(srv.URL, "test")
	a := Attempt{ID: "id", StagingSHA: sha, TreeSHA: tree, Decision: "merged", Gate: "success",
		Members: []TraceMember{{PR: 1, SHA: sha, MergedSHA: sha, ReleasedAt: time.Now(), MergedAt: time.Now()}}}
	check := func(want string, count int) {
		t.Helper()
		e.history = journal{Attempts: []Attempt{a}, dirty: true}
		e.publishReport()
		page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{Attempt: "id", Verify: true})
		if err != nil || len(page.Attempts) != 1 || page.Attempts[0].TreeComparison != want || requests != count {
			t.Fatalf("comparison %s: %v, requests %d, %v", want, page, requests, err)
		}
	}
	check("equal", 1)
	a.TreeSHA = strings.Repeat("c", 40)
	check("different", 2)
	response = tree
	check("unknown", 3)
	a.Members[0].MergedAt = time.Time{}
	check("unknown", 3)
}

func TestTraceLandingRecovery(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := traceEngine(m, 4)
	drive(e, 1)
	a := e.active[0]
	e.requeueActiveRemainder(a, "retrying after forge merge recovery", a.prs)
	e.cleanupBatch(t.Context(), a)
	drive(e, 1)
	page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{})
	if err != nil || len(page.Attempts) != 2 || page.Attempts[0].Previous != a.traceID {
		t.Fatalf("missing recovery link: %v, %v", page, err)
	}
}

type prePushFailure struct{}

func (prePushFailure) BuildStaging(context.Context, string, string, []gitops.MergedRef) (string, int, error) {
	return "", 0, gitops.ErrBeforePush
}

func TestTraceRetryAfterPrePushFailure(t *testing.T) {
	m := newMock(2, 1, 2)
	e := traceEngine(m, 8)
	drive(e, 2)
	e.st = prePushFailure{}
	if err := e.Reconcile(t.Context()); !errors.Is(err, gitops.ErrBeforePush) {
		t.Fatal(err)
	}
	e = New(e.cfg, m, m)
	drive(e, 1)
	a := e.history.Attempts
	if len(a) != 3 || a[1].Parent != a[0].ID || a[2].Parent != a[0].ID ||
		a[2].Previous != a[1].ID || a[2].Batch != a[1].Batch || a[2].Number != 2 || a[2].Split != 1 || a[2].Reason != "staging_retry" {
		t.Fatal(a)
	}
}

func TestTraceEvictedSubmission(t *testing.T) {
	m := newMock(-1, 1)
	e := traceEngine(m, 1)
	drive(e, 1)
	a := e.active[0]
	refs, from := stagingRefs(a.prs), origin{From: a.traceID, Reason: "gate_timeout"}
	e.st = unavailableStager{}
	_, _, err, lost := e.buildAttempt(t.Context(), "retry", refs, from, a)
	if err == nil {
		t.Fatal("expected an unknown push result")
	}
	e.trimHistory()
	raw := e.history.encode()
	e.history = journal{}
	if err := json.Unmarshal(raw, &e.history); err != nil {
		t.Fatal(err)
	}
	e.st = m
	_, _, err, id := e.buildAttempt(t.Context(), "next", refs, from, a)
	if next := e.history.find(id); err != nil || next == nil || next.Number != 3 || next.Previous != lost {
		t.Fatal(next, err)
	}
}
