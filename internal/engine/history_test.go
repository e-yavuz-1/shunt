package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func traceEngine(m *mock, limit int) *Engine {
	return New(Config{Owner: "example", Repo: "project", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		Reports: &Reports{TraceAttempts: limit}, Checkpoint: &memoryCheckpointStore{}}, m, m)
}

func TestTraceSplitAndHistory(t *testing.T) {
	m := newMock(2, 1, 2)
	e := traceEngine(m, 12)
	drive(t, e, 2)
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
	drive(t, e, 14)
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
	drive(t, e, 1)
	first, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{})
	if err != nil || len(first.Attempts) != 1 {
		t.Fatal(first, err)
	}
	drive(t, e, 1)
	if len(m.staged) != 1 {
		t.Fatal("busy attempt was replaced")
	}
	m.runStatus, m.runStatusSet = "", true
	for range 2 {
		e.active[0].phaseSince = time.Now().Add(-time.Minute)
		drive(t, e, 1)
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

func TestTraceParallelRetention(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := traceEngine(m, 1)
	e.cfg.BisectFanout = 2
	e.enqueue([]int{1}, []int{2})
	m.runStatus = "running"
	drive(t, e, 2)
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
	drive(t, e, 2)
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
		first.MergedSHA != "merge-1" || first.MergedURL != "" ||
		second.URL != "https://forge.example.org/sub/example/project/pulls/2" || second.HeadURL != "" {
		t.Fatal(a)
	}
	m.advanceNative()
	e = New(e.cfg, m, m)
	drive(t, e, 3)
	page, err = e.cfg.Reports.History(t.Context(), key, HistoryFilter{Attempt: a.ID})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].Decision != "merged" ||
		page.Attempts[0].Members[1].MergedAt.IsZero() || page.Attempts[0].Members[0] != first {
		t.Fatal(page, err)
	}
}

func TestTraceCancellation(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := traceEngine(m, 3)
	e.cfg.Policy.RequeueCancelled = true
	m.runStatus = "cancelled"
	drive(t, e, 2)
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
	drive(t, e, 2)
	page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{})
	if err != nil || len(page.Attempts) != 2 {
		t.Fatal(page, err)
	}
	parent, child := page.Attempts[1], page.Attempts[0]
	if parent.Conflict != 2 || parent.Gate != "" || child.Parent != parent.ID || child.Reason != "conflict" {
		t.Fatal(parent, child)
	}
}

func TestTraceUnchangedCheckpoint(t *testing.T) {
	m := newMock(-1, 1)
	m.runStatus = "running"
	e := traceEngine(m, 8)
	drive(t, e, 2)
	store := e.cfg.Checkpoint.(*memoryCheckpointStore)
	saves := store.saves
	drive(t, e, 3)
	if store.saves != saves {
		t.Fatalf("unchanged gate rewrote history %d times", store.saves-saves)
	}
	m.runStatus = "success"
	drive(t, e, 1)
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
	drive(t, e, 1)
	saves := store.saves
	store.fail = true
	if err := e.Reconcile(t.Context()); err == nil {
		t.Fatal("expected failed write")
	}
	store.fail = false
	drive(t, e, 1)
	if store.saves != saves+1 || !strings.Contains(string(store.saved.Trace), "running") {
		t.Fatal("failed checkpoint was not retried")
	}
}

func TestReleaseRequiresSavedStage(t *testing.T) {
	m := newMock(-1, 1)
	store := &retryCheckpoint{fail: true}
	f := &releaseForge{treeForge: treeForge{m}, store: &store.memoryCheckpointStore}
	cfg := traceEngine(m, 4).cfg
	cfg.Checkpoint = store
	e := New(cfg, f, m)
	// Staging succeeds, but neither the first save nor the retry can commit.
	for range 2 {
		if err := e.Reconcile(t.Context()); err == nil || len(m.staged) != 1 || len(m.statuses) != 0 || store.saved != nil {
			t.Fatalf("unsaved stage: err=%v staged=%v statuses=%v", err, m.staged, m.statuses)
		}
	}
	store.fail = false
	drive(t, e, 1)
	if len(m.staged) != 1 || m.nativePending[1] == "" || f.at == nil || len(f.at.Active) != 1 ||
		f.at.Active[0].StagingSHA != m.branchHeads[m.stagingBranches[0]] || f.at.Active[0].StagingBranch != m.stagingBranches[0] {
		t.Fatalf("missing original stage at release: saved=%v pending=%v", f.at, m.nativePending)
	}
}

func TestTraceGateTransitions(t *testing.T) {
	m := newMock(-1, 1)
	e := traceEngine(m, 8)
	m.runStatus = "running"
	drive(t, e, 4)
	m.runStatus = "success"
	drive(t, e, 1)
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
	st := &treeStager{mock: newMock(-1), mode: "invalid"}
	e.st = st
	check("unknown", 1)
	if st.reads != 1 {
		t.Fatal("expected Git verification")
	}
	e.st = st.mock
	a.TreeSHA = sha
	check("unknown", 1)
	a.TreeSHA = strings.Repeat("c", 40)
	check("different", 2)
	response = tree
	check("unknown", 3)
	a.Members[0].MergedAt = time.Time{}
	check("unknown", 3)
}

func TestTraceRestoresHeldLeaf(t *testing.T) {
	m := newMock(1, 1, 2)
	e := traceEngine(m, 8)
	drive(t, e, 4)
	if len(e.history.Attempts) != 2 {
		t.Fatal(e.history.Attempts)
	}
	id := e.history.Attempts[1].ID
	restarted := New(e.cfg, m, m)
	if err := restarted.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !restarted.liveAttempt(id) {
		t.Fatal("lost held leaf after restart")
	}
	drive(t, restarted, 12)
	if a := restarted.history.find(id); a == nil || a.Decision != "gate_failed" {
		t.Fatal(a)
	}
}

func TestExplainWithoutControls(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.prs[2].Base.Ref, m.prs[2].Head.Sha = "other", m.prs[1].Head.Sha
	e := traceEngine(m, 0)
	drive(t, e, 1)
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || len(rows) != 1 || rows[0].Code != "active" {
		t.Fatal(rows, err)
	}
	if len(e.history.Attempts) != 0 {
		t.Fatal("explain enabled history")
	}
	e.cfg.Reports.Forget(e.metricLabels())
	if _, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels()); !errors.Is(err, ErrNoReport) {
		t.Fatal("served forgotten report")
	}
}

func TestExplainPendingRunNowAfterPush(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.BatchLinger = time.Hour
	s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
	drive(t, e, 1)
	c := hold.Command{ID: "once", Action: "run_now", Scope: "queue", Reason: "ready", Window: s.Window(q).ID}
	if _, err := s.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	m.stageErr = errors.New("offline")
	if err := e.Reconcile(t.Context()); err == nil || len(e.pending) != 1 {
		t.Fatal("expected a pending manual retry", err)
	}
	m.prs[1].Head.Sha = "later"
	report, err := s.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	out := report.(preview)
	if len(out.Rows) != 2 || out.Rows[0].Eligible || out.Rows[0].Code != "head_changed" || fmt.Sprint(out.Batch) != "[2]" {
		t.Fatal(out)
	}
}

type historyTreeReader struct {
	*mock
	tree string
}

func (s historyTreeReader) CommitTrees(context.Context, string, []string) ([]string, error) {
	return []string{s.tree}, nil
}

func TestTraceCumulativeVerification(t *testing.T) {
	e := traceEngine(newMock(-1), 8)
	tree := strings.Repeat("f", 40)
	e.st = historyTreeReader{newMock(-1), tree}
	now := time.Now()
	prefix := TraceMember{PR: 1, SHA: strings.Repeat("a", 40), ReleasedAt: now, MergedAt: now, MergedSHA: strings.Repeat("1", 40)}
	last := TraceMember{PR: 2, SHA: strings.Repeat("b", 40), ReleasedAt: now, MergedAt: now, MergedSHA: strings.Repeat("2", 40)}
	left := Attempt{ID: "left", Stage: "stage-100-0-2-r0", Decision: "merged", Gate: "success", BaseSHA: strings.Repeat("3", 40), Members: []TraceMember{prefix}}
	right := Attempt{ID: "right", Stage: "stage-100-0-3-r1", Decision: "merged", Gate: "success", BaseSHA: left.BaseSHA,
		TreeSHA: tree, StagingSHA: strings.Repeat("4", 40), Members: []TraceMember{{PR: prefix.PR, SHA: prefix.SHA}, last}}
	check := func(want string) {
		t.Helper()
		e.history = journal{Attempts: []Attempt{left, right}, dirty: true}
		e.publishReport()
		page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{Attempt: right.ID, Verify: true})
		if err != nil || len(page.Attempts) != 1 || page.Attempts[0].TreeComparison != want {
			t.Fatalf("want %s, got %+v %v", want, page, err)
		}
		if !right.Members[0].MergedAt.IsZero() {
			t.Fatal("verification mutated queue evidence")
		}
	}
	check("equal")
	left.Stage = "stage-101-0-2-r0"
	check("unknown")
	left.Stage = "stage-100-0-2-r0"
	left.Members[0].SHA = last.SHA
	check("unknown")
}

func TestTraceRecoveredSplitMerge(t *testing.T) {
	m := newMock(-1, 2)
	e := traceEngine(m, 8)
	tree := strings.Repeat("f", 40)
	e.st = historyTreeReader{m, tree}
	now := time.Now()
	first := TraceMember{PR: 1, SHA: strings.Repeat("a", 40)}
	last := TraceMember{PR: 2, SHA: strings.Repeat("b", 40)}
	left := Attempt{ID: "left", Stage: "stage-100-0-2-r0", Decision: "merged", Gate: "success", BaseSHA: strings.Repeat("3", 40), Members: []TraceMember{first}}
	left.Ended = now
	left.Members[0].ReleasedAt, left.Members[0].MergedAt, left.Members[0].MergedSHA = now, now, strings.Repeat("1", 40)
	right := Attempt{ID: "right", Stage: "stage-100-0-3-r1", Decision: "testing", Gate: "success", BaseSHA: left.BaseSHA,
		TreeSHA: tree, StagingSHA: strings.Repeat("4", 40), Members: []TraceMember{first, last}}
	j := journal{Attempts: []Attempt{left, right}, dirty: true}
	pr := *m.prs[2]
	pr.Head.Sha, pr.Merged, pr.MergeCommitSHA = last.SHA, true, strings.Repeat("2", 40)
	b := &checkpoint.ActiveBatchSnapshot{StagingBranch: right.Stage, StagingSHA: right.StagingSHA, ReleasedAt: now, ReleasedPR: 2, Outcome: "success",
		PRs: []checkpoint.PullRequestSnapshot{{Number: 2, HeadSHA: last.SHA}}}
	e.restoreHistory(j.encode(), []recoveredMerge{{batch: b, pr: pr}})
	e.publishReport()
	page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{Attempt: right.ID, Verify: true})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].Decision != "merged" || page.Attempts[0].TreeComparison != "equal" {
		t.Fatalf("lost recovered cumulative merge: %+v %v", page, err)
	}
}

func TestTraceRecoveredGateAfterDelivery(t *testing.T) {
	m := newMock(-1, 1)
	cfg := traceEngine(m, 4).cfg
	store := cfg.Checkpoint.(*memoryCheckpointStore)
	f := &releaseForge{treeForge: treeForge{m}, store: store}
	e := New(cfg, f, m)
	m.runStatus = "running"
	drive(t, e, 2)
	m.runStatus = "success"
	drive(t, e, 1)
	if f.at == nil || m.nativePending[1] == "" {
		t.Fatal("missing release")
	}
	// Crash after delivery but before the end-of-tick save.
	store.saved = f.at
	m.advanceNative()
	e = New(cfg, f, m)
	if err := e.loadCheckpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(e.history.Attempts) != 1 || e.history.Attempts[0].Decision != "merged" || e.history.Attempts[0].Gate != "success" {
		t.Fatalf("lost successful gate after delivery: %+v", e.history.Attempts)
	}
}

func TestTraceSingleAttemptSkipsOtherEvidence(t *testing.T) {
	e := traceEngine(newMock(-1), 8)
	// A later attempt uses an incompatible job schema. Its evidence is
	// unrelated to the requested attempt and must not be decoded.
	raw := []byte(`{"Attempts":[{"id":"wanted"},{"id":"other","runs":[{"id":"wanted","jobs":false}]}]}`)
	e.cfg.Reports.queues.Store(e.metricLabels(), view{trace: raw})
	page, err := e.cfg.Reports.History(t.Context(), e.metricLabels(), HistoryFilter{Attempt: "wanted"})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].ID != "wanted" {
		t.Fatal(page, err)
	}
}

func TestTraceCachedSplitSource(t *testing.T) {
	m := newMock(4, 1, 2, 3, 4)
	e := traceEngine(m, 8)
	drive(t, e, 5)
	if len(m.staged) != 2 || len(e.active) != 1 || e.active[0].outcome != "failure" {
		t.Fatal("expected a cached failure after accepting the first half", m.staged)
	}
	root := e.history.Attempts[0].ID
	e = New(e.cfg, m, m)
	drive(t, e, 2)
	if len(m.staged) != 3 || len(e.history.Attempts) != 3 {
		t.Fatal("cached split must not invent a staging attempt", m.staged, e.history.Attempts)
	}
	child := e.history.Attempts[2]
	if child.Parent != root || child.Split != 1 || child.Reason != "split" {
		t.Fatal("lost source of the cached gate", child)
	}
}

func TestTracePendingRetryRetention(t *testing.T) {
	for _, restart := range []bool{false, true} {
		m := newMock(-1, 1, 2)
		e := traceEngine(m, 1)
		e.enqueue([]int{1}, []int{2})
		m.runStatus = "running"
		drive(t, e, 1)
		m.stageErr = errors.New("offline")
		if _, err := e.startNext(t.Context()); err == nil || len(e.history.Attempts) != 2 {
			t.Fatal("expected a failed push alongside the live sibling", err)
		}
		failed := e.history.Attempts[1]
		e.trimHistory()
		if restart {
			if err := e.saveCheckpoint(t.Context()); err != nil {
				t.Fatal(err)
			}
			e = New(e.cfg, m, m)
		}
		e.cfg.BisectFanout = 2
		m.stageErr = nil
		drive(t, e, 1)
		if len(e.history.Attempts) != 2 {
			t.Fatal("expected only the two live attempts", e.history.Attempts)
		}
		retry := e.history.Attempts[1]
		if retry.Previous != failed.ID || retry.Batch != failed.Batch || retry.Number != 2 {
			t.Fatalf("lost retry identity (restart=%v): %+v", restart, retry)
		}
	}
}

func TestTraceSpeculativeRetry(t *testing.T) {
	for _, mode := range []string{"conflict", "superseded"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(1, 1, 2)
			if mode == "conflict" {
				m.conflictPR = 2
			}
			e := traceEngine(m, 8)
			e.cfg.BisectFanout = 2
			e.trees["run"] = &bisectionTree{results: map[string]string{}, gateSHAs: map[string]string{}}
			e.enqueue([]int{1}, []int{2})
			e.markLineage("run", "r", e.pending...)
			e.history.plan("root", "split", 2, e.pending[1])
			drive(t, e, 1)
			if len(e.history.Attempts) != 2 {
				t.Fatal(e.history.Attempts)
			}
			first := e.history.Attempts[1]
			drive(t, e, 12)
			if len(e.history.Attempts) != 3 || !m.prs[2].Merged || !m.bounced[1] {
				t.Fatal(m.staged, e.history.Attempts)
			}
			retry := e.history.Attempts[2]
			if retry.Previous != first.ID || retry.Reason == "admitted" || retry.Batch == first.Batch {
				t.Fatalf("lost speculative ancestry after changing prefix: %+v", retry)
			}
		})
	}
}
