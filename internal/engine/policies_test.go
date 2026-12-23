package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/hold"
)

type infraForge struct{ *mock }

func (infraForge) GatePolicy() string { return "signal" }

func TestInfrastructureProbe(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.fc = infraForge{m}
	s.InfraThreshold, s.Cooldown = 2, time.Minute
	now := time.Now()
	e.now = func() time.Time { return now }
	m.runStatus = "infrastructure_error"
	e.cfg.BisectFanout = 2
	e.enqueue([]int{1}, []int{2})
	drive(e, 10)
	state, err := s.Read(q)
	if err != nil || state.Outage == nil || len(state.Outage.Attempts) != 2 ||
		fmt.Sprint(m.staged) != "[[1] [2]]" || len(m.bounced) != 0 {
		t.Fatalf("budget: %+v %v staged=%v bounced=%v", state, err, m.staged, m.bounced)
	}
	now = now.Add(time.Minute)
	m.runStatus = "running"
	drive(e, 3)
	if len(m.staged) != 3 {
		t.Fatalf("expected one probe: %v", m.staged)
	}
	m.runStatus = "success"
	drive(e, 1)
	if state, err := s.Read(q); err != nil || state.Outage != nil {
		t.Fatalf("probe did not recover: %v %v", state, err)
	}
}

func TestDeclaredDependency(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, _, _ := holdEngine(t, 0, m)
	// Exercise the public JSON shape, including a prerequisite with a higher PR number.
	if err := json.Unmarshal([]byte(`{"body":"Depends-On: #2"}`), m.prs[1]); err != nil {
		t.Fatal(err)
	}
	drive(e, 1)
	if fmt.Sprint(m.staged) != "[[1 2]]" {
		t.Fatal("disabled dependency policy changed admission")
	}
	if data, err := json.Marshal(m.prs[1]); err != nil || !strings.Contains(string(data), "Depends-On: #2") {
		t.Fatal("lost the dependency declaration")
	}
}

func TestDependencyOrderAndCycle(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, _, _ := holdEngine(t, 0, m)
	e.cfg.Dependencies = true
	m.prs[1].Body, m.prs[2].Body = "Depends-On: #2", "Depends-On: #1"
	drive(e, 1)
	why, err := dependencyBlocker(t.Context(), m, "o", "r", *m.prs[1])
	if err != nil || !strings.Contains(why, "cycle") || len(m.staged) != 0 {
		t.Fatalf("cycle: %q %v staged=%v", why, err, m.staged)
	}
	m.prs[2].Body = ""
	drive(e, 8)
	if fmt.Sprint(m.merged) != "[2 1]" || fmt.Sprint(m.staged) != "[[2] [1]]" {
		t.Fatalf("dependency order: %v %v", m.merged, m.staged)
	}
}

func (m *mock) StageBusy(context.Context, string, string, string, string) (bool, error) {
	return m.runStatus == "running", m.runStatusErr
}

type busyBranchForge struct {
	infraForge
	branch string
	err    error
}

func (f *busyBranchForge) StageBusy(_ context.Context, _, _, branch, _ string) (bool, error) {
	if branch == f.branch && f.err != nil {
		return false, f.err
	}
	return branch == f.branch, nil
}

type interruptedPush struct {
	Stager
	cancel context.CancelFunc
}

func (s interruptedPush) BuildStaging(ctx context.Context, base, branch string, refs []gitops.MergedRef) (string, int, error) {
	defer s.cancel()
	return s.Stager.BuildStaging(ctx, base, branch, refs)
}

func TestTimeoutTracksUncertainReplacement(t *testing.T) {
	t.Run("live", func(t *testing.T) { checkUncertainReplacement(t, false, false) })
	t.Run("restart", func(t *testing.T) { checkUncertainReplacement(t, true, false) })
	t.Run("interrupted", func(t *testing.T) { checkUncertainReplacement(t, true, true) })
}

func checkUncertainReplacement(t *testing.T, restart, interrupt bool) {
	m := newMock(-1, 1)
	f := &busyBranchForge{infraForge: infraForge{m}}
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", GateTimeout: time.Second}
	if restart {
		cfg.Checkpoint = &memoryCheckpointStore{}
	}
	e := New(cfg, f, m)
	now := time.Now()
	e.now = func() time.Time { return now }
	m.runStatus = "pending"
	drive(e, 1)
	e.st = lostPushReply{m}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if interrupt {
		e.st = interruptedPush{e.st, cancel}
	}
	now = now.Add(time.Minute)
	if err := e.Reconcile(ctx); err == nil || len(m.staged) != 2 {
		t.Fatal(m.staged, err)
	}
	e.st, f.branch = m, m.stagingBranches[1]
	if restart {
		e = New(cfg, f, m)
		e.now = func() time.Time { return now }
	}
	now = now.Add(time.Minute)
	drive(e, 1)
	if len(m.staged) != 2 {
		t.Fatal("duplicated uncertain replacement", m.staged)
	}
	f.branch = ""
	now = now.Add(time.Minute)
	drive(e, 1)
	if len(m.staged) != 3 {
		t.Fatal("retry never resumed", m.staged)
	}
}

func TestInfraRetryWaitsForOtherWorkflows(t *testing.T) {
	m := newMock(-1, 1)
	e, s, _ := holdEngine(t, 0, m)
	f := &busyBranchForge{infraForge: infraForge{m}}
	e.fc = f
	s.InfraThreshold, s.Cooldown = 2, time.Minute
	now := time.Now()
	e.now = func() time.Time { return now }
	m.runStatus = "infrastructure_error"
	drive(e, 1)
	f.branch = m.stagingBranches[0]
	drive(e, 1)
	now = now.Add(2 * time.Minute)
	drive(e, 2)
	if len(m.staged) != 1 {
		t.Fatal("duplicated running workflow", m.staged)
	}
	f.branch = ""
	now = now.Add(2 * time.Minute)
	drive(e, 2)
	if len(m.staged) != 2 {
		t.Fatal("retry never resumed", m.staged)
	}
}

func TestPendingSplitCannotEvictBusyRetry(t *testing.T) {
	m := newMock(-1, 1, 2, 3)
	e, s, _ := holdEngine(t, 0, m)
	e.cfg.BisectFanout = 2
	s.InfraThreshold, s.Cooldown = 2, time.Minute
	e.enqueue([]int{1}, []int{3})
	drive(e, 1)
	waiting := m.stagingBranches[1]
	e.fc = &busyBranchForge{infraForge: infraForge{m}, branch: waiting}
	m.beforeRunStatus = func(sha string) {
		m.runStatus = "running"
		if m.batchOf[sha][0] == 3 {
			m.runStatus = "infrastructure_error"
		}
	}
	e.enqueue([]int{2})
	drive(e, 2)
	if len(e.active) != 2 || e.active[1].retryBranch != waiting {
		t.Fatal("lost busy retry while making room for an earlier split")
	}
}

func TestBusyTimeoutReleasesCompletedSiblingSlot(t *testing.T) {
	checkSiblingSlot(t, nil)
}

func TestTimeoutLookupErrorReleasesCompletedSiblingSlot(t *testing.T) {
	checkSiblingSlot(t, fmt.Errorf("run lookup failed"))
}

func checkSiblingSlot(t *testing.T, lookupErr error) {
	t.Helper()
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests, e.cfg.BisectFanout, e.cfg.GateTimeout = 2, 2, time.Second
	now := time.Now()
	e.now = func() time.Time { return now }
	e.enqueue([]int{1}, []int{2})
	drive(e, 1)
	e.fc = &busyBranchForge{infraForge: infraForge{m}, branch: m.stagingBranches[0], err: lookupErr}
	m.beforeRunStatus = func(sha string) {
		m.runStatus = "success"
		if m.batchOf[sha][0] == 1 {
			m.runStatus = "running"
		}
	}
	now = now.Add(time.Minute)
	drive(e, 1)
	if slots, err := s.Reservations(q); err != nil || len(slots) != 1 || slots[m.stagingBranches[0]].IsZero() || len(m.merged) != 0 {
		t.Fatal(slots, m.merged, err)
	}
}

func TestSpeculativeConflictWaitsForEarlierBatch(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.conflictPR, m.conflictFirst, m.runStatus = 2, true, "running"
	e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", BisectFanout: 2}, m, m)
	e.enqueue([]int{1}, []int{2})
	drive(e, 3)
	if len(m.bounced) != 0 || len(m.staged) != 2 {
		t.Fatal(m.bounced, m.staged)
	}
	m.conflictFirst, m.runStatus = false, "success"
	drive(e, 8)
	if fmt.Sprint(m.merged) != "[1 2]" {
		t.Fatal(m.merged)
	}
}

func TestTimeoutKeepsBusySlot(t *testing.T) {
	for _, limit := range []int{0, 1} {
		m := newMock(-1, 1)
		m.runStatus = "running"
		e, s, _ := holdEngine(t, 0, m)
		s.MaxTests = limit
		e.cfg.GateTimeout = time.Second
		now := time.Now()
		e.now = func() time.Time { return now }
		drive(e, 1)
		now = now.Add(time.Minute)
		drive(e, 1)
		if len(m.staged) != 1 {
			t.Fatalf("duplicated running test: %v", m.staged)
		}
	}
}

func TestRestartReconcilesUncheckpointedSlot(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests = 1
	if ok, err := s.Capacity(q, "orphan", "", map[string]bool{}, time.Now().Add(-time.Hour)); err != nil || !ok {
		t.Fatal(ok, err)
	}
	now := time.Now()
	e.now = func() time.Time { return now }
	m.runStatus = "running"
	drive(e, 2)
	if len(m.staged) != 0 {
		t.Fatalf("reused a live reservation after restart: %v", m.staged)
	}
	now = now.Add(time.Minute)
	m.runStatus = "success"
	drive(e, 2)
	if len(m.staged) != 1 {
		t.Fatalf("did not release a completed reservation: %v", m.staged)
	}
}

func TestContractPreviewRespectsPendingCancellation(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	sha := strings.Repeat("a", 40)
	m.prs[1].Head.Sha = sha
	e.cfg.Reports = &Reports{}
	e.publishReport()
	e.publishBatches()
	s.Publish(q, map[string]hold.Batch{"stage": {SHA: "tip", Members: map[int]string{1: sha}}})
	c := hold.Command{ID: "stop", Action: "cancel", Scope: "sha", PR: 1, SHA: sha, Stage: "stage", Run: 42, Reason: "review"}
	if _, err := s.ApplySelected(q, "operator", c, "tip"); err != nil {
		t.Fatal(err)
	}
	value, err := s.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	drive(e, 1)
	if out := value.(map[string]any)["batch"].([]int); len(out) != 0 || len(m.staged) != 0 {
		t.Fatalf("preview %v, staged %v", out, m.staged)
	}
	m.addPR(2)
	value, err = s.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	out := value.(map[string]any)
	rows := out["prs"].([]Explanation)
	drive(e, 1)
	if len(rows) != 2 || rows[0].Code != "cancelling" || rows[0].Eligible || !rows[1].Eligible || rows[1].Position != 1 ||
		fmt.Sprint(out["batch"]) != "[2]" || fmt.Sprint(m.staged) != "[[2]]" {
		t.Fatalf("preview %v, staged %v", out, m.staged)
	}
}

func TestUnavailableHoldStorageStopsAdmissionAndRelease(t *testing.T) {
	for _, staged := range []bool{false, true} {
		m := newMock(-1, 1)
		e, s, _ := holdEngine(t, 0, m)
		if staged {
			drive(e, 1)
		}
		before := len(m.staged)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := e.Reconcile(t.Context()); err == nil || len(m.staged) != before || len(m.statuses) != 0 {
			t.Fatalf("advanced without holds: staged=%v statuses=%v err=%v", m.staged, m.statuses, err)
		}
	}
}

func TestContractPreviewRunNow(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	e.cfg.BatchLinger = time.Hour
	s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
	drive(e, 1)
	c := hold.Command{ID: "one", Action: "run_now", Scope: "queue", Reason: "ready", Window: s.Window(q).ID}
	if _, err := s.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	m.prs[1].Head.Sha = "new"
	m.prs[1].Mergeable = new(bool)
	m.addPR(3)
	v, err := s.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	out := v.(map[string]any)
	rows := out["prs"].([]Explanation)
	if fmt.Sprint(out["batch"]) != "[2]" || len(m.staged) != 0 || out["merge_authorized"] != false ||
		len(rows) != 3 || rows[0].Mergeable == nil || *rows[0].Mergeable || rows[1].Mergeable != nil {
		t.Fatalf("preview included a later head or staged work: %v", v)
	}
	drive(e, 1)
	if fmt.Sprint(m.staged) != "[[2]]" {
		t.Fatal("preview consumed the request")
	}
}

func TestRecoverInterruptedProbe(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	e.fc = infraForge{m}
	s.InfraThreshold, s.Cooldown = 2, time.Minute
	now := time.Now()
	for _, branch := range []string{"one", "two"} {
		if _, err := s.Budget(q, "signal", branch, "infrastructure_error", now); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := s.Budget(q, "signal", "old", "", now.Add(time.Minute)); !ok || err != nil {
		t.Fatalf("initial probe: %v %v", ok, err)
	}
	e.now = func() time.Time { return now.Add(3 * time.Minute) }
	if err := e.refreshHolds(t.Context()); err != nil {
		t.Fatal(err)
	}
	m.runStatus = "running"
	if ok, err := e.reserveProbe(t.Context(), "next", nil, nil); ok || err != nil {
		t.Fatalf("duplicated running probe: %v %v", ok, err)
	}
	m.runStatus = "cancelled"
	if ok, err := e.reserveProbe(t.Context(), "next", nil, nil); !ok || err != nil {
		t.Fatalf("could not replace stopped probe: %v %v", ok, err)
	}
}

func TestInfraRetryNeedsDistinctGroups(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.fc = infraForge{m}
	s.InfraThreshold, s.Cooldown = 2, time.Minute
	m.runStatus = "infrastructure_error"
	now := time.Now()
	e.now = func() time.Time { return now }
	for range 4 {
		drive(e, 1)
		now = now.Add(2 * time.Minute)
	}
	st, err := s.Read(q)
	if err != nil || len(m.staged) < 2 || st.Outage == nil || !st.Outage.Until.IsZero() {
		t.Fatal(m.staged, st.Outage, err)
	}
}

func TestDependencyWaitDoesNotHideCycle(t *testing.T) {
	m := newMock(-1, 1, 2, 3, 4)
	m.prs[1].Body = "Depends-On: #2, #3"
	m.prs[2].Body = "Depends-On: #4"
	m.prs[3].Body = "Depends-On: #1"
	why, err := dependencyBlocker(t.Context(), m, "o", "r", *m.prs[1])
	if err != nil || !strings.Contains(why, "cycle") {
		t.Fatal(why, err)
	}
}

func TestInfrastructureRetryPreservesQueueOrder(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, _ := holdEngine(t, 0, m)
	e.fc = infraForge{m}
	s.InfraThreshold, s.Cooldown = 2, time.Minute
	e.enqueue([]int{1}, []int{2})
	m.runStatus = "infrastructure_error"
	drive(e, 2)
	m.runStatus = "success"
	drive(e, 2)
	if fmt.Sprint(m.staged) != "[[1]]" {
		t.Fatal("staged later group before its predecessor", m.staged)
	}
}

func TestTimeoutRestartWaitsForBusyStage(t *testing.T) {
	m := newMock(-1, 1)
	m.runStatus = "running"
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", GateTimeout: time.Minute, Checkpoint: &memoryCheckpointStore{}}, m, m)
	drive(e, 1)
	restarted := New(e.cfg, m, m)
	drive(restarted, 2)
	if len(m.staged) != 1 {
		t.Fatal("restart duplicated a running stage", m.staged)
	}
	m.runStatus = "success"
	drive(restarted, 1)
	if len(m.staged) != 2 {
		t.Fatal("restart failed to revalidate", m.staged)
	}
}
