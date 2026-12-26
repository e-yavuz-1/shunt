package engine

import (
	"context"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

// A bisection root has one held success and one node still under test. The open
// node exhausts its retries. Keep its ref available for a manual rerun
// without bouncing the node or repeatedly restaging the failing root.
func TestMissingGatePauseDoesNotStrandRoot(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.runStatusSet = true
	m.runStatus = "" // no gate result for anything: the missing-gate condition
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "mq/main/staging"}, m, m)

	clock := time.Now()
	e.now = func() time.Time { return clock }
	e.checkpointLoaded = true

	runID := "run-liveness"
	e.rootAnchor = map[string]string{runID: "anchor-main"} // matches mock BranchHead

	held := &activeBatch{
		prs:           []forge.PullRequest{*m.prs[1]},
		stagingBranch: "mq/main/staging-run-liveness-r0",
		stagingSHA:    "sha-held",
		runID:         runID,
		lineagePath:   "r0",
		outcome:       "success",
	}
	open := &activeBatch{
		prs:                []forge.PullRequest{*m.prs[2]},
		stagingBranch:      "mq/main/staging-run-liveness-r1",
		stagingSHA:         "sha-open",
		runID:              runID,
		lineagePath:        "r1",
		phase:              "waiting_gate",
		phaseSince:         clock,
		missingGateRetries: missingGateMaxRetries,
	}
	e.trees[runID] = &bisectionTree{
		accepted: []forge.PullRequest{*m.prs[1]},
		results:  map[string]string{},
		gateSHAs: map[string]string{},
		held:     []heldLeaf{{batch: held, outcome: "success"}},
	}
	e.active = []*activeBatch{open}
	clock = clock.Add(2 * time.Hour)

	for i := 0; i < 40; i++ {
		if _, err := e.checkActive(context.Background()); err != nil {
			t.Fatalf("checkActive: %v", err)
		}
		m.advanceNative()
		clock = clock.Add(10 * time.Minute)
	}

	if len(e.active) != 1 || e.active[0].phase != "gate_exhausted" || len(e.pending) != 0 || len(m.merged) > 0 {
		t.Fatalf("lost the exhausted node: active=%v pending=%v merged=%v", e.active, e.pending, m.merged)
	}
	// Infra failure must not be published as a PR rejection.
	if m.bounced[1] || m.bounced[2] {
		t.Fatalf("no PR should be bounced for a missing gate, bounced=%v", m.bounced)
	}
	m.runStatus = "success"
	for range 10 {
		if _, err := e.checkActive(t.Context()); err != nil {
			t.Fatal(err)
		}
		m.advanceNative()
	}
	if len(e.trees) != 0 || len(m.merged) != 2 || len(m.staged) != 0 {
		t.Fatalf("manual rerun failed to release the root: trees=%v merged=%v staged=%v", e.trees, m.merged, m.staged)
	}
}

// Same shape, but the open node's PR head changes mid-test. Regression: the
// head-change requeue used to detach the node from its tree under a fresh run
// id, stranding the root and its held prefix. Now
// invalidateRootsOnCandidateChange sees the active node's PR and re-roots (or
// tears down) the whole tree — nothing is left waiting.
func TestActiveNodeHeadChangeReRootsInsteadOfStranding(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.runStatusSet = true
	m.runStatus = ""
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "mq/main/staging"}, m, m)
	clock := time.Now()
	e.now = func() time.Time { return clock }
	e.checkpointLoaded = true

	runID := "run-liveness2"
	e.rootAnchor = map[string]string{runID: "anchor-main"}
	held := &activeBatch{
		prs: []forge.PullRequest{*m.prs[1]}, stagingBranch: "b-r0", stagingSHA: "s0",
		runID: runID, lineagePath: "r0", outcome: "success",
	}
	open := &activeBatch{
		prs: []forge.PullRequest{*m.prs[2]}, stagingBranch: "b-r1", stagingSHA: "s1",
		runID: runID, lineagePath: "r1", phase: "waiting_gate", phaseSince: clock,
	}
	e.trees[runID] = &bisectionTree{
		accepted: []forge.PullRequest{*m.prs[1]},
		results:  map[string]string{}, held: []heldLeaf{{batch: held, outcome: "success"}},
	}
	e.active = []*activeBatch{open}

	m.prs[2].Head.Sha = "head-2-v2" // someone pushes to PR #2

	for i := 0; i < 30; i++ {
		if _, err := e.checkActive(context.Background()); err != nil {
			t.Fatalf("checkActive: %v", err)
		}
		clock = clock.Add(30 * time.Minute)
	}
	if _, ok := e.trees[runID]; ok {
		t.Fatalf("root %s survived a mid-test head change on an active node", runID)
	}
	// Both candidates are re-queued as a fresh root; nothing is stranded.
	if got := len(e.pending); got == 0 && len(e.active) == 0 {
		t.Fatalf("candidates were dropped, not re-queued: pending=%v active=%d", e.pending, len(e.active))
	}
}

// treeHasUnresolvedNode is the finalization gate; make sure it counts both
// staged and pending nodes and nothing else.
func TestTreeHasUnresolvedNode(t *testing.T) {
	e := New(Config{Owner: "o", Repo: "r", Base: "main"}, newMock(-1), nil)
	e.trees["R"] = &bisectionTree{results: map[string]string{}}
	if e.treeHasUnresolvedNode("R") {
		t.Fatal("empty tree should be ready")
	}
	e.active = []*activeBatch{{prs: []forge.PullRequest{{Number: 1}}, runID: "R"}}
	if !e.treeHasUnresolvedNode("R") {
		t.Fatal("an active node makes the tree unresolved")
	}
	e.active = nil
	e.pending = [][]int{{2}}
	e.lineageRunID = map[int]string{2: "R"}
	if !e.treeHasUnresolvedNode("R") {
		t.Fatal("a pending node with matching lineage makes the tree unresolved")
	}
	e.lineageRunID[2] = "OTHER"
	if e.treeHasUnresolvedNode("R") {
		t.Fatal("a pending node for a different root must not count")
	}
}

func TestSpeculativeConflictWaitsForEarlierGate(t *testing.T) {
	m := newMock(1, 1, 2)
	m.conflictPR, m.runStatus = 2, "running"
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "stage", BisectFanout: 2}, m, m)
	e.trees["run"] = &bisectionTree{results: map[string]string{}, gateSHAs: map[string]string{}}
	e.enqueue([]int{1}, []int{2})
	e.markLineage("run", "r", e.pending...)
	drive(t, e, 3)
	if !m.automerge[2] || len(m.staged) != 2 || len(e.pending) != 1 {
		t.Fatalf("pending %v, staged %v, bounced %v", e.pending, m.staged, m.bounced)
	}
	m.runStatus = ""
	drive(t, e, 12)
	if !m.bounced[1] || !m.prs[2].Merged {
		t.Fatalf("merged %v, bounced %v", m.merged, m.bounced)
	}
}

func TestBisectionPollChecksHeadsBeforeAndAfterGate(t *testing.T) {
	const size = 32
	m := newMock(1)
	for n := 1; n <= 2*size; n++ {
		m.addPR(n)
	}
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "stage"}, m, m)
	drive(t, e, 3) // fail the root and stage the left half
	if len(e.active) != 1 || len(e.active[0].prs) != size {
		t.Fatal("expected one active half")
	}
	m.runStatus = "running"
	lists := m.listCalls
	reads := 0
	m.beforeGetPR = func(int) { reads++ }
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if reads != size || m.listCalls != lists+1 {
		t.Fatalf("expected a root sweep and one batch check, got %d individual reads and %d lists", reads, m.listCalls-lists)
	}
	m.beforeRunStatus = func(string) { m.prs[1].Head.Sha = "updated" }
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(e.trees) != 0 {
		t.Fatal("missed a push during the gate read")
	}
}

func TestRestagingSameNodeUsesFreshRef(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StagingBranch: "stage"}, m, m)
	first := e.stagingBranchFor("run", "r1")
	restarted := New(e.cfg, m, m)
	restarted.stagingSeq = e.snapshot().StagingSequence
	if got := restarted.stagingBranchFor("run", "r1"); got == first {
		t.Fatalf("reused staging branch %q", got)
	}
}
