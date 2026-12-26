package engine

import (
	"fmt"
	"testing"
	"time"
)

func TestExhaustedGateYieldsToNewWork(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.runStatusSet = true
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", StatusCtx: "queue", MaxBatch: 2, Checkpoint: &memoryCheckpointStore{}}
	now := time.Now()
	e := New(cfg, m, m)
	e.now = func() time.Time { return now }
	for range 8 {
		drive(t, e, 1)
		now = now.Add(2 * time.Hour)
	}
	if len(e.active) != 1 || e.active[0].phase != "gate_exhausted" {
		t.Fatal("expected an exhausted batch")
	}
	m.addPR(3)
	m.runStatusSet = false
	m.gateOracle = func(batch []int) string {
		if len(batch) == 1 && batch[0] == 3 {
			return "success"
		}
		return ""
	}
	for range 6 {
		e = New(cfg, m, m)
		e.now = func() time.Time { return now }
		drive(t, e, 1)
	}
	if fmt.Sprint(m.merged) != "[3]" || len(m.staged) != 2+missingGateMaxRetries || len(m.bounced) != 0 {
		t.Fatalf("after restart: merged=%v staged=%v bounced=%v", m.merged, m.staged, m.bounced)
	}
}

func TestExhaustedGateRerunWithWaitingSibling(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.runStatusSet = true
	e := New(Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue", BisectFanout: 2}, m, m)
	now := time.Now()
	e.now = func() time.Time { return now }
	tree := &bisectionTree{results: map[string]string{}, gateSHAs: map[string]string{}}
	e.trees["run"] = tree
	e.enqueue([]int{1}, []int{2})
	e.markLineage("run", "r", e.pending...)
	for range 8 {
		drive(t, e, 1)
		now = now.Add(2 * time.Hour)
	}
	if len(e.active) != 2 || e.active[0].phase != "gate_exhausted" || e.active[1].outcome != "" {
		t.Fatal("expected an exhausted first child and a waiting sibling")
	}
	// The later child needs the earlier result before it can retry.
	m.runStatusSet = false
	m.gateOracle = func(batch []int) string {
		if len(batch) == 1 && batch[0] == 1 {
			return "success"
		}
		return ""
	}
	drive(t, e, 3)
	if len(tree.accepted) != 1 || tree.accepted[0].Number != 1 || len(m.merged) != 0 {
		t.Fatalf("rerun did not advance the prefix: accepted=%v merged=%v", numbersOf(tree.accepted), m.merged)
	}
	m.runStatus = "success"
	drive(t, e, 10)
	if fmt.Sprint(m.merged) != "[1 2]" || len(m.bounced) != 0 {
		t.Fatalf("merged=%v bounced=%v", m.merged, m.bounced)
	}
}

func TestTreeConflictWaitsForAcceptedPrefix(t *testing.T) {
	m := newMock(3, 1, 2, 3, 4)
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", StatusCtx: "queue", Checkpoint: &memoryCheckpointStore{}}
	e := New(cfg, m, m)
	drive(t, e, 2)
	// The conflict appears while isolating the failing root.
	m.conflictPR = 3
	restarted := false
	for range 30 {
		drive(t, e, 1)
		for _, tree := range e.trees {
			if !restarted && len(tree.held) > 1 && tree.held[1].outcome == "conflict" {
				e = New(cfg, m, m)
				restarted = true
			}
		}
		if m.bounced[3] && (!m.prs[1].Merged || !m.prs[2].Merged) {
			t.Fatalf("rejected PR 3 before its prefix landed: %v", m.merged)
		}
	}
	if !restarted || !m.bounced[3] || fmt.Sprint(m.merged) != "[1 2 4]" {
		t.Fatalf("merged=%v bounced=%v staged=%v", m.merged, m.bounced, m.staged)
	}
}
