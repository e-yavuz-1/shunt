package engine

import (
	"testing"

	"github.com/rbtr/shunt/internal/hold"
)

func TestRestoreSplitReleaseBeforeHold(t *testing.T) {
	m := newMock(2, 1, 2)
	cfg := traceEngine(m, 4).cfg
	_, controls, _ := holdEngine(t, 0, m)
	cfg.Policy.Holds = controls
	store := cfg.Checkpoint.(*memoryCheckpointStore)
	f := &releaseForge{treeForge: treeForge{m}, store: store}
	e := New(cfg, f, m)
	for i := 0; i < 16 && f.at == nil; i++ {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if f.at == nil || len(f.at.Trees) != 1 || m.nativePending[1] == "" {
		t.Fatal("expected a released leaf")
	}
	store.saved = f.at
	if _, err := controls.Apply(e.holdQueue(), "operator", hold.Command{ID: "pause", Action: "hold", Scope: "pr", PR: 2, Reason: "inspect"}); err != nil {
		t.Fatal(err)
	}
	e = New(cfg, f, m)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	tree := e.trees[f.at.Trees[0].RunID]
	if tree == nil || len(tree.held) == 0 || tree.held[0].batch.releasedPR != 1 {
		t.Fatal("sibling hold discarded an in-flight release")
	}
}

func TestRestoreLandedBeforeStaleSuffix(t *testing.T) {
	for _, verify := range []bool{false, true} {
		m := newMock(-1, 1, 2)
		cfg := traceEngine(m, 0).cfg
		cfg.Policy.VerifyMergeTrees = verify
		cfg.QueueLabels = &QueueLabels{Merged: []string{"done"}}
		f := &labelMock{m, make(chan string, 1)}
		st := &treeStager{mock: m}
		e := New(cfg, f, st)
		drive(t, e, 2)
		e.StopLabels()
		m.advanceNative()
		if !m.prs[1].Merged {
			t.Fatal("expected a native merge")
		}
		m.prs[2].Head.Sha = "changed"
		e = New(cfg, f, st)
		defer e.StopLabels()
		if err := e.loadCheckpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(e.outbox) != 1 || e.outbox[0].t.Kind != "landed" || e.labels.landed[1] != "head-1" {
			t.Errorf("verify=%t lost merge evidence: events=%v labels=%v", verify, e.outbox, e.labels.landed)
		}
	}
}
