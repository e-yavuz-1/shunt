package engine

import (
	"reflect"
	"strings"
	"testing"
)

func TestTreeHoldRestoresReadOnlyHistory(t *testing.T) {
	m := newMock(-1, 1, 2)
	st := &treeStager{mock: m, mode: "different"}
	store := &memoryCheckpointStore{}
	cfg := Config{Owner: "org", Repo: "app", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		Reports: &Reports{TraceAttempts: 8}, Checkpoint: store, Policy: Policy{VerifyMergeTrees: true}}
	e := New(cfg, m, st)
	drive(t, e, 3)
	key := e.metricLabels()
	before, err := cfg.Reports.History(t.Context(), key, HistoryFilter{PR: 1})
	if err != nil || len(before.Attempts) != 1 || !strings.Contains(e.treeHold, "merge_tree_mismatch") {
		t.Fatalf("expected a recorded mismatch: history=%+v hold=%q err=%v", before, e.treeHold, err)
	}

	saved := store.saved
	m.prs[2].Head.Sha = "changed"
	cfg.Reports = &Reports{TraceAttempts: 8}
	restarted := New(cfg, m, st)
	drive(t, restarted, 2)
	after, err := cfg.Reports.History(t.Context(), key, HistoryFilter{PR: 1})
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("history changed across restart: before=%+v after=%+v err=%v", before, after, err)
	}
	if restarted.treeHold != e.treeHold || len(restarted.active)+len(restarted.pending) != 0 ||
		store.saved != saved || len(m.staged) != 1 || len(m.merged) != 1 {
		t.Fatal("reading held history restored stale work or replaced the checkpoint")
	}
}
