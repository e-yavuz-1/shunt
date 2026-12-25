package engine

import (
	"fmt"
	"testing"
)

func TestCheckpointRestoresActiveBeforeLaterPending(t *testing.T) {
	m := newMock(-1, 1, 2, 3, 4)
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "mq/main/staging", Checkpoint: &memoryCheckpointStore{}}
	e := New(cfg, m, m)
	e.enqueue([]int{1}, []int{2}, []int{3, 4})
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Restart with [1] active and [2], [3 4] still waiting for the only slot.
	restored := New(cfg, m, m)
	if err := restored.loadCheckpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(restored.queueFirstSeen) != 0 {
		t.Fatal("restoring a checkpoint reported new arrivals before admission")
	}
	drive(restored, 12)
	if got := fmt.Sprint(m.merged); got != "[1 2 3 4]" {
		t.Fatalf("merged after restart = %s, staged = %v", got, m.staged)
	}
}
