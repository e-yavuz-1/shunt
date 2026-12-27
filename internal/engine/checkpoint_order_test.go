package engine

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/rbtr/shunt/internal/checkpoint/bolt"
)

func TestCheckpointRestoresActiveBeforeLaterPending(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	store, err := bolt.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	m := newMock(-1, 1, 2, 3, 4)
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "mq/main/staging", Checkpoint: store}
	e := New(cfg, m, m)
	e.enqueue([]int{1}, []int{2}, []int{3, 4})
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Restart with [1] active and [2], [3 4] still waiting for the only slot.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = bolt.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	saved, found, err := store.LoadQueue(t.Context(), e.queueKey())
	if err != nil || !found || len(saved.Active) != 1 || fmt.Sprint(saved.Pending) != "[[2] [3 4]]" {
		t.Fatalf("checkpoint after reopen: %+v, found=%v err=%v", saved, found, err)
	}
	cfg.Checkpoint = store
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
	if _, found, err := store.LoadQueue(t.Context(), restored.queueKey()); err != nil || found {
		t.Fatalf("idle checkpoint: found=%v err=%v", found, err)
	}
}
