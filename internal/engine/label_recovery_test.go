package engine

import (
	"context"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/hold"
)

func TestLabelRecoveryDoesNotBlockCheckpoint(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string, 1)}
	m.getPRErrors[1] = 1
	key := checkpoint.QueueKey{Owner: "o", Repo: "r", Base: "main"}
	store := &memoryCheckpointStore{saved: &checkpoint.QueueSnapshot{Key: key, PendingMergeLabels: map[int]string{1: "head-1"}}}
	e := New(Config{Owner: "o", Repo: "r", Base: "main", Checkpoint: store, QueueLabels: &QueueLabels{Merged: []string{"done"}}}, m, m)
	defer e.StopLabels()
	if err := e.loadCheckpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !e.checkpointLoaded || e.labels.receipts()[1] != "head-1" {
		t.Fatal("lost pending label or checkpoint")
	}
}

func TestLabelRecoveryHonorsHold(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string, 1)}
	e := New(Config{Base: "main", QueueLabels: &QueueLabels{Queued: []string{"queued"}}}, m, m)
	defer e.StopLabels()
	e.holds.Holds = []hold.Event{{Command: hold.Command{Scope: "pr", PR: 1}}}
	e.labels.track(map[int]string{1: "head-1"}, nil)
	e.syncLabels()
	e.labels.mu.Lock()
	defer e.labels.mu.Unlock()
	if e.labels.current[1].state == "queued" {
		t.Fatal("background scan requeued a held PR")
	}
}

func TestLabelRecoveryWaitsForCancellation(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string, 1)}
	e := New(Config{Base: "main", QueueLabels: &QueueLabels{Queued: []string{"queued"}}}, m, m)
	defer e.StopLabels()
	e.holds.Pending = []hold.Event{{Command: hold.Command{Action: "cancel", Run: 2, PR: 1, SHA: "head-1"}}}
	e.labels.track(map[int]string{1: "head-1"}, nil)
	e.syncLabels()
	e.labels.mu.Lock()
	defer e.labels.mu.Unlock()
	if e.labels.current[1].state == "queued" {
		t.Fatal("background scan requeued a cancelling head")
	}
}

type labelDeadlineMock struct {
	*mock
	deadline chan time.Time
}

func (m *labelDeadlineMock) SyncPRLabels(ctx context.Context, _, _, _ string, _ int, _ string, _ bool, _, _ []string) error {
	deadline, _ := ctx.Deadline()
	m.deadline <- deadline
	return nil
}

func TestLabelRecoveryRespectsLease(t *testing.T) {
	m := &labelDeadlineMock{newMock(-1, 1), make(chan time.Time, 1)}
	cfg := Config{Base: "main", Lease: &testQueueLease{held: []bool{true}}, LeaseTTL: time.Minute, QueueLabels: &QueueLabels{Testing: []string{"testing"}}}
	e := New(cfg, m, m)
	defer e.StopLabels()
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case deadline := <-m.deadline:
		if deadline.IsZero() || deadline.After(time.Now().Add(cfg.LeaseTTL)) {
			t.Fatalf("label work not bounded by lease: %v", deadline)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing label update")
	}
}
