package engine

import (
	"context"
	"fmt"
	"testing"
	"time"
)

type labelMock struct {
	*mock
	updates chan string
}

func (m *labelMock) SyncPRLabels(ctx context.Context, owner, repo, base string, num int, sha string, merged bool, managed, want []string) error {
	select {
	case m.updates <- fmt.Sprint(num, " ", sha, " ", want):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *labelMock) expect(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-m.updates:
		if got != want {
			t.Fatalf("label update = %q, want %q", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("missing label update %q", want)
	}
}

func TestQueueLabelLifecycle(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string, 4)}
	cfg := Config{
		Owner: "example", Repo: "project", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		BatchLinger: time.Minute,
		QueueLabels: &QueueLabels{Queued: []string{"waiting"}, Testing: []string{"testing"}, Merged: []string{"done"}},
	}
	e := New(cfg, m, m)
	now := time.Now()
	e.now = func() time.Time { return now }
	drive(e, 1)
	m.expect(t, "1  [waiting]")
	now = now.Add(time.Minute)
	drive(e, 1)
	m.expect(t, "1 head-1 [testing]")
	drive(e, 1)
	m.advanceNative()
	drive(e, 1)
	m.expect(t, "1 head-1 [done]")
}

func TestMergedLabelsAfterRestart(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string, 4)}
	cfg := Config{
		Owner: "example", Repo: "project", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		Checkpoint:  &memoryCheckpointStore{},
		QueueLabels: &QueueLabels{Merged: []string{"done", "release"}},
	}
	drive(New(cfg, m, m), 2)
	if len(m.updates) != 0 {
		t.Fatal("green gate labeled the PR before merge confirmation")
	}
	m.advanceNative()
	drive(New(cfg, m, m), 1)
	m.expect(t, "1 head-1 [done release]")
}
