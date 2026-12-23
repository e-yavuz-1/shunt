package engine

import (
	"context"
	"encoding/json"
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

func TestContractLabels(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string, 4)}
	cfg := Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", BatchLinger: time.Minute}
	if err := json.Unmarshal([]byte(`{"QueueLabels":{"Queued":["waiting","shared"],"Testing":["testing","shared"],"Merged":["done","release"]}}`), &cfg); err != nil {
		t.Fatal(err)
	}
	e := New(cfg, m, m)
	now := time.Now()
	e.now = func() time.Time { return now }
	drive(e, 1)
	m.expect(t, "1 head-1 [waiting shared]")
	now = now.Add(time.Minute)
	drive(e, 1)
	m.expect(t, "1 head-1 [testing shared]")
	drive(e, 1)
	if len(m.updates) != 0 {
		t.Fatal("green gate alone changed labels")
	}
	m.advanceNative()
	drive(e, 1)
	m.expect(t, "1 head-1 [done release]")
}
