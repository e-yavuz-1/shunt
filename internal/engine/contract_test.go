package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"testing/synctest"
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
	cfg.QueueLabels = &QueueLabels{Queued: []string{"waiting", "shared"}, Testing: []string{"testing", "shared"}, Merged: []string{"done", "release"}}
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

func TestNativeMergeCompletesAfterLabelRecovery(t *testing.T) {
	for _, queued := range []bool{false, true} {
		t.Run(fmt.Sprintf("queued=%t", queued), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := &labelMock{newMock(-1, 1), make(chan string, 8)}
				cfg := Config{
					Owner: "example", Repo: "project", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
					Checkpoint:  &memoryCheckpointStore{},
					QueueLabels: &QueueLabels{Merged: []string{"done"}},
				}
				if queued {
					cfg.QueueLabels.Queued = []string{"waiting"}
				}
				first := New(cfg, m, m)
				drive(first, 2)
				first.StopLabels()
				synctest.Wait()
				m.updates = make(chan string, 8)
				e := New(cfg, m, m)
				defer e.StopLabels()
				drive(e, 1)
				synctest.Wait()
				if e.labels.receipts()[1] != "head-1" {
					t.Fatal("lost release before native merge completed")
				}
				for len(m.updates) > 0 {
					if got := <-m.updates; got == "1 head-1 [done]" {
						t.Fatal("labeled open PR as merged")
					}
				}
				m.advanceNative()
				time.Sleep(time.Minute)
				drive(e, 1)
				synctest.Wait()
				m.expect(t, "1 head-1 [done]")
			})
		})
	}
}

func TestOpenMergeReceiptExpiresWithoutPolling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &labelMock{newMock(-1, 1), make(chan string, 1)}
		reads := 0
		m.beforeGetPR = func(int) { reads++ }
		e := New(Config{Base: "main", QueueLabels: &QueueLabels{Merged: []string{"done"}}}, m, m)
		defer e.StopLabels()
		e.labels.restored = map[int]string{1: "head-1"}
		for range 3 {
			e.syncLabels()
			synctest.Wait()
		}
		if reads != 1 {
			t.Fatalf("got %d immediate reads, want one", reads)
		}
		time.Sleep(nativeMergeTimeout)
		e.syncLabels()
		synctest.Wait()
		if reads != 2 || len(e.labels.receipts()) != 0 || len(m.updates) != 0 {
			t.Fatalf("open release did not expire cleanly: reads=%d, receipts=%v, updates=%d", reads, e.labels.receipts(), len(m.updates))
		}
	})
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

func TestRestartRetriesUnacknowledgedMergedLabels(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string)}
	cfg := Config{
		Owner: "example", Repo: "project", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		Checkpoint:  &memoryCheckpointStore{},
		QueueLabels: &QueueLabels{Merged: []string{"done"}},
	}
	e := New(cfg, m, m)
	drive(e, 2)
	m.advanceNative()
	drive(e, 1)
	// The unbuffered write cannot finish before shutdown. The active
	// batch has already left the queue and cannot prove the merge again.
	e.StopLabels()
	restarted := &labelMock{m.mock, make(chan string, 1)}
	resumed := New(cfg, restarted, restarted)
	defer resumed.StopLabels()
	drive(resumed, 1)
	restarted.expect(t, "1 head-1 [done]")
}

func TestContractRestartClearsUnscheduledLabels(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string, 1)}
	m.automerge[1] = false
	m.scheduleLive[1] = false
	if err := json.Unmarshal([]byte(`{"labels":[{"name":"waiting"}]}`), m.prs[1]); err != nil {
		t.Fatal(err)
	}
	e := New(Config{Base: "main", QueueLabels: &QueueLabels{Queued: []string{"waiting"}}}, m, m)
	defer e.StopLabels()
	drive(e, 1)
	m.expect(t, "1 head-1 []")
}

func TestRescanKeepsPendingLabelRemoval(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string, 1)}
	if err := json.Unmarshal([]byte(`{"labels":[{"name":"waiting"}]}`), m.prs[1]); err != nil {
		t.Fatal(err)
	}
	e := New(Config{Base: "main", QueueLabels: &QueueLabels{Queued: []string{"waiting"}}}, m, m)
	defer e.StopLabels()
	m.automerge[1], m.scheduleLive[1] = false, false
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	e.labels.current[1] = labelTarget{sha: "head-1"}
	e.labels.active[1] = cancel
	drive(e, 1)
	if ctx.Err() != nil || len(e.labels.pending) != 0 {
		t.Fatal("restarted an in-flight label removal")
	}
}
