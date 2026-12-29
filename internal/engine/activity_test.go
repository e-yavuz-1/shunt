package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
	"github.com/rbtr/shunt/internal/metrics"
)

func TestActivityExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMock(-1)
		c := metrics.New()
		e := New(Config{Owner: "o", Repo: "r", Base: "main", Metrics: c}, m, m)
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(e.cfg.LeaseTTL)
		if got := c.StatusSnapshot().Queues[0].Activity; got != "unknown" {
			t.Fatalf("expired activity = %q", got)
		}
	})
}

func TestQueueActivity(t *testing.T) {
	c := metrics.New()
	m := newMock(-1)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", Metrics: c}, m, m)
	check := func(want string) {
		t.Helper()
		data, err := json.Marshal(c.StatusSnapshot())
		var result struct{ Queues []struct{ Activity string } }
		if err != nil || json.Unmarshal(data, &result) != nil || len(result.Queues) != 1 || result.Queues[0].Activity != want {
			t.Errorf("want %s, got %s", want, data)
		}
	}
	c.ObserveQueue(e.metricLabels(), 0, false)
	check("unknown")
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	check("idle")
	e.holds.Drain = &hold.Event{}
	e.observeQueue()
	check("held")
	e.active = []*activeBatch{{releasedPR: 1, phase: "waiting_merge"}}
	e.observeQueue()
	check("active")
	e.active, e.holds.Drain = nil, nil
	e.lingerSince = time.Now()
	e.observeQueue()
	check("active")
	e.lingerSince = time.Time{}
	e.pending = [][]int{{2}}
	e.observeQueue()
	check("active")
	e.pending = nil
	e.observeQueueResult(errors.New("read failed"))
	check("unknown")
	e.observeQueue()
	e.leaseLost()
	check("unknown")
	e.observeQueue()
	check("unknown")
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	check("idle")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_ = e.Reconcile(ctx)
	check("unknown")
}

func TestActivityBetweenBatches(t *testing.T) {
	for _, comments := range []bool{false, true} {
		for _, conflict := range []bool{false, true} {
			c := metrics.New()
			m := newMock(-1, 1, 2)
			e := New(Config{Base: "main", StatusCtx: "queue", Metrics: c, MaxBatch: 1, QueueComments: comments}, m, m)
			if conflict {
				m.conflictPR, m.conflictFirst = 1, true
				drive(t, e, 1)
			} else {
				drive(t, e, 3)
			}
			if !m.automerge[2] || !m.prs[1].Merged && !m.bounced[1] {
				t.Fatalf("expected only PR 2 to remain eligible: %v", m.staged)
			}
			if got := c.StatusSnapshot().Queues[0].Activity; got == "idle" {
				t.Errorf("comments=%t conflict=%t: reported idle with PR 2 waiting", comments, conflict)
			}
		}
	}
}

func TestActivityWithOutstandingRelease(t *testing.T) {
	for _, shared := range []bool{false, true} {
		c := metrics.New()
		m := newMock(-1, 1)
		m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"queue"}}
		e := New(Config{Base: "main", StatusCtx: "queue", Metrics: c, QueueComments: shared}, m, m)
		e.cfg.Policy.builtInForge = true
		head := m.prs[1].Head.Sha
		m.prStatuses[head] = []forge.CommitStatus{{Context: "queue", Status: "success", Description: landingSuccessDescription,
			TargetURL: "https://forge.example/commit/old-stage"}}
		if shared {
			m.addPR(2)
			m.prs[2].Base.Ref, m.prs[2].Head.Sha = "other", head
		}
		drive(t, e, 1)
		if got := c.StatusSnapshot().Queues[0].Activity; got != "unknown" || len(m.staged) != 0 || len(m.statuses) != 0 {
			t.Errorf("shared=%t: activity=%s staged=%v statuses=%v", shared, got, m.staged, m.statuses)
		}
		m.prs[1].Merged, m.prs[1].State = true, "closed"
		drive(t, e, 1)
		if got := c.StatusSnapshot().Queues[0].Activity; got != "idle" {
			t.Errorf("activity after merge = %s", got)
		}
	}
}

func TestQueueCommentDuringMergeRecovery(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.failNativeMerge = 1
	e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", QueueComments: true}, m, m)
	drive(t, e, 2)
	if !strings.Contains(e.queueComments[1], "released to forge") || strings.Contains(e.queueComments[2], "released to forge") {
		t.Errorf("expected only the first PR released: %v", e.queueComments)
	}
	e.now = func() time.Time { return time.Now().Add(2 * nativeMergeTimeout) }
	m.failStatusState, m.failStatusCount = "error", 1
	if err := e.Reconcile(t.Context()); err == nil || m.failStatusCount != 0 {
		t.Fatalf("expected interrupted timeout recovery: %v", err)
	}
	if !strings.Contains(e.queueComments[1], "recovering from merge timeout") || strings.Contains(e.queueComments[2], "recovering") {
		t.Errorf("misleading recovery status: %v", e.queueComments)
	}
	drive(t, e, 1)
	if !strings.Contains(e.queueComments[1], "retrying after forge merge recovery") {
		t.Errorf("expected requeue after recovery: %v", e.queueComments)
	}
}
