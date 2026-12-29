package engine

import (
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/metrics"
)

func TestQueueActivity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := metrics.New()
		m := newMock(-1, 1)
		lease := &holderQueueLease{}
		e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
			Metrics: c, Lease: lease, LeaseHolderID: "a"}, m, m)
		check := func(want string) {
			t.Helper()
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			checkActivity(t, c, want)
		}
		check("active")
		check("active")
		if len(e.active) != 1 || e.active[0].phase != "waiting_merge" {
			t.Fatal("expected a native merge in progress")
		}
		lease.holder = "b"
		check("unknown")
		if c.StatusSnapshot().Queues[0].ActiveBatch {
			t.Fatal("standby retained a previous owner's batch")
		}
		m.advanceNative()
		lease.holder = "a"
		check("idle")
		time.Sleep(e.cfg.LeaseTTL)
		checkActivity(t, c, "unknown")
		check("idle")
		m.listErr = forge.ErrUnavailable
		check("unknown")
	})
}

func checkActivity(t *testing.T, c *metrics.Collector, want string) {
	t.Helper()
	data, err := json.Marshal(c.StatusSnapshot())
	var s struct{ Queues []struct{ Activity string } }
	if err != nil || json.Unmarshal(data, &s) != nil || len(s.Queues) != 1 || s.Queues[0].Activity != want {
		t.Errorf("want %s, got %s", want, data)
	}
}

func TestActivityBetweenBatches(t *testing.T) {
	for _, comments := range []bool{false, true} {
		c := metrics.New()
		m := newMock(-1, 1, 2)
		e := New(Config{Base: "main", StatusCtx: "queue", Metrics: c, MaxBatch: 1, QueueComments: comments}, m, m)
		drive(e, 3)
		if !m.prs[1].Merged || m.prs[2].Merged || c.StatusSnapshot().Queues[0].Activity == "idle" {
			t.Errorf("comments=%v: staged=%v activity=%s", comments, m.staged, c.StatusSnapshot().Queues[0].Activity)
		}
	}
}

func TestActivityAfterCommentRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := metrics.New()
		m := newMock(-1, 1, 2)
		m.automerge[1], m.automerge[2] = false, false
		reads := 0
		m.beforeAutomergeState = func(int) {
			reads++
			if reads == 3 {
				time.Sleep(12 * time.Second)
			}
		}
		lease := &scanLease{}
		e := New(Config{Base: "main", StatusCtx: "queue", Metrics: c, Lease: lease, QueueComments: true}, m, m)
		if err := e.Reconcile(t.Context()); err != nil || lease.calls < 2 {
			t.Fatalf("calls=%d err=%v", lease.calls, err)
		}
		checkActivity(t, c, "idle")
	})
}

func TestActivityAfterStagingConflict(t *testing.T) {
	c := metrics.New()
	m := newMock(-1, 1, 2)
	m.conflictPR, m.conflictFirst = 1, true
	e := New(Config{Base: "main", StatusCtx: "queue", Metrics: c, MaxBatch: 1}, m, m)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !m.bounced[1] || !m.automerge[2] {
		t.Fatal("expected only the first PR to bounce")
	}
	checkActivity(t, c, "unknown")
}

func TestActivityWithOutstandingRelease(t *testing.T) {
	for _, comments := range []bool{false, true} {
		c := metrics.New()
		f := &timeoutWriter{mock: newMock(-1, 1)}
		e := New(Config{Base: "main", StatusCtx: "queue", Metrics: c, QueueComments: comments}, f, f.mock)
		f.latestStatus[1] = forge.CommitStatus{Status: "success", Context: "queue", Description: landingSuccessDescription,
			TargetURL: "https://forge.example/commit/old-stage"}
		if err := e.Reconcile(t.Context()); err != nil || len(f.staged) != 0 || len(f.statuses) != 0 {
			t.Fatalf("unexpected action on earlier release: %v %v %v", err, f.staged, f.statuses)
		}
		checkActivity(t, c, "unknown")
		f.prs[1].Merged, f.prs[1].State = true, "closed"
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		checkActivity(t, c, "idle")
	}
}

func TestActivityWithAmbiguousHead(t *testing.T) {
	c := metrics.New()
	m := newMock(-1, 1, 2)
	m.prs[2].Base.Ref = "other"
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	m.latestStatus[1] = forge.CommitStatus{Context: "queue", Status: "success", Description: landingSuccessDescription,
		TargetURL: "https://forge.example/commit/old-stage"}
	e := New(Config{Base: "main", StatusCtx: "queue", Metrics: c}, m, m)
	if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 0 {
		t.Fatalf("staged=%v err=%v", m.staged, err)
	}
	checkActivity(t, c, "unknown")
}
