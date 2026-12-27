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
