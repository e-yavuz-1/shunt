package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
	"time"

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
