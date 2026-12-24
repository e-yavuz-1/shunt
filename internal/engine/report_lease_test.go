package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
)

type reportLease struct {
	testQueueLease
	owned bool
	err   error
	reads int
}

func (l *reportLease) OwnsLease(_ context.Context, key checkpoint.QueueKey, holder string) (bool, error) {
	l.reads++
	return l.owned && key.Owner == "o" && key.Repo == "r" && key.Base == "main" && holder == "worker", l.err
}

func TestReportChecksLeaseBetweenPolls(t *testing.T) {
	lease := &reportLease{owned: true}
	reports := &Reports{TraceAttempts: 1}
	m := newMock(-1, 1)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", Reports: reports,
		Lease: lease, LeaseHolderID: "worker", LeaseTTL: 45 * time.Second}, m, m)
	key := e.metricLabels()
	start := time.Now()
	e.publishReport()
	if lease.reads != 0 {
		t.Fatal("publishing a report queried the lease")
	}
	raw, _ := reports.queues.Load(key)
	v := raw.(view)
	if !v.expires.IsZero() && v.expires.Before(start.Add(30*time.Second)) {
		t.Error("report expires before a 30s poll with a 45s lease")
	}
	if _, err := reports.Explain(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if _, err := reports.History(t.Context(), key, HistoryFilter{}); err != nil {
		t.Fatal(err)
	}
	v.report = func(context.Context, bool) (any, error) {
		lease.owned = false
		return []Explanation{}, nil
	}
	reports.queues.Store(key, v)
	if _, err := reports.Explain(t.Context(), key); !errors.Is(err, ErrNoReport) {
		t.Errorf("ownership lost during explain: %v", err)
	}
	for _, failure := range []bool{false, true} {
		if failure {
			lease.owned = true
			lease.err = errors.New("unavailable")
		}
		if _, err := reports.History(t.Context(), key, HistoryFilter{}); !errors.Is(err, ErrNoReport) {
			t.Errorf("history without lease proof: %v", err)
		}
		if _, err := reports.Explain(t.Context(), key); !errors.Is(err, ErrNoReport) {
			t.Errorf("explain without lease proof: %v", err)
		}
	}
}
