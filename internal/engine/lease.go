package engine

import (
	"context"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
)

// QueueLease atomically acquires or renews exclusive ownership of one queue.
// Implementations that coordinate multiple replicas must use a durable store.
type QueueLease interface {
	AcquireLease(ctx context.Context, key checkpoint.QueueKey, holderID string, ttl time.Duration) (bool, error)
}

// Renewal must never acquire a missing or expired lease.
type leaseRenewer interface {
	RenewLease(context.Context, checkpoint.QueueKey, string, time.Duration) (bool, error)
}

// RenewWhileIdle bridges the gap between daemon polls. Call the returned
// function before reconciling or retiring this engine.
func (e *Engine) RenewWhileIdle(ctx context.Context) func() {
	if lease, ok := e.cfg.Lease.(leaseRenewer); ok && e.leaseHeld {
		_, stop := e.keepLease(ctx, lease, true)
		return stop
	}
	return func() {}
}

func (e *Engine) leaseLost() {
	e.StopLabels()
	labels := e.metricLabels()
	if e.cfg.Reports != nil {
		e.cfg.Reports.Forget(labels)
	}
	if c := e.cfg.Metrics; c != nil {
		c.ObserveBlockers(labels, "", false, false, true, "unknown")
		c.ObserveQueueStatus(labels, nil, nil, time.Time{}, nil)
		c.ObserveQueueAge(labels, 0)
	}
}

func (e *Engine) keepLease(parent context.Context, lease leaseRenewer, idle bool) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	ttl := e.cfg.LeaseTTL
	var renewalFailed bool
	go func() {
		defer close(done)
		// A stalled fleet pass must eventually let another worker take over.
		var limit <-chan time.Time
		if idle {
			limit = time.After(3 * ttl)
		}
		delay := ttl / 3
		for {
			select {
			case <-ctx.Done():
				return
			case <-limit:
				renewalFailed = true
				e.leaseLost()
				cancel()
				return
			case <-time.After(delay):
			}
			req, stop := context.WithTimeout(ctx, ttl/4)
			ok, err := lease.RenewLease(req, e.queueKey(), e.cfg.LeaseHolderID, ttl)
			stop()
			// One idle retry fits inside the TTL even with two request timeouts.
			if idle && err != nil && delay == ttl/3 {
				delay = ttl / 12
				continue
			}
			delay = ttl / 3
			if (err != nil || !ok) && ctx.Err() == nil {
				renewalFailed = true
				e.leaseLost()
				cancel()
				return
			}
		}
	}()
	return ctx, func() {
		lost := ctx.Err() != nil
		cancel()
		<-done
		if lost || renewalFailed {
			e.leaseLost()
			e.leaseHeld = false
		}
	}
}

type alwaysHeldLease struct{}

func (alwaysHeldLease) AcquireLease(context.Context, checkpoint.QueueKey, string, time.Duration) (bool, error) {
	return true, nil
}
