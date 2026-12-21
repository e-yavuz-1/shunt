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

func (e *Engine) keepLease(parent context.Context, lease leaseRenewer) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	ttl := e.cfg.LeaseTTL
	var renewalFailed bool
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(ttl / 3):
			}
			req, stop := context.WithTimeout(ctx, ttl/4)
			ok, err := lease.RenewLease(req, e.queueKey(), e.cfg.LeaseHolderID, ttl)
			stop()
			if (err != nil || !ok) && ctx.Err() == nil {
				renewalFailed = true
				e.StopLabels()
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
			e.StopLabels()
			e.leaseHeld = false
		}
	}
}

type alwaysHeldLease struct{}

func (alwaysHeldLease) AcquireLease(context.Context, checkpoint.QueueKey, string, time.Duration) (bool, error) {
	return true, nil
}
