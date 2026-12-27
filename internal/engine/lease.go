package engine

import (
	"context"
	"errors"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
)

// QueueLease atomically acquires or renews exclusive ownership of one queue.
// Implementations that coordinate multiple replicas must use a durable store.
type QueueLease interface {
	AcquireLease(ctx context.Context, key checkpoint.QueueKey, holderID string, ttl time.Duration) (bool, error)
}

// A holder renewal must never insert a row or take over another holder's
// lease. Holder IDs must be unique to the lifetime of each replica.
type holderRenewer interface {
	RenewLeaseIfHolder(context.Context, checkpoint.QueueKey, string, time.Duration) (bool, error)
}

type alwaysHeldLease struct{}

func (alwaysHeldLease) AcquireLease(context.Context, checkpoint.QueueKey, string, time.Duration) (bool, error) {
	return true, nil
}

// A scan can span many rate-limited requests. Renew between PRs, while the
// previous work window is still valid. Individual operations stay bounded.
type leaseWindow struct {
	parent context.Context
	work   context.Context
	cancel context.CancelFunc
}

func (e *Engine) openPRs(ctx context.Context, base string) ([]forge.PullRequest, error) {
	if e.window != nil {
		ctx = forge.WithScanWindow(ctx, e.renewWindow)
	}
	return e.fc.ListOpenPRs(ctx, e.cfg.Owner, e.cfg.Repo, base)
}

func (e *Engine) currentWindow(ctx context.Context) context.Context {
	if e.window != nil {
		return e.window.work
	}
	return ctx
}

func (e *Engine) renewWindow(ctx context.Context) (context.Context, error) {
	w := e.window
	if w == nil {
		return ctx, ctx.Err()
	}
	until, _ := w.work.Deadline()
	if time.Until(until) > e.cfg.LeaseTTL/4 || w.work.Err() != nil {
		return w.work, w.work.Err()
	}
	if parent, ok := w.parent.Deadline(); ok && !parent.After(until) {
		return w.work, w.work.Err()
	}
	next, cancel := context.WithTimeout(w.parent, e.cfg.LeaseTTL/2)
	leaseUntil := e.now().Add(e.cfg.LeaseTTL)
	held, err := e.cfg.Lease.AcquireLease(w.work, e.queueKey(), e.cfg.LeaseHolderID, e.cfg.LeaseTTL)
	if err != nil || !held || w.work.Err() != nil || !time.Now().Before(until) {
		e.leaseHeld = false
		w.cancel()
		cancel()
		if err == nil {
			err = errors.New("queue lease renewal lost ownership or exceeded its deadline")
		}
		return w.work, err
	}
	e.leaseUntil = leaseUntil
	w.cancel()
	w.work, w.cancel = next, cancel
	return next, nil
}
