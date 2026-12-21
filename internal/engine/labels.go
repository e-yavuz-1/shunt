package engine

import (
	"context"
	"log/slog"
	"slices"
	"sync"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/logging"
)

type labelAPI interface {
	SyncPRLabels(context.Context, string, string, string, int, string, bool, []string, []string) error
}

type labelTarget struct {
	sha    string
	merged bool
	names  []string
}

type labelQueue struct {
	client  labelAPI
	managed []string
	ctx     context.Context
	stop    context.CancelFunc

	// Reconcile owns previous and landed. The worker only sees copied targets.
	previous map[int]labelTarget
	landed   map[int]string

	mu      sync.Mutex
	pending map[int]labelTarget
	failed  map[int]labelTarget
	running bool
}

func newLabelQueue(labels *QueueLabels, fc ForgeAPI) *labelQueue {
	if labels == nil || len(labels.Queued)+len(labels.Testing)+len(labels.Merged) == 0 {
		return nil
	}
	client, ok := fc.(labelAPI)
	if !ok {
		return nil
	}
	if c, ok := fc.(*forge.Client); ok {
		client = c.LabelClient()
	}
	ctx, stop := context.WithCancel(context.Background())
	return &labelQueue{
		client: client, managed: slices.Concat(labels.Queued, labels.Testing, labels.Merged),
		ctx: ctx, stop: stop, landed: make(map[int]string),
		pending: make(map[int]labelTarget), failed: make(map[int]labelTarget),
	}
}

// StopLabels cancels any outstanding label requests when a queue is removed.
func (e *Engine) StopLabels() {
	if e.labels != nil {
		e.labels.stop()
	}
}

func (e *Engine) syncLabels() {
	q, labels := e.labels, e.cfg.QueueLabels
	next := make(map[int]labelTarget)
	if len(labels.Queued)+len(labels.Testing) != 0 {
		for n := range e.queueFirstSeen {
			next[n] = labelTarget{names: labels.Queued}
		}
		for _, batch := range e.pending {
			for _, n := range batch {
				next[n] = labelTarget{names: labels.Queued}
			}
		}
		testing := func(a *activeBatch) {
			for _, pr := range a.prs {
				next[pr.Number] = labelTarget{sha: pr.Head.Sha, names: labels.Testing}
			}
		}
		for _, a := range e.active {
			testing(a)
		}
		for _, tree := range e.trees {
			for _, leaf := range tree.held[tree.cursor:] {
				testing(leaf.batch)
			}
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for n, target := range q.failed {
		q.pending[n] = target
		delete(q.failed, n)
	}
	for n := range q.previous {
		if _, ok := next[n]; !ok {
			q.pending[n] = labelTarget{}
		}
	}
	for n, target := range next {
		prev, ok := q.previous[n]
		if !ok || prev.sha != target.sha || !slices.Equal(prev.names, target.names) {
			q.pending[n] = target
		}
	}
	q.previous = next
	for n, sha := range q.landed {
		q.pending[n] = labelTarget{sha: sha, merged: true, names: labels.Merged}
		delete(q.landed, n)
	}
	if !q.running && len(q.pending) > 0 {
		q.running = true
		go q.run(e.cfg.Owner, e.cfg.Repo, e.cfg.Base, e.logger)
	}
}

// Coalesce updates per PR. Never hold the lock during a forge request.
// Retry failures on the next reconcile, unless a newer state superseded them.
func (q *labelQueue) run(owner, repo, base string, logger *slog.Logger) {
	q.mu.Lock()
	defer q.mu.Unlock()
	defer func() { q.running = false }()
	for len(q.pending) > 0 && q.ctx.Err() == nil {
		for n, target := range q.pending {
			delete(q.pending, n)
			q.mu.Unlock()
			err := q.client.SyncPRLabels(q.ctx, owner, repo, base, n, target.sha, target.merged, q.managed, target.names)
			if err != nil && q.ctx.Err() == nil {
				logger.Warn("PR label update failed", "event", "label_update_failed", "pr", n, "error", logging.Error(err))
			}
			q.mu.Lock()
			if _, newer := q.pending[n]; !newer && err != nil {
				q.failed[n] = target
			}
			break
		}
	}
}
