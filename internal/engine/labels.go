package engine

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

type QueueLabels struct {
	Queued, Testing, Merged []string
}

type labelAPI interface {
	GetPR(context.Context, string, string, int) (forge.PullRequest, error)
	SyncPRLabels(context.Context, string, string, string, int, string, bool, []string, []string) error
}

type labelTarget struct {
	sha   string
	state string
}

type labelQueue struct {
	ctx     context.Context
	stop    context.CancelFunc
	client  labelAPI
	managed []string

	mu       sync.Mutex
	deadline time.Time
	restored map[int]string
	expiry   time.Time
	lastRead time.Time
	waiting  map[int]string
	landed   map[int]string
	current  map[int]labelTarget
	pending  map[int]labelTarget
	active   map[int]context.CancelFunc
	failed   map[int]bool
	nextScan time.Time
	scanning bool
	revision uint64
}

func newLabelQueue(labels *QueueLabels, fc ForgeAPI) *labelQueue {
	client, ok := fc.(labelAPI)
	if !ok || labels == nil || len(labels.Queued)+len(labels.Testing)+len(labels.Merged) == 0 {
		return nil
	}
	if c, ok := fc.(*forge.Client); ok {
		client = c.BackgroundClient()
	}
	ctx, stop := context.WithCancel(context.Background())
	return &labelQueue{
		ctx: ctx, stop: stop, client: client,
		managed: slices.Concat(labels.Queued, labels.Testing, labels.Merged),
		landed:  make(map[int]string), current: make(map[int]labelTarget),
		pending: make(map[int]labelTarget), failed: make(map[int]bool),
		active: make(map[int]context.CancelFunc),
	}
}

func (e *Engine) StopLabels() {
	if e.labels != nil {
		e.labels.stop()
	}
}

func (q *labelQueue) confirm(n int, sha string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.revision++
	delete(q.restored, n)
	q.landed[n] = sha
	delete(q.waiting, n)
}

func (q *labelQueue) receipts() map[int]string {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	receipts := maps.Clone(q.landed)
	maps.Copy(receipts, q.restored)
	return receipts
}

func (q *labelQueue) admitted(heads map[int]string, prs []forge.PullRequest, now time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.revision++
	q.track(heads, prs)
	if !now.Before(q.nextScan) {
		q.nextScan = now.Add(30 * time.Second)
		for n := range heads {
			if q.active[n] == nil {
				delete(q.current, n)
			}
		}
	}
}

// Seed cleanup from the list response, even after a cold restart.
func (q *labelQueue) track(heads map[int]string, prs []forge.PullRequest) {
	q.waiting = maps.Clone(heads)
	for _, pr := range prs {
		n := pr.Number
		current, tracked := q.current[n]
		if tracked && (current.state != "" || current.sha == pr.Head.Sha) {
			continue
		}
		if heads[n] == "" && q.landed[n] == "" && pr.HasAnyLabel(q.managed) {
			q.current[n] = labelTarget{pr.Head.Sha, "stale"}
		}
	}
}

// Reuse admission results, including PRs beyond MaxBatch. While a batch is
// active, refresh other heads in the background on existing reconcile ticks.
func (e *Engine) syncLabels() {
	q := e.labels
	q.mu.Lock()
	defer q.mu.Unlock()
	if e.durableLease {
		q.deadline = e.leaseUntil
	}
	now := e.now()
	if c, ok := q.client.(*forge.Client); ok && !q.scanning && !now.Before(q.nextScan) && len(e.cfg.QueueLabels.Queued)+len(e.cfg.QueueLabels.Testing) != 0 {
		q.scanning = true
		q.nextScan = now.Add(30 * time.Second)
		go q.discover(c, e.cfg, q.revision)
	}
	next := make(map[int]labelTarget)
	for n, sha := range q.waiting {
		if !e.holds.Match(n, sha).Held && !cancelling(e.holds, n, sha) {
			next[n] = labelTarget{sha, "queued"}
		}
	}
	for _, a := range e.active {
		if len(e.cfg.QueueLabels.Queued)+len(e.cfg.QueueLabels.Testing) == 0 {
			break
		}
		for _, pr := range a.prs {
			if q.waiting == nil || q.waiting[pr.Number] == pr.Head.Sha {
				next[pr.Number] = labelTarget{pr.Head.Sha, "testing"}
			}
		}
	}
	// Checkpoint receipts also cover releases awaiting native merge.
	// Re-staging an open head does not revoke the previous release. Keep
	// its receipt through one native merge window, using existing ticks.
	if len(q.restored) > 0 && q.expiry.IsZero() {
		q.expiry = now.Add(nativeMergeTimeout)
	}
	expired := !now.Before(q.expiry)
	recheck := q.lastRead.IsZero() || now.Sub(q.lastRead) >= 30*time.Second || expired && q.lastRead.Before(q.expiry)
	if recheck {
		q.lastRead = now
	}
	for n, sha := range q.restored {
		if target, open := next[n]; open {
			if target.sha != sha {
				delete(q.restored, n)
				continue
			}
			if !expired {
				continue
			}
			// Admission can be stale. Confirm the release before retiring it.
		}
		if recheck && q.active[n] == nil && q.current[n].state == "restore" {
			delete(q.current, n)
		}
		next[n] = labelTarget{sha, "restore"}
	}
	for n, sha := range q.landed {
		next[n] = labelTarget{sha, "merged"}
	}
	for n, old := range q.current {
		if _, ok := next[n]; !ok && old.state != "merged" {
			next[n] = labelTarget{old.sha, ""}
		}
	}
	for n, target := range next {
		if target != q.current[n] || q.failed[n] {
			if cancel := q.active[n]; cancel != nil {
				cancel()
			}
			delete(q.failed, n)
			q.pending[n] = target
		}
	}
	q.current = next
	q.dispatch(e.cfg, e.logger)
}

func (q *labelQueue) discover(c *forge.Client, cfg Config, rev uint64) {
	defer func() {
		q.mu.Lock()
		q.scanning = false
		q.mu.Unlock()
	}()
	prs, err := c.ListOpenPRs(q.ctx, cfg.Owner, cfg.Repo, cfg.Base)
	if err != nil {
		return
	}
	rule, err := c.ProtectedBranch(q.ctx, cfg.Owner, cfg.Repo, cfg.Base)
	if err != nil {
		return
	}
	gate := admissionGate{protection: rule, statusCtx: cfg.StatusCtx, rejectBouncedHeads: cfg.RejectBouncedHeads}
	heads := make(map[int]string)
	for _, pr := range prs {
		state, err := schedule(q.ctx, c, cfg.Owner, cfg.Repo, cfg.Base, pr.Number)
		if err != nil {
			return
		}
		if state.ForHead(pr.Head.Sha) {
			if cfg.Dependencies {
				why, err := dependencyBlocker(q.ctx, c, cfg.Owner, cfg.Repo, pr)
				if err != nil {
					return
				}
				if why != "" {
					continue
				}
			}
			blocked, _, err := gate.blocks(q.ctx, c, cfg.Owner, cfg.Repo, pr.Number, pr.Head.Sha)
			if err != nil {
				return
			}
			if !blocked {
				heads[pr.Number] = pr.Head.Sha
			}
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if rev == q.revision {
		q.track(heads, prs)
	}
}

// Serialize writes per PR, with at most four independent requests per queue.
// No network operation runs with the lock held.
func (q *labelQueue) dispatch(cfg Config, logger *slog.Logger) {
	if !q.deadline.IsZero() && !time.Now().Before(q.deadline) {
		return
	}
	for _, phase := range []string{"testing", "merged", "restore", "", "queued"} {
		for n, target := range q.pending {
			if len(q.active) >= 4 || q.ctx.Err() != nil {
				return
			}
			if target.state != phase || q.active[n] != nil {
				continue
			}
			delete(q.pending, n)
			var ctx context.Context
			var cancel context.CancelFunc
			if q.deadline.IsZero() {
				ctx, cancel = context.WithCancel(q.ctx)
			} else {
				ctx, cancel = context.WithDeadline(q.ctx, q.deadline)
			}
			q.active[n] = cancel
			go q.apply(ctx, cfg, logger, n, target, !q.lastRead.Before(q.expiry))
		}
	}
}

func (q *labelQueue) apply(ctx context.Context, cfg Config, logger *slog.Logger, n int, target labelTarget, finalRead bool) {
	var want []string
	switch target.state {
	case "testing":
		want = cfg.QueueLabels.Testing
	case "queued":
		want = cfg.QueueLabels.Queued
	case "merged", "restore":
		want = cfg.QueueLabels.Merged
	}
	merged := target.state == "merged" || target.state == "restore"
	var err error
	write, awaiting := true, false
	if target.state == "restore" {
		var pr forge.PullRequest
		pr, err = q.client.GetPR(ctx, cfg.Owner, cfg.Repo, n)
		match := err == nil && pr.Base.Ref == cfg.Base && pr.Head.Sha == target.sha
		write = match && pr.Merged
		awaiting = match && !pr.Merged && pr.State == "open"
	}
	if write {
		err = q.client.SyncPRLabels(ctx, cfg.Owner, cfg.Repo, cfg.Base, n, target.sha, merged, q.managed, want)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if ctx.Err() == context.DeadlineExceeded {
		q.failed[n] = true
	} else if ctx.Err() == nil {
		if err != nil {
			q.failed[n] = true
			logger.Warn("label update failed", "event", "label_update_failed", "pr", n)
		} else if awaiting && !finalRead && !q.lastRead.Before(q.expiry) {
			// A read started before expiry cannot confirm the final state.
			delete(q.current, n)
		} else if merged && (!awaiting || finalRead) {
			if target.state == "restore" {
				delete(q.restored, n)
				if write {
					q.revision++
					delete(q.waiting, n)
				}
			} else {
				delete(q.landed, n)
			}
			delete(q.current, n)
		} else if target.state == "" {
			delete(q.current, n)
		}
	}
	q.active[n]()
	delete(q.active, n)
	q.dispatch(cfg, logger)
}
