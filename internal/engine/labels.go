package engine

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
	"github.com/rbtr/shunt/internal/logging"
)

type labelAPI interface {
	SyncPRLabels(context.Context, string, string, string, int, string, bool, []string, []string) error
}

type labelTarget struct {
	sha     string
	merged  bool
	landing bool
	names   []string
}

type labelScan struct {
	after       int // last admitted PR for a partial scan
	prs         []forge.LabelPR
	unscheduled map[int]string
	superseded  map[int]string
	pending     map[string]string
}

type labelQueue struct {
	client  labelAPI
	managed []string
	ctx     context.Context
	stop    context.CancelFunc

	holds    hold.State
	previous map[int]labelTarget
	landed   map[int]string // confirmed heads awaiting label delivery, protected by mu

	// Owned by the reconcile loop and handed off to at most one scan.
	scan labelScan

	mu        sync.Mutex
	pending   map[int]labelTarget
	testing   []int // pending updates in native release order
	confirmed map[int]labelTarget
	failed    map[int]labelTarget
	running   bool
	nextScan  time.Time
	waiting   map[int]bool
	seen      map[int]string // open heads from the last discovery pass
	changed   map[int]bool   // PRs superseded during the current discovery scan

	// Serialize writes per PR. Only transient updates can be superseded.
	active    map[int]context.CancelFunc
	idle      *sync.Cond
	transient int
	landing   atomic.Bool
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
		client = c.BackgroundClient()
	}
	ctx, stop := context.WithCancel(context.Background())
	q := &labelQueue{
		active:    make(map[int]context.CancelFunc),
		client:    client,
		managed:   slices.Concat(labels.Queued, labels.Testing, labels.Merged),
		ctx:       ctx,
		stop:      stop,
		landed:    make(map[int]string),
		confirmed: make(map[int]labelTarget),
		pending:   make(map[int]labelTarget),
		failed:    make(map[int]labelTarget),
		waiting:   make(map[int]bool),
	}
	q.idle = sync.NewCond(&q.mu)
	return q
}

// StopLabels stops background requests when a queue is removed or loses its lease.
func (e *Engine) StopLabels() {
	if e.cfg.Policy.Holds != nil {
		e.cfg.Policy.Holds.Unpublish(e.holdQueue())
	}
	e.staleMu.Lock()
	for _, request := range e.staleRuns {
		request.cancel()
	}
	e.staleMu.Unlock()
	if e.labels != nil {
		e.labels.stop()
	}
}

// supersede drops outstanding work for a PR. The caller holds q.mu.
func (q *labelQueue) supersede(n int) {
	if q.changed != nil {
		q.changed[n] = true
	}
	delete(q.pending, n)
	delete(q.failed, n)
	if cancel := q.active[n]; cancel != nil {
		cancel()
	}
}

func (e *Engine) syncLabels() {
	q, labels := e.labels, e.cfg.QueueLabels
	next := make(map[int]labelTarget)
	var order []int
	trackOpen := len(labels.Queued)+len(labels.Testing) > 0
	if trackOpen {
		for n := range e.queueFirstSeen {
			next[n] = labelTarget{names: labels.Queued}
		}
		for _, batch := range e.pending {
			for _, n := range batch {
				next[n] = labelTarget{names: labels.Queued}
			}
		}
		// Pending entries only contain numbers. Let discovery resolve the
		// live SHA before setting queued on a potentially held target.
		for _, h := range e.holds.Holds {
			if h.Scope == "queue" {
				clear(next)
				break
			}
			delete(next, h.PR)
			for n := range h.Members {
				delete(next, n)
			}
		}
		testing := func(a *activeBatch) {
			for i, pr := range a.prs {
				if len(a.prs) > 1 {
					order = append(order, pr.Number)
				}
				next[pr.Number] = labelTarget{sha: pr.Head.Sha, names: labels.Testing, landing: i == 0 && a.outcome == "success"}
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
	if !slices.EqualFunc(q.holds.Holds, e.holds.Holds, func(a, b hold.Event) bool {
		return a.Actor == b.Actor && a.ID == b.ID
	}) {
		q.holds = e.holds
		q.nextScan = time.Time{}
	}
	for n, target := range q.failed {
		// Discovery owns waiting PRs. A retry must recheck scheduling
		// because a withdrawal does not change the head SHA.
		if !q.waiting[n] {
			q.pending[n] = target
		}
		delete(q.failed, n)
	}
	for n := range q.previous {
		if _, ok := next[n]; !ok {
			q.supersede(n)
			q.pending[n] = labelTarget{}
		}
	}
	for n, target := range next {
		delete(q.waiting, n)
		prev, ok := q.previous[n]
		if target.landing {
			q.supersede(n)
		} else if !ok || prev.landing || prev.sha != target.sha || !slices.Equal(prev.names, target.names) {
			q.supersede(n)
			q.pending[n] = target
		}
	}
	// The first PR loses its testing window as soon as landing starts.
	q.testing = order
	q.previous = next
	for n, sha := range q.landed {
		delete(q.waiting, n)
		q.supersede(n)
		q.confirmed[n] = labelTarget{sha: sha, merged: true, names: labels.Merged}
	}
	// Coalesce bursts of reconciles without delaying known PR transitions.
	now := e.now()
	busy := len(q.waiting) > 0 || len(next) > 0
	scan := trackOpen && (q.nextScan.IsZero() || busy && !now.Before(q.nextScan))
	if scan {
		q.scan.after = 0
	} else if q.scan.after > 0 {
		scan = true
	}
	if scan && q.running {
		q.nextScan = time.Time{}
	}
	if !q.running && (len(q.pending)+len(q.confirmed) > 0 || scan) {
		if scan && q.scan.after == 0 {
			q.nextScan = now.Add(30 * time.Second)
		}
		q.running = true
		if scan && len(labels.Queued) > 0 {
			q.scan.superseded = maps.Clone(e.supersededHeads)
			q.scan.pending = maps.Clone(e.pendingRejections)
		}
		go q.run(e.cfg, e.logger, scan, q.scan)
	}
	q.scan = labelScan{}
}

// Coalesce updates per PR. Never hold the lock during a forge request.
// Retry tracked failures on reconcile and discovered ones on the next scan.
func (q *labelQueue) run(cfg Config, logger *slog.Logger, scan bool, snapshot labelScan) {
	q.mu.Lock()
	defer q.mu.Unlock()
	defer func() {
		q.changed = nil
		q.running = false
	}()
	if scan {
		q.changed = make(map[int]bool)
	}
	// Give the next PR a turn before discovery if the first write ran inline.
	if q.step(cfg, logger) && scan && len(q.testing) > 0 && len(q.active) == 0 {
		q.step(cfg, logger)
	}
	if c, ok := q.client.(*forge.Client); scan && ok && q.ctx.Err() == nil {
		q.mu.Unlock()
		err := q.discover(c, cfg, logger, snapshot)
		q.mu.Lock()
		if err != nil {
			q.nextScan = time.Time{}
			if q.ctx.Err() == nil {
				logger.Warn("queue label scan failed", "event", "label_scan_failed", "error", logging.Error(err))
			}
		}
	}
	for {
		if q.ctx.Err() == nil && len(q.pending)+len(q.confirmed) > 0 && q.step(cfg, logger) {
			continue
		}
		if len(q.active) == 0 {
			return
		}
		q.idle.Wait()
	}
}

// Overlap at most four testing writes with discovery. The shared forge
// limiter still governs every request.
func (q *labelQueue) step(cfg Config, logger *slog.Logger) bool {
	if len(q.active) >= 4 {
		return false
	}
	work := q.pending
	if len(work) == 0 || len(q.confirmed) > 0 && q.transient >= 3 && len(q.testing) == 0 {
		work = q.confirmed
		q.transient = 0
	} else {
		q.transient++
		for len(q.testing) > 0 {
			n := q.testing[0]
			q.testing = q.testing[1:]
			if target, ok := work[n]; ok && q.active[n] == nil {
				delete(work, n)
				c, ok := q.client.(*forge.Client)
				q.apply(cfg, logger, n, target, !ok || c.LabelCapacity())
				return true
			}
		}
	}
	for n, target := range work {
		if q.active[n] == nil {
			delete(work, n)
			q.apply(cfg, logger, n, target, false)
			return true
		}
	}
	return false
}

func (q *labelQueue) apply(cfg Config, logger *slog.Logger, n int, target labelTarget, async bool) {
	if q.changed != nil {
		q.changed[n] = true
	}
	ctx := q.ctx
	if ctx.Err() != nil {
		return
	}
	if !target.merged {
		if len(target.names) > 0 {
			ctx = forge.WithTransientLabel(ctx, &q.landing)
		}
		ctx, q.active[n] = context.WithCancel(ctx)
	}
	if async {
		go func() {
			q.send(ctx, cfg, logger, n, target)
			q.idle.Signal()
			q.mu.Unlock()
		}()
		return
	}
	q.mu.Unlock()
	q.send(ctx, cfg, logger, n, target)
}

// send returns with q.mu held so the dispatcher can select the next PR.
func (q *labelQueue) send(ctx context.Context, cfg Config, logger *slog.Logger, n int, target labelTarget) {
	err := q.client.SyncPRLabels(ctx, cfg.Owner, cfg.Repo, cfg.Base, n, target.sha, target.merged, q.managed, target.names)
	if err != nil && ctx.Err() == nil {
		logger.Warn("PR label update failed", "event", "label_update_failed", "pr", n, "error", logging.Error(err))
	}
	q.mu.Lock()
	if cancel := q.active[n]; cancel != nil {
		superseded := ctx.Err() != nil
		cancel()
		delete(q.active, n)
		if superseded {
			return
		}
	}
	if target.merged && q.landed[n] == target.sha {
		// A concurrent reconcile may have queued the same head again.
		delete(q.confirmed, n)
		if err == nil {
			delete(q.landed, n)
		}
	}
	if _, newer := q.pending[n]; !newer && err != nil {
		q.failed[n] = target
	}
}

// The caller holds q.mu while checking for work that takes priority over discovery.
func (q *labelQueue) hasUpdate(n int) bool {
	_, pending := q.pending[n]
	_, landed := q.landed[n]
	_, failed := q.failed[n]
	return pending || landed || failed || q.changed[n] || q.active[n] != nil
}

// A busy queue may not run admission again until the active batch finishes.
// Check the other open PRs against the same policy without changing admission.
func (q *labelQueue) discover(c *forge.Client, cfg Config, logger *slog.Logger, snapshot labelScan) error {
	ctx := forge.WithTransientLabel(q.ctx, &q.landing)
	prs := snapshot.prs
	if prs == nil {
		if cfg.Policy.guardHeads() {
			ctx = forge.WithHeadCheck(ctx, 0, "")
		}
		var err error
		prs, err = c.OpenLabelPRs(ctx, cfg.Owner, cfg.Repo)
		if err != nil {
			return err
		}
	}
	// A status belongs to the commit across all target branches.
	var heads map[string]int
	if cfg.Policy.guardHeads() {
		heads = make(map[string]int, len(prs))
		for _, pr := range prs {
			heads[pr.Head.Sha]++
		}
	}
	var gate *admissionGate
	var scanErr error
	open := make(map[int]string)
	checked := false
	for _, pr := range prs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n := pr.Number
		if pr.Base.Ref != cfg.Base || pr.Merged || pr.State != "open" {
			continue
		}
		open[n] = pr.Head.Sha
		shared := heads[pr.Head.Sha] > 1
		if !shared && snapshot.after > 0 && snapshot.superseded[n] != pr.Head.Sha && snapshot.pending[pr.Head.Sha] == "" &&
			(n <= snapshot.after || q.seen[n] == pr.Head.Sha) {
			continue
		}
		q.mu.Lock()
		held := q.holds.Match(n, pr.Head.Sha).Held
		target, tracked := q.previous[n]
		// Number-only entries are queued. Keep active testing labels intact.
		if shared && target.sha == "" {
			target.names = nil
		}
		pending := q.hasUpdate(n)
		// Reuse the list response to detect drift. SyncPRLabels reads the
		// current head and labels again before making any change.
		if tracked && !pending && !target.landing && (target.sha == "" || target.sha == pr.Head.Sha) &&
			pr.NeedsLabels(q.managed, target.names) {
			target.sha = pr.Head.Sha
			q.apply(cfg, logger, n, target, false)
		}
		q.mu.Unlock()
		if tracked || pending {
			continue
		}
		var want []string
		// Never use a negative admission result to remove a label. A new
		// head or an existing managed label needs fresh evidence.
		skipped := pr.Head.Sha != "" && snapshot.unscheduled[n] == pr.Head.Sha && !pr.NeedsLabels(q.managed, nil)
		if len(cfg.QueueLabels.Queued) > 0 && !skipped && !held && !shared {
			// Interleave tracked updates with discovery so neither backlog blocks the other.
			if checked {
				q.mu.Lock()
				for q.step(cfg, logger) && len(q.testing) > 0 && len(q.active) > 0 {
					// Fill spare testing slots before the next timeline read.
				}
				q.mu.Unlock()
			}
			checked = true
			state, err := c.ScheduleForBase(ctx, cfg.Owner, cfg.Repo, cfg.Base, n)
			if err != nil {
				scanErr = err
				continue
			}
			if state.ForHead(pr.Head.Sha) {
				if gate == nil {
					rule, err := c.ProtectedBranch(ctx, cfg.Owner, cfg.Repo, cfg.Base)
					if err != nil {
						return err
					}
					gate = &admissionGate{
						policy: cfg.Policy, protection: rule, statusCtx: cfg.StatusCtx, logger: slog.New(slog.DiscardHandler),
						superseded: snapshot.superseded, pending: snapshot.pending, stateless: cfg.Checkpoint == nil,
					}
				}
				blocked, _, err := gate.blocks(ctx, c, cfg.Owner, cfg.Repo, pr.PullRequest)
				if err != nil {
					scanErr = err
					continue
				}
				if !blocked {
					want = cfg.QueueLabels.Queued
				}
			}
		}
		q.mu.Lock()
		if _, tracked := q.previous[n]; !tracked && !q.hasUpdate(n) && held == q.holds.Match(n, pr.Head.Sha).Held {
			if len(want) > 0 {
				q.waiting[n] = true
			} else {
				delete(q.waiting, n)
			}
			if pr.NeedsLabels(q.managed, want) {
				q.apply(cfg, logger, n, labelTarget{sha: pr.Head.Sha, names: want}, false)
			}
		}
		q.mu.Unlock()
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.seen = open
	for n := range q.waiting {
		if _, ok := open[n]; !ok {
			q.pending[n] = labelTarget{}
			delete(q.waiting, n)
		}
	}
	return scanErr
}
