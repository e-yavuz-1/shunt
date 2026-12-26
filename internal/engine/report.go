package engine

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/hold"
	"github.com/rbtr/shunt/internal/metrics"
)

type preview struct {
	Rows      []explanation `json:"pull_requests"`
	Batch     []int         `json:"candidate_batch"`
	Checks    []string      `json:"required_contexts"`
	Approvals int64         `json:"required_approvals"`
	Gate      string        `json:"staging_policy"`
	Combined  string        `json:"combined_mergeability"`
}

type explanation = Explanation

type Explanation struct {
	Required []string `json:"required,omitempty"`
	Check    string   `json:"check,omitempty"`
	Status   string   `json:"status,omitempty"`

	Mergeable *bool `json:"forge_mergeable"`

	PR       int    `json:"pr"`
	SHA      string `json:"sha"`
	Eligible bool   `json:"eligible"`
	Position int    `json:"position,omitempty"`
	Code     string `json:"code"`
	Reason   string `json:"reason,omitempty"`
	Next     string `json:"next"`
}

// Reports shares immutable views between the engine and read-only clients.
type Reports struct {
	TraceAttempts int
	CompactTitles bool
	queues        sync.Map
}

type view struct {
	fc       ForgeAPI
	st       Stager
	trace    []byte
	linkBase string
	expires  time.Time
	revoked  *atomic.Bool
	owned    func(context.Context) bool
	report   func(context.Context, bool) (any, error)
}

func (v view) available(ctx context.Context) bool {
	return (v.expires.IsZero() || time.Now().Before(v.expires)) && (v.owned == nil || v.owned(ctx)) &&
		(v.revoked == nil || !v.revoked.Load())
}

var ErrNoReport = errors.New("queue report unavailable")

func (r *Reports) Forget(key metrics.Labels) {
	if r != nil {
		if raw, ok := r.queues.LoadAndDelete(key); ok {
			if revoked := raw.(view).revoked; revoked != nil {
				revoked.Store(true)
			}
		}
	}
}

func (r *Reports) Explain(ctx context.Context, key metrics.Labels) ([]Explanation, error) {
	raw, ok := r.queues.Load(key)
	if !ok {
		return nil, ErrNoReport
	}
	v := raw.(view)
	if !v.available(ctx) {
		return nil, ErrNoReport
	}
	rows, err := v.report(ctx, false)
	if err != nil {
		return nil, err
	}
	// Forge reads can outlive a lease.
	if !v.available(ctx) {
		return nil, ErrNoReport
	}
	return rows.([]Explanation), nil
}

type reportHead struct {
	sha, outcome string
	sibling      bool
	paused       bool
	exhausted    bool
}

// Publish immutable inputs only. No extra forge calls on the reconcile path.
func (e *Engine) publishReport() {
	fc := e.fc
	if c, ok := fc.(*forge.Client); ok {
		if e.reportClient == nil {
			e.reportClient = c.BackgroundClient()
		}
		fc = e.reportClient
	}
	snapshot := &Engine{treeHold: e.treeHold, cfg: e.cfg, fc: fc, now: e.now, pendingRejections: maps.Clone(e.pendingRejections), supersededHeads: maps.Clone(e.supersededHeads), lingerSince: e.lingerSince}
	e.staleMu.Lock()
	snapshot.staleRuns = maps.Clone(e.staleRuns)
	e.staleMu.Unlock()
	order := make(map[int]int)
	active := make(map[int]reportHead)
	// Mirror nextRunnable without rotating the live queue.
	first := make(map[int]bool)
	var root string
	for _, batch := range e.pending {
		if len(batch) == 0 {
			continue
		}
		id := e.lineageRunID[batch[0]]
		if e.paused(id) {
			for _, n := range batch {
				active[n] = reportHead{paused: true}
			}
		} else if len(first) == 0 {
			root = id
			for _, n := range batch {
				first[n] = true
			}
		}
	}
	for _, a := range e.active {
		paused := e.paused(a.runID)
		for _, p := range a.prs {
			order[p.Number] = len(order) + 1
			active[p.Number] = reportHead{
				sha:       p.Head.Sha,
				sibling:   e.trees[root] != nil && a.runID == root,
				paused:    paused,
				exhausted: a.phase == "gate_exhausted",
			}
		}
	}
	// A terminal leaf still belongs to its tree until ordered finalization.
	for id, tree := range e.trees {
		for _, leaf := range tree.held[tree.cursor:] {
			for _, p := range leaf.batch.prs {
				order[p.Number] = len(order) + 1
				active[p.Number] = reportHead{sha: p.Head.Sha, outcome: leaf.outcome, sibling: id == root}
			}
		}
	}
	for _, batch := range e.pending {
		for _, n := range batch {
			order[n] = len(order) + 1
		}
	}
	// A speculative sibling can occupy a slot without blocking a fresh root.
	running := len(e.active) != 0
	fresh := len(first) == 0 && !e.hasRunnableRoot() && e.runningBatches() < e.activeLimit()
	report := func(ctx context.Context, dry bool) (any, error) {
		return snapshot.explain(ctx, order, active, first, running, fresh, dry)
	}
	if store := e.cfg.Policy.Holds; store != nil {
		store.SetReport(e.holdQueue(), report)
	}
	if r := e.cfg.Reports; r != nil {
		v := view{fc: fc, st: e.st, linkBase: e.cfg.PublicURL, report: report}
		if e.traceLimit() > 0 {
			v.trace = e.history.encode()
		}
		if e.durableLease {
			ttl := e.cfg.LeaseTTL / 2
			if lease, ok := e.cfg.Lease.(interface {
				OwnsLease(context.Context, checkpoint.QueueKey, string) (bool, error)
			}); ok {
				key, holder := e.queueKey(), e.cfg.LeaseHolderID
				ttl = e.cfg.LeaseTTL
				v.owned = func(ctx context.Context) bool {
					owned, err := lease.OwnsLease(ctx, key, holder)
					return err == nil && owned
				}
			}
			v.expires = time.Now().Add(ttl)
		}
		// Reconciles replace snapshots, but only retiring the queue revokes
		// readers of earlier snapshots. A replacement gets a new lifetime.
		key := e.metricLabels()
		if previous, ok := r.queues.Load(key); ok {
			v.revoked = previous.(view).revoked
		}
		if v.revoked == nil {
			v.revoked = new(atomic.Bool)
		}
		r.queues.Store(key, v)
	}
}

func (e *Engine) explain(ctx context.Context, order map[int]int, active map[int]reportHead, first map[int]bool, running, fresh, dry bool) (any, error) {
	q := e.holdQueue()
	var state hold.State
	base := q.Base
	if e.cfg.Policy.guardHeads() {
		base = ""
		ctx = forge.WithHeadCheck(ctx, 0, "")
	}
	if store := e.cfg.Policy.Holds; store != nil {
		var err error
		state, err = store.WithContext(ctx).ReadOwned(q)
		if err != nil {
			return nil, err
		}
	}
	prs, err := e.fc.ListOpenPRs(ctx, q.Owner, q.Repo, base)
	if err != nil {
		return nil, err
	}
	var owners map[string]int
	if e.cfg.Policy.guardHeads() {
		owners = headOwners(prs)
	}
	protection, err := e.fc.ProtectedBranch(ctx, q.Owner, q.Repo, q.Base)
	if err != nil {
		return nil, err
	}
	gate := e.admissionGate(protection, slog.New(slog.DiscardHandler))
	sort.Slice(prs, func(i, j int) bool {
		a, b := order[prs[i].Number], order[prs[j].Number]
		if a != b {
			return a != 0 && (b == 0 || a < b)
		}
		return prs[i].Number < prs[j].Number
	})
	rows := make([]explanation, 0, len(prs))
	var candidates []forge.PullRequest
	uncertain := false
	o := state.Outage
	// An idle queue can probe at the deadline without reserving a slot here.
	waiting := o != nil && !o.Until.IsZero() && (running || e.now().Before(o.Until) || o.Signal != e.gatePolicy())
	position := 0
	for _, p := range prs {
		if p.Base.Ref != q.Base || p.Merged || p.State != "open" {
			continue
		}
		n, sha := p.Number, p.Head.Sha
		head := active[n]
		row := explanation{Mergeable: p.Mergeable, PR: n, SHA: sha, Code: "unknown", Next: "Retry after refreshing forge evidence"}
		switch {
		case sha == "":
		case e.treeHold != "":
			row.Code, row.Reason, row.Next = "held", e.treeHold, "Resolve merge tree verification"
		case head.sha != "" && head.sha != sha:
			row.Code, row.Next = "head_changed", "Wait for the new head to be evaluated"
		case state.Match(n, sha).Held:
			row.Code, row.Status, row.Next = "held", head.outcome, "Wait for release of the hold"
		case head.exhausted:
			row.Code, row.Next = "gate_exhausted", "Manually rerun the staging gate"
		case head.paused:
			row.Code, row.Next = "pending", "Wait for a manual rerun of the paused sibling gate"
		case head.outcome != "":
			row.Code, row.Status, row.Next = "finalizing", head.outcome, "Wait for ordered bisection results"
		case state.Manual[n] != "" && state.Manual[n] != sha:
			row.Code, row.Next = "head_changed", "Wait for the next window after the manual run"
		case owners != nil && owners[sha] != n:
			row.Code, row.Next = "shared_head", "Use a unique head commit or close the other pull request"
		default:
			status, err := e.schedule(ctx, n)
			if err != nil {
				break
			}
			if !status.ForHead(sha) {
				row.Code, row.Next = "unscheduled", "Schedule the current head with an authorized account"
				break
			}
			row.Required = gate.requiredContexts()
			gate.row = &row
			gate.stateless = e.cfg.Checkpoint == nil && head.sha == ""
			blocked, reason, err := gate.blocks(ctx, e.fc, q.Owner, q.Repo, p)
			if err != nil {
				break
			}
			if blocked {
				row.Code, row.Reason, row.Next = "blocked", reason, "Resolve the admission blocker"
				if reason == rejectedHead {
					row.Code, row.Next = "rejected", "Push a new commit"
				} else if reason == unverifiedRelease {
					row.Next = "Check the native merge. If still open, cancel auto-merge, push a new commit and schedule the new head"
				}
				break
			}
			position++
			row.Eligible, row.Position = true, position
			switch {
			case head.sha == sha:
				row.Code, row.Next = "active", "Wait for testing and merge checks"
			case waiting:
				row.Code, row.Next = "outage", "Wait for a recovery probe"
			case order[n] != 0:
				row.Code, row.Next = "pending", "Wait for staging"
			case state.Drain != nil:
				row.Code, row.Next = "draining", "Wait for resume"
			case e.cfg.MaxBatch > 0 && position > e.cfg.MaxBatch || !fresh:
				row.Code, row.Next = "waiting", "Wait for the next batch"
			case !e.lingerSince.IsZero():
				row.Code, row.Next = "linger", "Wait for the batch window to end"
			default:
				row.Code, row.Next = "ready", "Wait for admission"
			}
		}
		if row.Code == "unknown" && (first[n] || fresh && (e.cfg.MaxBatch <= 0 || position < e.cfg.MaxBatch)) {
			uncertain = true
		}
		if dry && (row.Code == "ready" || row.Code == "linger" || row.Code == "pending" && first[n]) {
			candidates = append(candidates, p)
		}
		rows = append(rows, row)
	}
	if !dry {
		return rows, ctx.Err()
	}
	out := preview{Rows: rows, Batch: []int{}, Checks: gate.requiredContexts(), Approvals: protection.RequiredApprovals,
		Gate: e.gatePolicy(), Combined: "unknown"}
	if uncertain {
		out.Batch = nil
		return out, ctx.Err()
	}
	// Like startNext, wait for holds on siblings of the first pending child.
	for n, head := range active {
		if head.sibling && state.Match(n, head.sha).Held {
			return out, ctx.Err()
		}
	}
	if fresh {
		for _, p := range state.Pending {
			if p.Action == "run_now" {
				if selected, _ := e.windowSelection(ctx, p, candidates); len(selected) > 0 {
					candidates = selected
				}
			}
		}
	}
	var refs []gitops.MergedRef
	for _, p := range candidates {
		refs = append(refs, gitops.MergedRef{PR: p.Number, ExpectedSHA: p.Head.Sha})
		out.Batch = append(out.Batch, p.Number)
	}
	if len(refs) > 0 {
		if held, err := e.heldInput(ctx, refs); err != nil {
			return nil, err
		} else if held {
			out.Batch = []int{}
		}
	}
	return out, ctx.Err()
}
