package engine

import (
	"context"
	"log/slog"
	"maps"
	"sort"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
)

type preview struct {
	Rows      []explanation `json:"pull_requests"`
	Batch     []int         `json:"candidate_batch"`
	Checks    []string      `json:"required_contexts"`
	Approvals int64         `json:"required_approvals"`
	Gate      string        `json:"staging_policy"`
	Combined  string        `json:"combined_mergeability"`
}

type explanation struct {
	Mergeable *bool `json:"forge_mergeable"`

	PR       int    `json:"pr"`
	SHA      string `json:"sha"`
	Eligible bool   `json:"eligible"`
	Position int    `json:"position,omitempty"`
	Code     string `json:"code"`
	Reason   string `json:"reason,omitempty"`
	Next     string `json:"next"`
}

// Publish immutable inputs only. No extra forge calls on the reconcile path.
func (e *Engine) publishReport() {
	view := &Engine{cfg: e.cfg, fc: e.fc, now: e.now, pendingRejections: maps.Clone(e.pendingRejections), lingerSince: e.lingerSince}
	e.staleMu.Lock()
	view.staleRuns = maps.Clone(e.staleRuns)
	e.staleMu.Unlock()
	order := make(map[int]int)
	active := make(map[int]string)
	for _, a := range e.active {
		for _, p := range a.prs {
			order[p.Number] = len(order) + 1
			active[p.Number] = p.Head.Sha
		}
	}
	first := make(map[int]bool)
	for i, batch := range e.pending {
		for _, n := range batch {
			order[n] = len(order) + 1
			first[n] = i == 0
		}
	}
	e.cfg.Policy.Holds.SetReport(e.holdQueue(), func(ctx context.Context, dry bool) (any, error) {
		return view.explain(ctx, order, active, first, dry)
	})
}

func (e *Engine) explain(ctx context.Context, order map[int]int, active map[int]string, first map[int]bool, dry bool) (any, error) {
	q := e.holdQueue()
	state, err := e.cfg.Policy.Holds.WithContext(ctx).ReadOwned(q)
	if err != nil {
		return nil, err
	}
	prs, err := e.fc.ListOpenPRs(forge.WithHeadCheck(ctx, 0, ""), q.Owner, q.Repo, "")
	if err != nil {
		return nil, err
	}
	owners := headOwners(prs)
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
	position := 0
	for _, p := range prs {
		if p.Base.Ref != q.Base || p.Merged || p.State != "open" {
			continue
		}
		n, sha := p.Number, p.Head.Sha
		row := explanation{Mergeable: p.Mergeable, PR: n, SHA: sha, Code: "unknown", Next: "Retry after refreshing forge evidence"}
		switch {
		case sha == "":
		case state.Match(n, sha).Held:
			row.Code, row.Next = "held", "Wait for release of the hold"
		case owners[sha] != n:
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
			blocked, reason, err := gate.blocks(ctx, e.fc, q.Owner, q.Repo, p)
			if err != nil {
				break
			}
			if blocked {
				row.Code, row.Reason, row.Next = "blocked", reason, "Resolve the admission blocker"
				if reason == rejectedHead {
					row.Code, row.Next = "rejected", "Push a new commit"
				}
				break
			}
			position++
			row.Eligible, row.Position = true, position
			switch {
			case active[n] == sha:
				row.Code, row.Next = "active", "Wait for testing and merge checks"
			case state.Outage != nil && !state.Outage.Until.IsZero():
				row.Code, row.Next = "outage", "Wait for a recovery probe"
			case order[n] != 0:
				row.Code, row.Next = "pending", "Wait for staging"
			case state.Drain != nil:
				row.Code, row.Next = "draining", "Wait for resume"
			case e.cfg.MaxBatch > 0 && position > e.cfg.MaxBatch || len(order) != 0:
				row.Code, row.Next = "waiting", "Wait for the next batch"
			case !e.lingerSince.IsZero():
				row.Code, row.Next = "linger", "Wait for the batch window to end"
			default:
				row.Code, row.Next = "ready", "Wait for admission"
			}
		}
		if row.Code == "unknown" && (first[n] || len(order) == 0 && (e.cfg.MaxBatch <= 0 || position < e.cfg.MaxBatch)) {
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
	if len(order) == 0 {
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
