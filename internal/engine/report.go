package engine

import (
	"context"
	"log/slog"
	"maps"
	"sort"
)

type explanation struct {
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
	view := &Engine{cfg: e.cfg, fc: e.fc, pendingRejections: maps.Clone(e.pendingRejections), lingerSince: e.lingerSince}
	order := make(map[int]int)
	active := make(map[int]string)
	for _, a := range e.active {
		for _, p := range a.prs {
			order[p.Number] = len(order) + 1
			active[p.Number] = p.Head.Sha
		}
	}
	for _, batch := range e.pending {
		for _, n := range batch {
			order[n] = len(order) + 1
		}
	}
	e.cfg.Policy.Holds.SetReport(e.holdQueue(), func(ctx context.Context) (any, error) {
		return view.explain(ctx, order, active)
	})
}

func (e *Engine) explain(ctx context.Context, order map[int]int, active map[int]string) ([]explanation, error) {
	q := e.holdQueue()
	state, err := e.cfg.Policy.Holds.WithContext(ctx).ReadOwned(q)
	if err != nil {
		return nil, err
	}
	prs, err := e.fc.ListOpenPRs(ctx, q.Owner, q.Repo, q.Base)
	if err != nil {
		return nil, err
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
	position := 0
	for _, p := range prs {
		if p.Base.Ref != q.Base || p.Merged || p.State != "open" {
			continue
		}
		n, sha := p.Number, p.Head.Sha
		row := explanation{PR: n, SHA: sha, Code: "unknown", Next: "Retry after refreshing forge evidence"}
		switch {
		case sha == "":
		case state.Match(n, sha).Held:
			row.Code, row.Next = "held", "Wait for release of the hold"
		default:
			status, err := e.schedule(ctx, n)
			if err != nil {
				break
			}
			if !status.ForHead(sha) {
				row.Code, row.Next = "unscheduled", "Schedule the current head with an authorized account"
				break
			}
			blocked, reason, err := gate.blocks(ctx, e.fc, q.Owner, q.Repo, n, sha)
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
		rows = append(rows, row)
	}
	return rows, ctx.Err()
}
