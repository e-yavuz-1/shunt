package engine

import (
	"context"
	"strings"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/hold"
	"github.com/rbtr/shunt/internal/logging"
)

func (e *Engine) holdQueue() hold.Queue {
	return hold.Queue{Owner: e.cfg.Owner, Repo: e.cfg.Repo, Base: e.cfg.Base}
}

func (e *Engine) publishBatches() {
	batches := make(map[string]hold.Batch)
	for _, a := range e.active {
		if a.releasedPR != 0 {
			continue
		}
		members := make(map[int]string)
		for _, pr := range a.prs {
			members[pr.Number] = pr.Head.Sha
		}
		batch := hold.Batch{Members: members}
		if a.outcome == "" && strings.HasPrefix(a.stagingBranch, e.cfg.StagingBranch+"-") {
			batch.SHA = a.stagingSHA
		}
		batches[a.stagingBranch] = batch
	}
	e.cfg.Holds.Publish(e.holdQueue(), batches)
	if reports := e.cfg.Reports; reports != nil {
		key := e.metricLabels()
		e.cfg.Holds.SetReport(e.holdQueue(), func(ctx context.Context, preview bool) (any, error) {
			rows, err := reports.Explain(ctx, key)
			if err != nil || !preview {
				return rows, err
			}
			batch := []int{}
			for _, row := range rows {
				if row.Code == "cancelling" || row.Code == "unknown" {
					batch = []int{}
					break
				}
				if row.Code == "ready" || row.Code == "linger" {
					batch = append(batch, row.PR)
				}
			}
			return map[string]any{"batch": batch, "prs": rows, "conflicts": "unknown until staging", "merge_authorized": false}, nil
		})
	}
}

func (e *Engine) refreshHolds(ctx context.Context) error {
	s, q := e.cfg.Holds.WithContext(ctx), e.holdQueue()
	state, err := s.ReadOwned(q)
	if err != nil {
		return err
	}
	if client, ok := e.fc.(interface {
		CancellationResult(context.Context, string, string, string, string, int64) (string, error)
	}); ok {
		for _, pending := range state.Pending {
			if pending.Action == "run_now" || e.now().Before(pending.CheckAfter) || e.now().Sub(pending.At) < 30*time.Second {
				continue
			}
			result, err := client.CancellationResult(ctx, q.Owner, q.Repo, pending.Stage, pending.StagingSHA, pending.Run)
			if err != nil {
				result = "unknown"
			}
			if result == "active" && e.now().Sub(pending.At) >= 10*time.Minute {
				result = "failed"
			}
			pending.Result = result
			if saveErr := s.Finish(pending); saveErr != nil {
				return saveErr
			}
			if (result == "cancelled" || result == "completed") && e.cfg.Metrics != nil {
				e.cfg.Metrics.ObserveCost(e.metricLabels(), "cancellation", e.now().Sub(pending.At))
			}
			if err != nil {
				e.logger.Warn("cancellation reconciliation failed", "event", "cancel_check_failed", "error", logging.Error(err))
			}
		}
	}
	if r := state.Release; r != nil {
		status, ok, err := e.fc.LatestCommitStatus(ctx, q.Owner, q.Repo, r.SHA, e.cfg.StatusCtx)
		if err != nil {
			return err
		}
		confirmed := ok && status.Status == "success" && status.Description == landingSuccessDescription && !status.CreatedAt.Before(r.At)
		if !confirmed && e.now().Before(r.At.Add(nativeMergeTimeout)) {
			return hold.ErrConflict
		}
		if err := s.EndRelease(q, *r); err != nil {
			return err
		}
		state.Release = nil
	}
	if state.Drain != nil {
		s.SetWindow(q, nil)
		e.lingerSince = time.Time{}
	}
	if len(state.Holds) > 0 || s.Retention > 0 || s.Replay != nil {
		now := e.now()
		heads := make(map[int]string)
		for _, h := range state.Holds {
			if _, seen := heads[h.PR]; seen || !h.OnPush || (!h.Until.IsZero() && !now.Before(h.Until)) {
				continue
			}
			pr, err := e.fc.GetPR(ctx, q.Owner, q.Repo, h.PR)
			if err != nil {
				// An unknown head cannot lift a hold. Still process deadlines.
				heads[h.PR] = ""
				if ctx.Err() != nil {
					break
				}
				e.logger.Warn("could not refresh held PR", "event", "hold_refresh_failed", "pr", h.PR, "error", logging.Error(err))
				continue
			}
			heads[h.PR] = pr.Head.Sha
		}
		state, err = s.RefreshState(q, state, e.now(), heads)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	e.holds = state
	return err
}

// Consume the request before staging. A crash may lose the acceleration,
// but a later batch can never inherit it.
func (e *Engine) runNow(ctx context.Context, prs []int) ([]int, bool, error) {
	for _, request := range e.holds.Pending {
		if request.Action != "run_now" {
			continue
		}
		s, q := e.cfg.Holds.WithContext(ctx), e.holdQueue()
		selected, result := e.windowSelection(ctx, request, prs)
		request.Result = result
		if err := s.Finish(request); err != nil {
			return nil, false, err
		}
		s.SetWindow(q, nil)
		if len(selected) > 0 {
			return selected, true, nil
		}
	}
	return prs, false, nil
}

// Check the complete staging input, including any speculative prefix.
func (e *Engine) heldInput(ctx context.Context, refs []gitops.MergedRef) (bool, error) {
	if store := e.cfg.Holds; store != nil {
		state, err := store.WithContext(ctx).ReadOwned(e.holdQueue())
		if err != nil {
			return false, err
		}
		for _, ref := range refs {
			if cancelling(state, ref.PR, ref.HeadSHA) || state.Match(ref.PR, ref.HeadSHA).Held {
				return true, nil
			}
		}
	}
	return false, nil
}

func (e *Engine) heldBatch(a *activeBatch) hold.Decision {
	var result hold.Decision
	for _, pr := range a.prs {
		if d := e.holds.Match(pr.Number, pr.Head.Sha); d.Held {
			result.Held = true
			result.Cancel = result.Cancel || d.Cancel
		}
	}
	return result
}

func (e *Engine) quarantine(ctx context.Context, a *activeBatch, outcome string) (bool, error) {
	if e.cfg.Holds == nil || outcome != "failure" || len(a.prs) != 1 {
		return false, nil
	}
	pr := a.prs[0]
	return e.cfg.Holds.WithContext(ctx).Failure(e.holdQueue(), pr.Number, pr.Head.Sha, a.stagingBranch)
}

func (e *Engine) windowSelection(ctx context.Context, request hold.Event, prs []int) ([]int, string) {
	s, q := e.cfg.Holds, e.holdQueue()
	result := "expired"
	var selected []int
	if request.Window == s.Window(q).ID && !e.lingerSince.IsZero() && len(prs) > 0 {
		result = "forbidden"
		if s.Allowed != nil && s.Allowed(ctx, q, request.Actor) {
			result = "expired"
			for _, pr := range prs {
				if sha := e.readyHeads[pr]; sha != "" && request.Members[pr] == sha {
					selected = append(selected, pr)
				}
			}
			if len(selected) > 0 {
				result = "linger_ended"
			}
		}
	}
	return selected, result
}
func (e *Engine) cancelUnused(ctx context.Context, a *activeBatch) error {
	s, c := e.cfg.Holds, e.cfg
	if s == nil || c.StaleWorkflows == "" || a.outcome != "" || !strings.HasPrefix(a.stagingBranch, c.StagingBranch+"-") {
		return nil
	}
	for _, other := range e.active {
		if other != a && (other.stagingBranch == a.stagingBranch || other.stagingSHA == a.stagingSHA) {
			return nil
		}
	}
	client, ok := e.fc.(*forge.Client)
	if !ok {
		return nil
	}
	members := make(map[int]string)
	for _, pr := range a.prs {
		members[pr.Number] = pr.Head.Sha
	}
	return client.CancelStaleRuns(ctx, c.Owner, c.Repo, a.stagingBranch, a.stagingSHA, c.BotUser, c.StaleWorkflows, func(id int64) error {
		return s.WithContext(ctx).TrackCleanup(e.holdQueue(), a.stagingBranch, a.stagingSHA, id, members)
	})
}

func cancelling(state hold.State, n int, sha string) bool {
	for _, p := range state.Pending {
		if p.Run != 0 && (p.Action == "cancel_auto" && len(p.Members) == 0 || p.Members[n] == sha || p.PR == n && p.SHA == sha) {
			return true
		}
	}
	return false
}
