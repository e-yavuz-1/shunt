package engine

import (
	"context"
	"reflect"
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

func (a *activeBatch) members() map[int]string {
	heads := make(map[int]string, len(a.prs))
	for _, pr := range a.prs {
		heads[pr.Number] = pr.Head.Sha
	}
	return heads
}

func (e *Engine) restoreDrain(ctx context.Context) error {
	s := e.cfg.Holds
	if s == nil || s.Shared() {
		return nil
	}
	state, err := s.WithContext(ctx).ReadOwned(e.holdQueue())
	if err != nil || state.Drain == nil && len(state.Manual) == 0 {
		return err
	}
	e.readyHeads = make(map[int]string)
	for _, group := range state.Admitted {
		var nums []int
		for _, head := range group {
			if head.PR <= 0 || head.SHA == "" {
				return hold.ErrInvalid
			}
			nums = append(nums, head.PR)
			e.readyHeads[head.PR] = head.SHA
		}
		e.enqueue(nums)
	}
	return nil
}

// Local controls can run without a checkpoint store. Keep only group
// membership there, never a previous gate result or merge authorization.
func (e *Engine) saveDrain(ctx context.Context) error {
	s := e.cfg.Holds
	if s == nil || s.Shared() {
		return nil
	}
	var groups [][]hold.AdmittedHead
	for _, nums := range e.pending {
		var group []hold.AdmittedHead
		for _, n := range nums {
			if sha := e.readyHeads[n]; sha != "" {
				group = append(group, hold.AdmittedHead{PR: n, SHA: sha})
			}
		}
		if len(group) > 0 {
			groups = append(groups, group)
		}
	}
	for _, a := range e.active {
		var group []hold.AdmittedHead
		for _, pr := range a.prs {
			group = append(group, hold.AdmittedHead{PR: pr.Number, SHA: pr.Head.Sha})
		}
		groups = append(groups, group)
	}
	if reflect.DeepEqual(e.holds.Admitted, groups) {
		return nil
	}
	if err := s.WithContext(ctx).SaveAdmitted(e.holdQueue(), groups); err != nil {
		return err
	}
	e.holds.Admitted = groups
	return nil
}

func (e *Engine) publishBatches() {
	batches := make(map[string]hold.Batch)
	for branch := range e.orphanChecks {
		batches[branch] = hold.Batch{}
	}
	// A checkpoint can identify the commit even after the branch and
	// workflow history disappear. Keep that identity for resolve_stage.
	for _, a := range e.recovering {
		batches[a.StagingBranch] = hold.Batch{SHA: a.StagingSHA}
	}
	for _, a := range e.active {
		if a.retryBranch != "" && a.retryBranch != a.stagingBranch {
			batches[a.retryBranch] = hold.Batch{}
		}
		if a.releasedPR != 0 {
			continue
		}
		batch := hold.Batch{Members: a.members()}
		if a.outcome == "" && strings.HasPrefix(a.stagingBranch, e.cfg.StagingBranch+"-") {
			batch.SHA = a.stagingSHA
		}
		batches[a.stagingBranch] = batch
	}
	e.cfg.Holds.Publish(e.holdQueue(), batches)
	if reports := e.cfg.Reports; reports != nil {
		key, store, queue := e.metricLabels(), e.cfg.Holds, e.holdQueue()
		limit := e.cfg.MaxBatch
		e.cfg.Holds.SetReport(e.holdQueue(), func(ctx context.Context, preview bool) (any, error) {
			rows, err := reports.Explain(ctx, key)
			if err != nil || !preview {
				return rows, err
			}
			batch := []int{}
			heads := make(map[int]string)
			lingering, pending := false, false
			for _, row := range rows {
				if !row.candidate {
					continue
				}
				if row.Code == "unknown" {
					batch = []int{}
					break
				}
				if row.Code == "pending" || row.Code == "ready" || row.Code == "linger" || row.Code == "waiting" {
					batch = append(batch, row.PR)
					heads[row.PR] = row.SHA
					lingering = lingering || row.Code == "linger"
					pending = pending || row.Code == "pending"
				}
			}
			if lingering && len(batch) > 0 {
				state, err := store.WithContext(ctx).Read(queue)
				if err != nil {
					return nil, err
				}
				for _, req := range state.Pending {
					if req.Action == "run_now" {
						// Like runNow, retain normal admission if the request no longer applies.
						if selected, _ := windowSelection(ctx, store, queue, req, batch, heads, true); len(selected) > 0 {
							batch = selected
						}
						break
					}
				}
			}
			if !pending {
				batch = limitBatch(batch, limit)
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
		refresh := false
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
			refresh = refresh || result == "completed" || result == "cancelled"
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
		if refresh {
			state, err = s.ReadOwned(q)
			if err != nil {
				return err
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
	// Fresh admission must not inherit an earlier manual start.
	if len(e.holds.Manual) > 0 {
		if err := e.cfg.Holds.WithContext(ctx).SaveAdmitted(e.holdQueue(), nil); err != nil {
			return nil, false, err
		}
		e.holds.Manual = nil
	}
	for _, request := range e.holds.Pending {
		if request.Action != "run_now" {
			continue
		}
		s, q := e.cfg.Holds.WithContext(ctx), e.holdQueue()
		lingering := !e.lingerSince.IsZero() && e.now().Before(e.lingerSince.Add(e.cfg.BatchLinger))
		selected, result := windowSelection(ctx, s, q, request, prs, e.readyHeads, lingering)
		request.Result = result
		request.Members = nil
		if !s.BisectRunNow && len(selected) > 0 {
			request.Members = make(map[int]string)
			for _, n := range limitBatch(selected, e.cfg.MaxBatch) {
				request.Members[n] = e.readyHeads[n]
			}
		}
		if err := s.Finish(request); err != nil {
			return nil, false, err
		}
		s.SetWindow(q, nil)
		if len(selected) > 0 {
			e.holds.Manual = request.Members
			return selected, true, nil
		}
	}
	return prs, false, nil
}

// Check the complete staging input, including any speculative prefix.
func (e *Engine) heldInput(ctx context.Context, refs []gitops.MergedRef, admitting bool) (bool, error) {
	if store := e.cfg.Holds; store != nil {
		state, err := store.WithContext(ctx).ReadOwned(e.holdQueue())
		if err != nil {
			return false, err
		}
		if admitting && state.Drain != nil {
			return true, nil
		}
		for _, ref := range refs {
			if state.Drain != nil && e.readyHeads[ref.PR] != ref.HeadSHA || cancelling(state, ref.PR, ref.HeadSHA) || state.Match(ref.PR, ref.HeadSHA).Held {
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
	if len(e.holds.Manual) > 0 && (outcome == "failure" || outcome == "error") {
		for _, pr := range a.prs {
			if e.holds.Manual[pr.Number] != pr.Head.Sha {
				return false, nil
			}
		}
		h, err := e.cfg.Holds.WithContext(ctx).HoldRunNow(e.holdQueue(), a.stagingBranch, a.members())
		if err == nil {
			e.holds.Holds = append(e.holds.Holds, h)
		}
		return err == nil, err
	}
	if e.cfg.Holds == nil || outcome != "failure" || len(a.prs) != 1 {
		return false, nil
	}
	pr := a.prs[0]
	return e.cfg.Holds.WithContext(ctx).Failure(e.holdQueue(), pr.Number, pr.Head.Sha, a.stagingBranch)
}

func windowSelection(ctx context.Context, s *hold.Store, q hold.Queue, request hold.Event, prs []int, heads map[int]string, lingering bool) ([]int, string) {
	result := "expired"
	var selected []int
	if request.Window == s.Window(q).ID && lingering && len(prs) > 0 {
		result = "forbidden"
		if s.Allowed != nil && s.Allowed(ctx, q, request.Actor) {
			result = "expired"
			for _, pr := range prs {
				if sha := heads[pr]; sha != "" && request.Members[pr] == sha {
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
		return forge.ErrIneligibleRun
	}
	for _, other := range e.active {
		if other != a && (other.stagingBranch == a.stagingBranch || other.stagingSHA == a.stagingSHA) {
			return forge.ErrIneligibleRun
		}
	}
	client, ok := e.fc.(*forge.Client)
	if !ok {
		return forge.ErrIneligibleRun
	}
	// After an interrupted POST, confirmation owns the next check. A
	// restart requeues the batch and keeps the durable per-head guard.
	resolved := false
	if a.cleanupID != "" {
		last, err := s.WithContext(ctx).Lookup(e.holdQueue(), "system:cleanup", a.cleanupID)
		if err != nil {
			return err
		}
		if last.Stage == a.stagingBranch && last.StagingSHA == a.stagingSHA {
			switch last.Result {
			case "resolved":
				resolved = true
			case "cancelled", "completed":
			default:
				return forge.ErrIneligibleRun
			}
		}
	}
	members := a.members()
	var intent hold.Event
	record := func(id int64) error {
		var err error
		intent, err = s.WithContext(ctx).TrackCleanup(e.holdQueue(), a.stagingBranch, a.stagingSHA, id, members, e.holds.Holds...)
		if err == hold.ErrConflict {
			return forge.ErrIneligibleRun
		}
		if err == nil {
			a.cleanupID = intent.ID
		}
		return err
	}
	finish := func(err error) error {
		intent.Result = "sent"
		if err != nil {
			intent.Result = "unconfirmed"
		}
		return s.Finish(intent)
	}
	err := client.CancelStaleRuns(ctx, c.Owner, c.Repo, a.stagingBranch, a.stagingSHA, c.BotUser, c.StaleWorkflows, record, finish)
	if resolved && err == forge.ErrNoStagingRuns {
		return nil
	}
	return err
}

func cancelling(state hold.State, n int, sha string) bool {
	for _, p := range state.Pending {
		if p.Run != 0 && (p.Action == "cancel_auto" && len(p.Members) == 0 || p.Members[n] == sha || p.PR == n && p.SHA == sha) {
			return true
		}
	}
	return false
}
