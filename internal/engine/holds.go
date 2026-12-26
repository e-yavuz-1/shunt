package engine

import (
	"context"
	"crypto/rand"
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
		if a.outcome == "" && a.runID != "" && e.ownsStagingBranch(a.stagingBranch) &&
			strings.HasPrefix(a.stagingBranch, e.cfg.StagingBranch+"-"+a.runID+"-") {
			batch.SHA = a.stagingSHA
		}
		batches[a.stagingBranch] = batch
	}
	e.cfg.Policy.Holds.Publish(e.holdQueue(), batches)
	e.publishReport()
}

func (e *Engine) refreshHolds(ctx context.Context) error {
	s, q := e.cfg.Policy.Holds.WithContext(ctx), e.holdQueue()
	e.controls = s.Changes(q)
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
			if result == "cancelled" || result == "completed" {
				e.capacityDirty = true
				if e.cfg.Metrics != nil {
					e.cfg.Metrics.ObserveCost(e.metricLabels(), "cancellation", e.now().Sub(pending.At))
				}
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
		since := r.At
		if r.StagingSHA != "" {
			// Only relax timestamp precision when the target identifies our attempt.
			ok = ok && status.TargetURL == e.commitURL(r.StagingSHA)
			since = since.Truncate(time.Second)
		}
		confirmed := ok && status.Status == "success" && status.Description == landingSuccessDescription && !status.CreatedAt.Before(since)
		if !confirmed && e.now().Before(r.At.Add(nativeMergeTimeout)) {
			return hold.ErrConflict
		}
		if err := s.EndRelease(q, *r); err != nil {
			return err
		}
		state.Release = nil
	}
	if state.Drain != nil || state.Match(0, "").Held {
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
func (e *Engine) runNow(ctx context.Context, prs []forge.PullRequest) ([]forge.PullRequest, bool, error) {
	for _, request := range e.holds.Pending {
		if request.Action != "run_now" {
			continue
		}
		s, q := e.cfg.Policy.Holds.WithContext(ctx), e.holdQueue()
		selected, result := e.windowSelection(ctx, request, prs)
		request.Result = result
		request.Members = make(map[int]string, len(selected))
		for _, pr := range selected {
			request.Members[pr.Number] = pr.Head.Sha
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
func (e *Engine) heldInput(ctx context.Context, refs []gitops.MergedRef) (bool, error) {
	if store := e.cfg.Policy.Holds; store != nil {
		e.staleMu.Lock()
		for _, req := range e.staleRuns {
			for _, ref := range refs {
				if len(req.members) == 0 || req.members[ref.PR] == ref.ExpectedSHA {
					e.staleMu.Unlock()
					return true, nil
				}
			}
		}
		e.staleMu.Unlock()
		state, err := store.WithContext(ctx).ReadOwned(e.holdQueue())
		if err != nil {
			return false, err
		}
		for _, ref := range refs {
			for _, p := range state.Pending {
				if p.Run != 0 && (p.Action == "cancel_auto" && len(p.Members) == 0 || p.Members[ref.PR] == ref.ExpectedSHA || p.PR == ref.PR && p.SHA == ref.ExpectedSHA) {
					return true, nil
				}
			}
			if state.Match(ref.PR, ref.ExpectedSHA).Held {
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

// A held PR can also be in the tested prefix of a speculative sibling.
// Only invalidate attempts in that root whose exact key contains its head.
func (e *Engine) heldAttempt(a *activeBatch) hold.Decision {
	d := e.heldBatch(a)
	if tree := e.trees[a.runID]; tree != nil {
		check := func(prs []forge.PullRequest) {
			for _, pr := range prs {
				h := e.holds.Match(pr.Number, pr.Head.Sha)
				if h.Held && strings.Contains(a.exactKey+"\x1f", "\x1f"+pr.Head.Sha+"\x1f") {
					d.Held = true
					d.Cancel = d.Cancel || h.Cancel
				}
			}
		}
		check(tree.accepted)
		for _, earlier := range e.active {
			if earlier.runID == a.runID && firstPR(earlier.prs) < firstPR(a.prs) {
				check(earlier.prs)
			}
		}
	}
	return d
}

// Retire dependent attempts before their baseline. Keep independent roots
// intact and never feed an interrupted attempt into failure bisection.
func (e *Engine) reconcileHolds(ctx context.Context) (bool, error) {
	for i := len(e.active) - 1; i >= 0; i-- {
		a := e.active[i]
		d := e.heldAttempt(a)
		if !d.Held || a.releasedPR != 0 {
			continue
		}
		terminal := a.outcome
		if a.outcome == "" {
			status, err := e.runStatus(ctx, a)
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			elapsed := e.now().Sub(a.phaseSince)
			timedOut := e.cfg.GateTimeout > 0 && elapsed >= e.cfg.GateTimeout
			switch {
			case err != nil:
				e.batchLogger(a).Warn("could not read held gate", "event", "held_gate_unavailable", "error", logging.Error(err))
			case status == "failure", status == "error", status == "cancelled", status == "success":
				terminal = status
			case status == "" && elapsed >= missingGateGrace(a.missingGateRetries):
				timedOut = true
			}
			if !d.Cancel && terminal == "" && !timedOut {
				// Tree candidates are checked together by checkActive.
				if e.trees[a.runID] == nil {
					if _, err := e.invalidateStaleActive(ctx, a); err != nil {
						e.batchLogger(a).Warn("could not check held candidates", "event", "held_candidates_unavailable", "error", logging.Error(err))
					}
				}
				continue
			}
		}
		// A successful alternative, even one recorded before the hold,
		// can leave a sibling running. Keep the slot until it stops.
		if terminal != "" || !d.Cancel {
			busy, err := e.stageBusy(ctx, a.stagingBranch, a.stagingSHA)
			if err != nil {
				return false, err
			}
			if busy {
				continue
			}
		}
		if a.outcome == "" && terminal != "" {
			if err := e.observeGate(ctx, a, terminal); err != nil {
				return false, err
			}
		}
		if tree := e.trees[a.runID]; tree != nil {
			delete(tree.results, a.exactKey)
			delete(tree.gateSHAs, a.exactKey)
		}
		e.markBatchSuperseded(a, "operator hold")
		e.cleanupBatch(ctx, a)
		var ready []int
		for _, pr := range a.prs {
			if !e.holds.Match(pr.Number, pr.Head.Sha).Held {
				ready = append(ready, pr.Number)
			}
		}
		if tree := e.trees[a.runID]; tree != nil && len(ready) > 0 {
			e.lineage[ready[0]], e.lineageRunID[ready[0]] = a.lineagePath, a.runID
		}
		e.requeue(e.batchLogger(a), "retest after hold", ready)
	}
	if e.holds.Match(0, "").Held {
		// Keep the finalization cursor until an in-flight release is settled.
		return true, nil
	}
	for id, tree := range e.trees {
		// Confirm the in-flight prefix before a hold can retire its siblings.
		if tree.cursor < len(tree.held) && tree.held[tree.cursor].batch.releasedPR != 0 {
			continue
		}
		for _, leaf := range tree.held[tree.cursor:] {
			if e.heldBatch(leaf.batch).Held && leaf.batch.releasedPR == 0 {
				if e.treeHasUnresolvedNode(id) {
					for _, a := range e.active {
						if a.runID == id {
							return false, nil
						}
					}
					e.tearDownAndRequeueRoot(ctx, id, "operator hold", "retest after hold")
					return true, nil
				}
				e.reRootFinalizationSuffix(ctx, id, tree, "operator hold")
				return true, nil
			}
		}
	}
	return false, nil
}

func (e *Engine) dispatchControls(ctx context.Context) error {
	if store := e.cfg.Policy.Holds; store != nil && store.Dispatch != nil {
		return store.Dispatch(ctx, e.holdQueue(), e.publishBatches)
	}
	return nil
}

func (e *Engine) checkHolds(ctx context.Context) (bool, error) {
	if err := e.dispatchControls(ctx); err != nil {
		return false, err
	}
	// A lost response can hide a native merge. Resolve it before either a
	// hold or an advanced base can discard the tested prefix.
	if a := e.uncertain; a != nil {
		first := a.prs[0]
		status, err := e.delivery(ctx, a, first)
		if err != nil {
			return false, err
		}
		if status == nil {
			if a.releasedAt.IsZero() {
				a.releasedAt = e.now()
			}
			if e.now().Before(a.releasedAt.Add(nativeMergeTimeout)) {
				return true, nil
			}
			a.releaseTree = ""
		} else {
			a.releasedPR, a.releasedAt = first.Number, status.CreatedAt
			e.history.mark(a.traceID, first, false, a.releasedAt)
		}
		e.uncertain = nil
	}
	if e.manualStage != "" {
		if err := e.holdManualChild(ctx); err != nil {
			return false, err
		}
	}
	if store := e.cfg.Policy.Holds; store != nil {
		if err := e.refreshHolds(ctx); err != nil {
			return false, err
		}
		// The last push may have succeeded before its checkpoint. With no
		// attempt to reconcile, hold only the captured heads for inspection.
		if len(e.holds.Manual) > 0 && len(e.pending) == 0 && len(e.active) == 0 && len(e.trees) == 0 {
			if err := e.holdUnknownPush(ctx, "recovery-"+rand.Text()); err != nil {
				return false, err
			}
		}
		if len(e.holds.Holds) > 0 {
			if paused, err := e.reconcileHolds(ctx); paused || err != nil {
				if err == nil && e.holds.Match(0, "").Held {
					_, err = e.checkActive(ctx)
				}
				return paused, err
			}
		}
	}
	return e.checkActive(ctx)
}

const manualRecoveryReason = "Manual staging state unavailable; confirm the previous run stopped before unholding"

func (e *Engine) holdManualChild(ctx context.Context) error {
	store := e.cfg.Policy.Holds
	if store == nil {
		return hold.ErrConflict
	}
	s := store.WithContext(ctx)
	_, err := s.HoldRunNow(e.holdQueue(), e.manualStage, e.manualHeads, manualRecoveryReason)
	if err == nil && len(e.pending) == 0 && len(e.active) == 0 && len(e.trees) == 0 {
		// A stale checkpoint discarded the frontier. The child intent already
		// identifies the uncertain push. Do not hold unstarted siblings.
		err = s.NarrowRunNow(e.holdQueue(), nil)
	}
	if err == nil {
		e.manualStage, e.manualHeads = "", nil
	}
	return err
}

// Keep a split's frontier intact while recording exactly which child may
// reach the forge. The next checkpoint replaces this intent with the result.
func (e *Engine) prepareManualRetry(ctx context.Context, branch string, prs []forge.PullRequest) error {
	if len(e.trees) != 0 || len(e.pending)+len(e.active) > 1 {
		e.manualStage = branch
		e.manualHeads = make(map[int]string, len(prs))
		for _, pr := range prs {
			e.manualHeads[pr.Number] = pr.Head.Sha
		}
		err := e.saveCheckpoint(ctx)
		if err != nil {
			e.manualStage, e.manualHeads = "", nil
		}
		return err
	}
	// A hold or withdrawal may have reduced the last candidate. The
	// durable guard must identify only the heads about to be pushed.
	if len(prs) < len(e.holds.Manual) {
		members := make(map[int]string, len(prs))
		for _, pr := range prs {
			members[pr.Number] = pr.Head.Sha
		}
		if err := e.cfg.Policy.Holds.WithContext(ctx).NarrowRunNow(e.holdQueue(), members); err != nil {
			return err
		}
		e.holds.Manual = members
	}
	pending, active := e.pending, e.active
	e.pending, e.active = nil, nil
	err := e.saveCheckpoint(ctx)
	e.pending, e.active = pending, active
	return err
}

func (e *Engine) holdUnknownPush(ctx context.Context, branch string) error {
	h, err := e.cfg.Policy.Holds.WithContext(ctx).HoldRunNow(e.holdQueue(), branch, e.holds.Manual, manualRecoveryReason)
	if err == nil {
		e.holds.Manual = nil
		e.holds.Holds = append(e.holds.Holds, h)
	}
	return err
}

func (e *Engine) holdManualFailure(ctx context.Context, branch string, prs []forge.PullRequest, reason string) (bool, error) {
	if len(e.holds.Manual) == 0 || e.cfg.Policy.Holds.RunNowFailure == "bisect" {
		return false, nil
	}
	members := make(map[int]string, len(prs))
	for _, pr := range prs {
		if e.holds.Manual[pr.Number] != pr.Head.Sha {
			return false, nil
		}
		members[pr.Number] = pr.Head.Sha
	}
	h, err := e.cfg.Policy.Holds.WithContext(ctx).HoldRunNow(e.holdQueue(), branch, members, reason)
	if err != nil {
		return false, err
	}
	e.holds.Holds = append(e.holds.Holds, h)
	return true, nil
}

func (e *Engine) quarantine(ctx context.Context, a *activeBatch, outcome string) (bool, error) {
	if e.cfg.Policy.Holds == nil || outcome != "failure" || len(a.prs) != 1 {
		return false, nil
	}
	pr := a.prs[0]
	return e.cfg.Policy.Holds.WithContext(ctx).Failure(e.holdQueue(), pr.Number, pr.Head.Sha, a.stagingBranch)
}

func (e *Engine) inWindow(request hold.Event) bool {
	return !e.lingerSince.IsZero() && e.now().Before(e.lingerSince.Add(e.cfg.BatchLinger)) &&
		request.Window == e.cfg.Policy.Holds.Window(e.holdQueue()).ID
}

func (e *Engine) windowSelection(ctx context.Context, request hold.Event, prs []forge.PullRequest) ([]forge.PullRequest, string) {
	s, q := e.cfg.Policy.Holds, e.holdQueue()
	result := "expired"
	var selected []forge.PullRequest
	if len(prs) > 0 && e.inWindow(request) {
		result = "forbidden"
		if s.Allowed != nil && s.Allowed(ctx, q, request.Actor) {
			result = "expired"
			for _, pr := range prs {
				if pr.Head.Sha != "" && request.Members[pr.Number] == pr.Head.Sha {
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
