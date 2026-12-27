package engine

import (
	"context"
	"fmt"

	"github.com/rbtr/shunt/internal/checkpoint"
)

// CheckpointStore persists queue snapshots for one engine-managed queue.
// Alias of the public mq/checkpoint.Store so hosts can implement it.
type CheckpointStore = checkpoint.Store

func (e *Engine) loadCheckpoint(ctx context.Context) error {
	if e.checkpointLoaded {
		return nil
	}
	if e.cfg.Checkpoint == nil {
		e.checkpointLoaded = true
		return nil
	}
	snapshot, ok, err := e.cfg.Checkpoint.LoadQueue(ctx, e.queueKey())
	if err != nil {
		return fmt.Errorf("load queue checkpoint: %w", err)
	}
	if !ok {
		e.checkpointLoaded = true
		return nil
	}
	if err := snapshot.Validate(); err != nil {
		return err
	}
	if snapshot.Key != e.queueKey() {
		return fmt.Errorf("queue checkpoint key mismatch: got %s/%s@%s", snapshot.Key.Owner, snapshot.Key.Repo, snapshot.Key.Base)
	}
	// A release may have reached the forge before the next checkpoint.
	if len(snapshot.Active) > 0 {
		open, err := e.fc.ListOpenPRs(ctx, e.cfg.Owner, e.cfg.Repo, "")
		if err != nil {
			return err
		}
		for _, batch := range snapshot.Active {
			for _, pr := range batch.PRs {
				ctx, err = e.renewWindow(ctx)
				if err != nil {
					return err
				}
				shared, err := e.checkOpenRelease(ctx, open, pr.Number, pr.HeadSHA, batch.StagingSHA)
				if err != nil {
					return err
				}
				if !shared {
					if err := e.withdrawAbandonedRelease(ctx, pr, batch.StagingSHA); err != nil {
						return err
					}
				}
			}
		}
	}
	e.applySnapshot(snapshot)
	e.logger.Info("queue checkpoint restored", "event", "checkpoint_restored", "saved_active", len(snapshot.Active), "saved_pending", len(snapshot.Pending))
	e.checkpointLoaded = true
	e.checkpointExists = true
	return nil
}

// Restore drops the staging identity. Withdraw any abandoned grant first,
// but leave completed and live merges alone.
func (e *Engine) withdrawAbandonedRelease(ctx context.Context, pr checkpoint.PullRequestSnapshot, staging string) error {
	status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, pr.HeadSHA, e.cfg.StatusCtx)
	if err != nil || !ok || status.Status != "success" || status.Description != landingSuccessDescription {
		return err
	}
	current, err := e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, pr.Number)
	if err != nil || current.Merged {
		return err
	}
	if current.State == "open" && current.Base.Ref == e.cfg.Base && current.Head.Sha == pr.HeadSHA {
		state, err := e.fc.AutomergeState(ctx, e.cfg.Owner, e.cfg.Repo, pr.Number)
		if err != nil || state.Scheduled {
			return err
		}
	}
	return e.revokeRelease(ctx, pr.Number, pr.HeadSHA, staging)
}

func (e *Engine) saveCheckpoint(ctx context.Context) error {
	if e.cfg.Checkpoint == nil || !e.checkpointLoaded {
		return nil
	}
	if e.emptyCheckpoint() {
		if !e.checkpointExists {
			return nil
		}
		if err := e.cfg.Checkpoint.DeleteQueue(ctx, e.queueKey()); err != nil {
			return fmt.Errorf("delete queue checkpoint: %w", err)
		}
		e.checkpointExists = false
		return nil
	}
	snapshot := e.snapshot()
	if err := snapshot.Validate(); err != nil {
		return err
	}
	if err := e.cfg.Checkpoint.SaveQueue(ctx, snapshot); err != nil {
		return fmt.Errorf("save queue checkpoint: %w", err)
	}
	e.checkpointExists = true
	return nil
}

func (e *Engine) emptyCheckpoint() bool {
	return len(e.pending) == 0 && len(e.active) == 0 && e.lingerSince.IsZero()
}

func (e *Engine) queueKey() checkpoint.QueueKey {
	return checkpoint.QueueKey{Owner: e.cfg.Owner, Repo: e.cfg.Repo, Base: e.cfg.Base}
}

func (e *Engine) snapshot() checkpoint.QueueSnapshot {
	active := make([]checkpoint.ActiveBatchSnapshot, len(e.active))
	for i, a := range e.active {
		prs := make([]checkpoint.PullRequestSnapshot, len(a.prs))
		for j, pr := range a.prs {
			prs[j] = checkpoint.PullRequestSnapshot{Number: pr.Number, HeadSHA: pr.Head.Sha}
		}
		active[i] = checkpoint.ActiveBatchSnapshot{
			PRs:            prs,
			StagingBranch:  a.stagingBranch,
			StagingSHA:     a.stagingSHA,
			BaseGeneration: a.baseGen,
			Outcome:        a.outcome,
		}
	}
	return checkpoint.QueueSnapshot{
		Key:             e.queueKey(),
		Pending:         clonePending(e.pending),
		Active:          active,
		LingerSince:     e.lingerSince,
		BaseGeneration:  e.baseGen,
		StagingSequence: e.stagingSeq,
	}
}

func (e *Engine) applySnapshot(snapshot checkpoint.QueueSnapshot) {
	e.pending = clonePending(snapshot.Pending)
	for _, active := range snapshot.Active {
		nums := make([]int, len(active.PRs))
		for i, pr := range active.PRs {
			nums[i] = pr.Number
		}
		e.pending = append(e.pending, nums)
	}
	e.sortPending()
	e.active = nil
	e.lingerSince = snapshot.LingerSince
	e.baseGen = snapshot.BaseGeneration
	e.stagingSeq = snapshot.StagingSequence
}

func clonePending(in [][]int) [][]int {
	if in == nil {
		return nil
	}
	out := make([][]int, len(in))
	for i, cand := range in {
		out[i] = append([]int(nil), cand...)
	}
	return out
}
