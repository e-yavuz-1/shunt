package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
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
		open, err := e.openPRs(ctx, "")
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
				if shared {
					continue
				}
				// Restaging loses the identity needed to revoke the old
				// release, even when the PR is still scheduled.
				status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, pr.HeadSHA, e.cfg.StatusCtx)
				if err != nil {
					return err
				}
				if !ok || !isLandingSuccess(status) {
					continue
				}
				current, err := e.getPR(ctx, pr.Number)
				if err != nil {
					return err
				}
				if current.Merged {
					continue
				}
				if err := e.revokeRelease(ctx, pr.Number, pr.HeadSHA, batch.StagingSHA); err != nil {
					return err
				}
			}
		}
	}
	if reader, ok := e.fc.(branchReader); ok {
		for _, batch := range snapshot.Active {
			if err := e.retireStaging(ctx, reader, batch, snapshot.StagingSequence); err != nil {
				return fmt.Errorf("retire checkpoint branch %q: %w", batch.StagingBranch, err)
			}
		}
	}
	e.applySnapshot(snapshot)
	e.logger.Info("queue checkpoint restored", "event", "checkpoint_restored", "saved_active", len(snapshot.Active), "saved_pending", len(snapshot.Pending))
	e.checkpointLoaded = true
	e.checkpointExists = true
	return nil
}

type branchReader interface {
	BranchHead(context.Context, string, string, string) (string, error)
}

// Only retire generated refs still pointing at the checkpointed commit.
func (e *Engine) retireStaging(ctx context.Context, reader branchReader, batch checkpoint.ActiveBatchSnapshot, last int) error {
	branch := batch.StagingBranch
	suffix, ok := strings.CutPrefix(branch, e.cfg.StagingBranch+"-")
	if !ok || e.cfg.StagingBranch == "" || batch.StagingSHA == "" {
		return nil
	}
	var stamp int64
	var seq int
	if _, err := fmt.Sscanf(suffix, "%d-%d", &stamp, &seq); err != nil || stamp <= 0 || seq <= 0 || seq > last ||
		suffix != fmt.Sprintf("%d-%d", stamp, seq) {
		return nil
	}
	return e.deleteUnprotectedStaging(ctx, reader, branch, batch.StagingSHA)
}

// Completion and restart must agree on which staging branches are safe to retire.
func (e *Engine) deleteUnprotectedStaging(ctx context.Context, reader branchReader, branch, sha string) error {
	if branch == e.cfg.Base {
		return nil
	}
	ctx, err := e.renewWindow(ctx)
	if err != nil {
		return err
	}
	rule, err := e.fc.ProtectedBranch(ctx, e.cfg.Owner, e.cfg.Repo, branch)
	if err != nil || rule.RuleName != "" {
		return err
	}
	if reader != nil {
		tip, err := reader.BranchHead(ctx, e.cfg.Owner, e.cfg.Repo, branch)
		if errors.Is(err, forge.ErrNotFound) {
			return nil
		}
		if err != nil || sha == "" || tip != sha {
			return err
		}
	}
	ctx, err = e.renewWindow(ctx)
	if err != nil {
		return err
	}
	return e.fc.DeleteBranch(ctx, e.cfg.Owner, e.cfg.Repo, branch)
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
	e.stageNeedsSave = false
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
