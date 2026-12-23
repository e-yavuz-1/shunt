package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"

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
		if err := e.restoreDrain(ctx); err != nil {
			return err
		}
		e.checkpointLoaded = true
		return nil
	}
	snapshot, ok, err := e.cfg.Checkpoint.LoadQueue(ctx, e.queueKey())
	if err != nil {
		return fmt.Errorf("load queue checkpoint: %w", err)
	}
	if !ok {
		e.logger.Debug("no checkpoint", "event", "checkpoint_missing")
		e.checkpointLoaded = true
		return nil
	}
	if err := snapshot.Validate(); err != nil {
		return err
	}
	if snapshot.Key != e.queueKey() {
		return fmt.Errorf("queue checkpoint key mismatch: got %s/%s@%s", snapshot.Key.Owner, snapshot.Key.Repo, snapshot.Key.Base)
	}
	if e.labels != nil {
		e.labels.restored = maps.Clone(snapshot.PendingMergeLabels)
	}
	waitForActive := e.cfg.GateTimeout > 0 && (e.cfg.Holds == nil || e.cfg.Holds.MaxTests == 0)
	for _, a := range snapshot.Active {
		if waitForActive || a.RetryBranch == a.StagingBranch {
			e.recovering = append(e.recovering, a)
		}
		if a.RetryBranch != "" && a.RetryBranch != a.StagingBranch {
			e.recovering = append(e.recovering, checkpoint.ActiveBatchSnapshot{StagingBranch: a.RetryBranch})
		}
	}
	e.applySnapshot(snapshot)
	e.logger.Info("checkpoint restored", "event", "checkpoint_restored", "active", len(snapshot.Active), "pending", len(snapshot.Pending))
	e.checkpointLoaded = true
	e.checkpointExists = true
	return nil
}

func (e *Engine) saveCheckpoint(ctx context.Context) error {
	if !e.checkpointLoaded {
		return nil
	}
	if e.cfg.Checkpoint == nil {
		return e.saveDrain(ctx)
	}
	empty := e.emptyCheckpoint()
	if empty && len(e.history.raw) == 0 && !e.history.dirty {
		if !e.checkpointExists {
			return nil
		}
		if err := e.cfg.Checkpoint.DeleteQueue(ctx, e.queueKey()); err != nil {
			return fmt.Errorf("delete queue checkpoint: %w", err)
		}
		e.logger.Debug("checkpoint deleted", "event", "checkpoint_deleted")
		e.checkpointExists = false
		return nil
	}
	snapshot := e.snapshot()
	// Snapshot owns its maps and slices. The immutable trace shares its
	// backing array until a history change, so an unchanged poll is cheap.
	if last := e.history.saved; last != nil && reflect.DeepEqual(*last, snapshot) {
		return nil
	}
	if err := snapshot.Validate(); err != nil {
		return err
	}
	if err := e.cfg.Checkpoint.SaveQueue(ctx, snapshot); err != nil {
		return fmt.Errorf("save queue checkpoint: %w", err)
	}
	if len(snapshot.Trace) > 0 {
		e.history.saved = &snapshot
	}
	e.logger.Debug("checkpoint saved", "event", "checkpoint_saved")
	e.checkpointExists = true
	return nil
}

func (e *Engine) emptyCheckpoint() bool {
	return len(e.retired) == 0 && len(e.labels.receipts()) == 0 && len(e.mergeStrikes) == 0 && len(e.pending) == 0 && len(e.active) == 0 && e.lingerSince.IsZero()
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
			RetryBranch:    a.retryBranch,
			StagingSHA:     a.stagingSHA,
			BaseGeneration: a.baseGen,
			Outcome:        a.outcome,
		}
	}
	receipts := e.labels.receipts()
	if e.labels != nil {
		for _, a := range e.active {
			if len(a.prs) > 0 && a.releasedPR == a.prs[0].Number {
				receipts[a.releasedPR] = a.prs[0].Head.Sha
			}
		}
	}
	pending := e.pending
	// An uncertain first push owns the front group until its run stops.
	// Restore it exactly once via applySnapshot's active-batch path.
	if len(e.recovering) == 1 && len(pending) > 0 && e.recovering[0].StagingSHA == "" && e.recovering[0].RetryBranch != "" {
		active = append(active, e.recovering[0])
		pending = pending[1:]
	}
	var heads map[int]string
	if e.readyHeads != nil && len(pending) > 0 {
		heads = make(map[int]string)
		for _, group := range pending {
			for _, n := range group {
				if sha := e.readyHeads[n]; sha != "" {
					heads[n] = sha
				}
			}
		}
	}
	return checkpoint.QueueSnapshot{
		Trace:              e.history.encode(),
		Retired:            slices.Clone(e.retired),
		PendingHeads:       heads,
		PendingMergeLabels: receipts,

		Key:             e.queueKey(),
		MergeStrikes:    maps.Clone(e.mergeStrikes),
		Pending:         clonePending(pending),
		Active:          active,
		LingerSince:     e.lingerSince,
		BaseGeneration:  e.baseGen,
		StagingSequence: e.stagingSeq,
	}
}

func (e *Engine) applySnapshot(snapshot checkpoint.QueueSnapshot) {
	e.mergeStrikes = make(map[string]int)
	maps.Copy(e.mergeStrikes, snapshot.MergeStrikes)
	e.pending = clonePending(snapshot.Pending)
	e.readyHeads = maps.Clone(snapshot.PendingHeads)
	e.history = journal{raw: snapshot.Trace}
	if limit := e.traceLimit(); limit > 0 && len(snapshot.Trace) > 0 {
		if err := json.Unmarshal(snapshot.Trace, &e.history); err != nil {
			e.history = journal{}
			e.logger.Warn("could not restore history", "event", "history_unavailable")
		}
		e.history.dirty = true
	}
	for _, stage := range snapshot.Retired {
		e.rememberRetirement(stage)
	}
	for _, active := range snapshot.Active {
		e.rememberRetirement(retiredStage{Branch: active.StagingBranch, SHA: active.StagingSHA})
		nums := make([]int, len(active.PRs))
		for i, pr := range active.PRs {
			nums[i] = pr.Number
			if e.cfg.Holds != nil {
				if e.readyHeads == nil {
					e.readyHeads = make(map[int]string)
				}
				e.readyHeads[pr.Number] = pr.HeadSHA
			}
		}
		for _, a := range e.history.Attempts {
			if a.Stage == active.StagingBranch && a.StagingSHA == active.StagingSHA && a.Ended.IsZero() {
				e.history.finish(a.ID, "interrupted", e.now())
				e.history.plan(a.ID, "recovery", 0, nums)
			}
		}
		e.enqueue(nums)
	}
	for _, a := range e.history.Attempts {
		if a.Ended.IsZero() {
			e.history.finish(a.ID, "interrupted", e.now())
		}
	}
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
