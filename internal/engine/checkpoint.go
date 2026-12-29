package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/logging"
)

// CheckpointStore persists queue snapshots for one engine-managed queue.
// Alias of the public mq/checkpoint.Store so hosts can implement it.
type CheckpointStore = checkpoint.Store

func (e *Engine) checkpointError(operation string, err error) error {
	e.logger.Error("queue checkpoint failed", "event", "checkpoint_failed", "operation", operation, "error", logging.Error(err))
	return err
}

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
		return e.checkpointError("load", fmt.Errorf("load queue checkpoint: %w", err))
	}
	if !ok {
		e.logger.Debug("no queue checkpoint found", "event", "checkpoint_missing")
		e.checkpointLoaded = true
		return nil
	}
	if err := snapshot.Validate(); err != nil {
		return e.checkpointError("validate_load", err)
	}
	if snapshot.Key != e.queueKey() {
		return e.checkpointError("validate_key", fmt.Errorf("queue checkpoint key mismatch: got %s/%s@%s", snapshot.Key.Owner, snapshot.Key.Repo, snapshot.Key.Base))
	}
	e.manualStage, e.manualHeads = snapshot.ManualStage, snapshot.ManualHeads
	if err := e.applySnapshot(ctx, snapshot); err != nil {
		if e.treeHold == "" {
			return e.checkpointError("restore", err)
		}
		// Publish the original evidence without reviving stale work or
		// marking its attempts interrupted while verification is on hold.
		e.history = journal{raw: snapshot.Trace}
	}
	e.checkpointLoaded = true
	e.checkpointExists = true
	return nil
}

func (e *Engine) saveCheckpoint(ctx context.Context) error {
	if e.cfg.Checkpoint == nil || !e.checkpointLoaded {
		return nil
	}
	if e.durableLease {
		ctx = checkpoint.WithLeaseHolder(ctx, e.cfg.LeaseHolderID)
	}
	if e.emptyCheckpoint() && len(e.history.raw) == 0 && !e.history.dirty {
		if !e.checkpointExists {
			return nil
		}
		if err := e.cfg.Checkpoint.DeleteQueue(ctx, e.queueKey()); err != nil {
			return e.checkpointError("delete", fmt.Errorf("delete queue checkpoint: %w", err))
		}
		e.history.saved = nil
		e.checkpointExists = false
		e.logger.Debug("empty queue checkpoint deleted", "event", "checkpoint_deleted")
		return nil
	}
	snapshot := e.snapshot()
	// The trace shares immutable bytes between updates. Skip rewriting a
	// potentially large journal on unchanged polls.
	if last := e.history.saved; last != nil && reflect.DeepEqual(*last, snapshot) {
		return nil
	}
	if err := snapshot.Validate(); err != nil {
		return e.checkpointError("validate_save", err)
	}
	if err := e.cfg.Checkpoint.SaveQueue(ctx, snapshot); err != nil {
		return e.checkpointError("save", fmt.Errorf("save queue checkpoint: %w", err))
	}
	for _, a := range e.active {
		a.savedStage = a.stagingSHA
	}
	e.history.saved = nil
	// Tree snapshots borrow live result maps and cannot be cached.
	if len(snapshot.Trace) > 0 && len(snapshot.Trees) == 0 {
		e.history.saved = &snapshot
	}
	e.checkpointExists = true
	e.logger.Debug("queue checkpoint saved", "event", "checkpoint_saved")
	return nil
}

func (e *Engine) emptyCheckpoint() bool {
	e.staleMu.Lock()
	pending := len(e.staleRuns) > 0
	e.staleMu.Unlock()
	if pending || e.manualStage != "" || len(e.pendingRejections) > 0 || len(e.mergeStrikes) > 0 {
		return false
	}
	if e.labels != nil {
		e.labels.mu.Lock()
		defer e.labels.mu.Unlock()
		if len(e.labels.landed) > 0 {
			return false
		}
	}
	return len(e.pending) == 0 && len(e.active) == 0 && len(e.trees) == 0 &&
		len(e.outbox) == 0 && e.lingerSince.IsZero()
}

func (e *Engine) queueKey() checkpoint.QueueKey {
	return checkpoint.QueueKey{Owner: e.cfg.Owner, Repo: e.cfg.Repo, Base: e.cfg.Base}
}

func (e *Engine) gatePolicy() string {
	if c, ok := e.fc.(interface{ GatePolicy() string }); ok {
		return c.GatePolicy()
	}
	return ""
}

func (e *Engine) snapshot() checkpoint.QueueSnapshot {
	active := make([]checkpoint.ActiveBatchSnapshot, len(e.active))
	for i, a := range e.active {
		active[i] = e.snapshotBatch(a)
	}
	pendingNodes := make([]checkpoint.PendingNodeSnapshot, len(e.pending))
	for i, candidate := range e.pending {
		first := candidate[0]
		pendingNodes[i] = e.gateRetries[first]
		pendingNodes[i].PRs = append([]int(nil), candidate...)
		pendingNodes[i].RunID = e.lineageRunID[first]
		pendingNodes[i].Path = e.lineage[first]
	}
	trees := make([]checkpoint.BisectionTreeSnapshot, 0, len(e.trees))
	for runID, tree := range e.trees {
		ts := checkpoint.BisectionTreeSnapshot{
			RunID:   runID,
			Anchor:  e.rootAnchor[runID],
			WaitFor: tree.waitFor,
			// Open is derived on load from the restored active/pending nodes
			// (treeHasUnresolvedNode); it is persisted only as an at-a-glance
			// count for anyone inspecting the checkpoint.
			Open: e.unresolvedNodeCount(runID),
		}
		if ts.Open > 0 {
			ts.Accepted = snapshotPRs(tree.accepted)
			ts.Results, ts.GateSHAs = tree.results, tree.gateSHAs
		}
		// The anchor already includes confirmed merges. Resume at the
		// first outstanding leaf, without replaying completed actions.
		for _, leaf := range tree.held[tree.cursor:] {
			ts.Held = append(ts.Held, checkpoint.HeldLeafSnapshot{
				Batch:   e.snapshotBatch(leaf.batch),
				Outcome: leaf.outcome,
			})
		}
		trees = append(trees, ts)
	}
	outbox := make([]checkpoint.OutboxTransitionSnapshot, len(e.outbox))
	for i, entry := range e.outbox {
		outbox[i] = checkpoint.OutboxTransitionSnapshot{
			Kind:          entry.t.Kind,
			PRs:           append([]int(nil), entry.t.PRs...),
			StagingBranch: entry.t.StagingBranch,
			RunID:         entry.t.RunID,
			LineagePath:   entry.t.LineagePath,
			Reason:        entry.t.Reason,
			EventID:       entry.t.EventID,
			Attempts:      entry.attempts,
		}
	}
	snapshot := checkpoint.QueueSnapshot{
		ManualStage:      e.manualStage,
		ManualHeads:      e.manualHeads,
		Trace:            e.history.encode(),
		FormatVersion:    checkpoint.CurrentFormatVersion,
		Key:              e.queueKey(),
		GatePolicy:       e.gatePolicy(),
		Pending:          clonePending(e.pending),
		PendingNodes:     pendingNodes,
		Active:           active,
		LingerSince:      e.lingerSince,
		BaseGeneration:   e.baseGen,
		StagingSequence:  e.stagingSeq,
		Trees:            trees,
		TransitionOutbox: outbox,
	}
	e.staleMu.Lock()
	if len(e.staleRuns) > 0 {
		snapshot.PendingCancellations = make(map[string]string, len(e.staleRuns))
		for branch, request := range e.staleRuns {
			snapshot.PendingCancellations[branch] = request.sha
		}
	}
	e.staleMu.Unlock()
	snapshot.MergeStrikes = maps.Clone(e.mergeStrikes)
	snapshot.PendingRejections = maps.Clone(e.pendingRejections)
	snapshot.RejectionStatusIDs = maps.Clone(e.rejectionStatusIDs)
	if e.labels != nil {
		e.labels.mu.Lock()
		snapshot.PendingMergeLabels = maps.Clone(e.labels.landed)
		e.labels.mu.Unlock()
	}
	return snapshot
}

// snapshotBatch is the single place an in-memory activeBatch is projected into
// its durable shape — used for both the live active list and a tree's held
// leaves, so a new field is added in exactly one spot.
func (e *Engine) snapshotBatch(a *activeBatch) checkpoint.ActiveBatchSnapshot {
	return checkpoint.ActiveBatchSnapshot{
		PRs:                snapshotPRs(a.prs),
		StagingBranch:      a.stagingBranch,
		StagingSHA:         a.stagingSHA,
		BaseGeneration:     a.baseGen,
		Outcome:            a.outcome,
		PhaseSince:         a.phaseSince,
		ReleaseTree:        a.releaseTree,
		ReleasedPR:         a.releasedPR,
		ReleasedAt:         a.releasedAt,
		MissingGateRetries: a.missingGateRetries,
		GateExhausted:      a.phase == "gate_exhausted",
		RunID:              a.runID,
		LineagePath:        a.lineagePath,
		ExactKey:           a.exactKey,
		BaseAnchor:         e.rootAnchor[a.runID],
		DebugURL:           a.debugURL,
		Speculative:        a.speculative,
	}
}

// restoreBatch is the inverse of snapshotBatch: the field mapping only, with
// the caller supplying the re-fetched PRs.
func (e *Engine) restoreBatch(snap checkpoint.ActiveBatchSnapshot, prs []forge.PullRequest) *activeBatch {
	if snap.DebugURL != "" && e.matchesCommitURL(snap.DebugURL, snap.StagingSHA) {
		snap.DebugURL = e.commitURL(snap.StagingSHA)
	} else if snap.DebugURL != "" {
		snap.DebugURL = e.publicRunURL(snap.DebugURL, snap.StagingSHA)
	}
	phase := phaseForOutcome(snap.Outcome)
	if snap.GateExhausted && snap.Outcome == "" {
		phase = "gate_exhausted"
	}
	return &activeBatch{
		prs:                prs,
		stagingBranch:      snap.StagingBranch,
		stagingSHA:         snap.StagingSHA,
		savedStage:         snap.StagingSHA,
		restoredSince:      snap.PhaseSince,
		baseGen:            snap.BaseGeneration,
		outcome:            snap.Outcome,
		phase:              phase,
		phaseSince:         orNow(snap.PhaseSince, e.now()),
		releaseTree:        snap.ReleaseTree,
		releasedPR:         snap.ReleasedPR,
		releasedAt:         snap.ReleasedAt,
		missingGateRetries: snap.MissingGateRetries,
		runID:              snap.RunID,
		lineagePath:        snap.LineagePath,
		exactKey:           snap.ExactKey,
		debugURL:           snap.DebugURL,
		speculative:        snap.Speculative,
	}
}

func snapshotPRs(prs []forge.PullRequest) []checkpoint.PullRequestSnapshot {
	out := make([]checkpoint.PullRequestSnapshot, len(prs))
	for i, pr := range prs {
		out[i] = checkpoint.PullRequestSnapshot{Number: pr.Number, HeadSHA: pr.Head.Sha}
	}
	return out
}

// Validate all in-flight evidence before installing any of it. Use each
// response for both validation and restoration so a second read cannot
// attach an earlier gate outcome to a different head.
type restoredPRs map[int]forge.PullRequest

func (r restoredPRs) batch(saved []checkpoint.PullRequestSnapshot) []forge.PullRequest {
	out := make([]forge.PullRequest, 0, len(saved))
	for _, ps := range saved {
		out = append(out, r[ps.Number])
	}
	return out
}

func (e *Engine) checkpointPRs(ctx context.Context, snapshot checkpoint.QueueSnapshot) (restoredPRs, error) {
	current := make(restoredPRs)
	check := func(saved []checkpoint.PullRequestSnapshot, released int) (bool, error) {
		for i, ps := range saved {
			pr, ok := current[ps.Number]
			if !ok {
				var err error
				pr, err = e.getPR(ctx, ps.Number)
				if err != nil {
					return false, fmt.Errorf("check checkpoint PR #%d: %w", ps.Number, err)
				}
				if !pr.Merged && pr.State == "open" {
					state, err := e.schedule(ctx, ps.Number)
					if err != nil {
						return false, fmt.Errorf("check checkpoint PR #%d auto-merge: %w", ps.Number, err)
					}
					if !state.ForHead(pr.Head.Sha) {
						return false, nil
					}
					pr.Schedule = state
				}
				current[ps.Number] = pr
			}
			// Only the first released PR can be confirmed by land after restart.
			if pr.Head.Sha != ps.HeadSHA || pr.Base.Ref != e.cfg.Base ||
				(pr.Merged && (i != 0 || ps.Number != released)) || (!pr.Merged && pr.State != "open") {
				return false, nil
			}
		}
		return true, nil
	}
	for _, batch := range snapshot.Active {
		if !e.ownsStagingBranch(batch.StagingBranch) {
			return nil, nil
		}
		if ok, err := check(batch.PRs, batch.ReleasedPR); !ok {
			return nil, err
		}
	}
	for _, tree := range snapshot.Trees {
		if ok, err := check(tree.Accepted, 0); !ok {
			return nil, err
		}
		for _, leaf := range tree.Held {
			if !e.ownsStagingBranch(leaf.Batch.StagingBranch) {
				return nil, nil
			}
			if ok, err := check(leaf.Batch.PRs, leaf.Batch.ReleasedPR); !ok {
				return nil, err
			}
		}
	}
	return current, nil
}

func (e *Engine) delivery(ctx context.Context, a *activeBatch, first forge.PullRequest) (*forge.CommitStatus, error) {
	status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, first.Head.Sha, e.cfg.StatusCtx)
	if err != nil {
		return nil, err
	}
	if ok && e.deliveryMatches(status, a.stagingSHA, a.phaseSince) {
		return &status, nil
	}
	if !e.cfg.Policy.VerifyMergeTrees {
		return nil, nil
	}
	pr, err := e.getPR(ctx, first.Number)
	if err == nil && pr.Merged && pr.Head.Sha == first.Head.Sha && pr.Base.Ref == e.cfg.Base {
		return nil, e.holdTrees(a, "merge_tree_unavailable", "cannot confirm release for this staging commit")
	}
	return nil, err
}

type releaseRecovery struct {
	snapshot *checkpoint.QueueSnapshot
	pending  *checkpoint.ActiveBatchSnapshot
	merged   []recoveredMerge
}

type recoveredMerge struct {
	batch *checkpoint.ActiveBatchSnapshot
	pr    forge.PullRequest
}

// Check a possibly completed release before discarding a stale suffix. The
// tested tree records intent. Only a successful status proves delivery after
// a crash between the forge write and the end-of-tick checkpoint.
func (e *Engine) recoverTreeRelease(ctx context.Context, b *checkpoint.ActiveBatchSnapshot, anchor string, recovery *releaseRecovery) error {
	if len(b.PRs) == 0 || b.ReleasedPR == 0 && b.ReleaseTree == "" && b.ReleasedAt.IsZero() {
		return nil
	}
	first := b.PRs[0]
	if b.ReleasedPR == 0 {
		staged := forge.PullRequest{Number: first.Number}
		staged.Head.Sha = first.HeadSHA
		status, err := e.delivery(ctx, e.restoreBatch(*b, []forge.PullRequest{staged}), staged)
		if err != nil {
			return err
		}
		if status == nil {
			recovery.pending = b
			return nil
		}
		b.ReleasedPR, b.ReleasedAt = first.Number, status.CreatedAt
		// Withdrawing a shared success can erase the only delivery evidence
		// if a later read interrupts restoration. Save it before any withdrawal.
		if e.cfg.Policy.guardHeads() && e.cfg.Checkpoint != nil {
			if e.durableLease {
				ctx = checkpoint.WithLeaseHolder(ctx, e.cfg.LeaseHolderID)
			}
			if err := e.cfg.Checkpoint.SaveQueue(ctx, *recovery.snapshot); err != nil {
				return err
			}
		}
	}
	if b.ReleasedPR != first.Number {
		return nil
	}
	pr, err := e.getPR(ctx, first.Number)
	if err != nil {
		return err
	}
	if !pr.Merged || pr.Head.Sha != first.HeadSHA || pr.Base.Ref != e.cfg.Base {
		recovery.pending = b
		return nil
	}
	if _, err := e.withdrawShared(ctx, pr, b.StagingSHA); err != nil {
		return err
	}
	want := b.ReleaseTree
	if want == "" {
		// Older checkpoints persisted delivery but not the tested prefix.
		heads := make([]string, len(b.PRs))
		for i, p := range b.PRs {
			heads[i] = p.HeadSHA
		}
		if trees := e.readTrees(ctx, b.StagingSHA, heads); trees != nil {
			want = trees[1]
		}
	}
	if err := e.verifyNativeTree(ctx, e.restoreBatch(*b, []forge.PullRequest{pr}), &pr, anchor, want, nativeCommit{}); err != nil {
		return err
	}
	e.checkParent(pr, anchor)
	if anchor != "" && pr.MergeParentSHA == anchor {
		recovery.merged = append(recovery.merged, recoveredMerge{b, pr})
	}
	return nil
}

// Without tree verification the saved batch already pins all staging inputs.
// A crash can leave several merged PRs ahead of the last status write.
func (e *Engine) recoverRelease(ctx context.Context, b *checkpoint.ActiveBatchSnapshot, anchor string, current restoredPRs, recovery *releaseRecovery) error {
	for i, p := range b.PRs {
		pr, ok := current[p.Number]
		if !ok {
			var err error
			pr, err = e.getPR(ctx, p.Number)
			if err != nil {
				return err
			}
		}
		if pr.Merged && current != nil {
			return nil // The live batch will confirm it in land.
		}
		at := b.ReleasedAt
		if !pr.Merged || p.Number != b.ReleasedPR {
			status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, p.HeadSHA, e.cfg.StatusCtx)
			if err != nil {
				return err
			}
			if !ok || !e.deliveryMatches(status, b.StagingSHA, b.PhaseSince) {
				if !pr.Merged {
					return nil
				}
				anchor = ""
				continue
			}
			at = status.CreatedAt
		}
		delivered := b
		if i > 0 {
			suffix := *b
			suffix.PRs = b.PRs[i:]
			delivered = &suffix
		}
		delivered.Outcome, delivered.ReleasedPR, delivered.ReleasedAt = "success", p.Number, at
		if !pr.Merged {
			recovery.pending = delivered
			return nil
		}
		// A stale suffix can lose parent evidence while another PR inherits
		// our success. Withdraw it on the original head before discarding it.
		staged := pr
		staged.Head.Sha = p.HeadSHA
		if _, err := e.withdrawShared(ctx, staged, b.StagingSHA); err != nil {
			return err
		}
		if pr.Head.Sha == p.HeadSHA && pr.Base.Ref == e.cfg.Base {
			e.checkParent(pr, anchor)
		}
		if anchor != "" && pr.MergeParentSHA == anchor && pr.Head.Sha == p.HeadSHA && pr.Base.Ref == e.cfg.Base && pr.MergeCommitSHA != "" {
			recovery.merged = append(recovery.merged, recoveredMerge{delivered, pr})
			anchor = pr.MergeCommitSHA
		} else {
			anchor = ""
		}
	}
	return nil
}

func (e *Engine) applySnapshot(ctx context.Context, snapshot checkpoint.QueueSnapshot) error {
	if snapshot.FormatVersion > checkpoint.CurrentFormatVersion {
		// A newer engine wrote this. Refuse rather than mis-read it (rollback
		// protection). Validate() normally catches this first.
		return fmt.Errorf("queue checkpoint format %d is newer than this engine (%d)", snapshot.FormatVersion, checkpoint.CurrentFormatVersion)
	}
	recovery := releaseRecovery{snapshot: &snapshot}
	if e.cfg.Policy.VerifyMergeTrees {
		for i := range snapshot.Active {
			b := &snapshot.Active[i]
			if err := e.recoverTreeRelease(ctx, b, b.BaseAnchor, &recovery); err != nil {
				return err
			}
		}
		for _, tree := range snapshot.Trees {
			for i := tree.Cursor; i < len(tree.Held); i++ {
				if err := e.recoverTreeRelease(ctx, &tree.Held[i].Batch, tree.Anchor, &recovery); err != nil {
					return err
				}
			}
		}
	}
	trace := snapshot.Trace
	cleanup := snapshot.PendingCancellations
	var current restoredPRs
	// A cached pass cannot satisfy checks introduced after the restart.
	if snapshot.FormatVersion == checkpoint.CurrentFormatVersion && snapshot.GatePolicy == e.gatePolicy() {
		var err error
		current, err = e.checkpointPRs(ctx, snapshot)
		if err != nil {
			return err
		}
	}
	if !e.cfg.Policy.VerifyMergeTrees {
		for _, tree := range snapshot.Trees {
			if tree.Cursor == len(tree.Held) {
				continue
			}
			b := &tree.Held[tree.Cursor].Batch
			if b.ReleasedAt.IsZero() && b.ReleasedPR == 0 {
				continue
			}
			if err := e.recoverRelease(ctx, b, tree.Anchor, current, &recovery); err != nil {
				return err
			}
		}
		for i := range snapshot.Active {
			b := &snapshot.Active[i]
			if err := e.recoverRelease(ctx, b, b.BaseAnchor, current, &recovery); err != nil {
				return err
			}
		}
	}
	if b := recovery.pending; current == nil && b != nil {
		first := b.PRs[0]
		pr, err := e.getPR(ctx, first.Number)
		if err != nil {
			return err
		}
		if pr.Head.Sha != first.HeadSHA || pr.Base.Ref != e.cfg.Base || !pr.Merged && pr.State == "closed" {
			// One fresh scan determines how to revoke the old head's grant.
			pr.Head.Sha = first.HeadSHA
			unique, err := e.uniqueHead(ctx, pr, true)
			if err != nil {
				return err
			}
			if unique {
				_, err = e.revokeOwnedRelease(ctx, pr, b.StagingSHA, b.PhaseSince, true)
			} else if e.cfg.Policy.guardHeads() {
				err = e.withdrawGrant(ctx, pr, b.StagingSHA)
			}
			if err != nil {
				return err
			}
		} else {
			if _, err := e.withdrawShared(ctx, pr, b.StagingSHA); err != nil {
				return err
			}
			state, err := e.schedule(ctx, first.Number)
			if err != nil {
				return err
			}
			since := orNow(b.ReleasedAt, b.PhaseSince)
			if pr.Merged || state.Scheduled && (since.IsZero() || e.now().Before(since.Add(nativeMergeTimeout))) {
				if err := e.dispatchControls(ctx); err != nil {
					return err
				}
				return fmt.Errorf("waiting for native merge of PR #%d before discarding stale work", first.Number)
			}
			// A saved intent may never have been sent, or a newer decision
			// may own the status now. Revoke only this staging attempt.
			if _, err := e.revokeRelease(ctx, pr, b.StagingSHA, b.PhaseSince, false); err != nil {
				return err
			}
			pr, err = e.getPR(ctx, first.Number)
			if err != nil || pr.Merged {
				return fmt.Errorf("cannot confirm stopped release of PR #%d", first.Number)
			}
		}
	}
	if e.cfg.Policy.ExternalMerger || e.cfg.Policy.RejectBouncedHeads {
		e.pendingRejections = maps.Clone(snapshot.PendingRejections)
		e.rejectionStatusIDs = maps.Clone(snapshot.RejectionStatusIDs)
	}
	if e.labels != nil {
		e.labels.mu.Lock()
		maps.Copy(e.labels.landed, snapshot.PendingMergeLabels)
		e.labels.mu.Unlock()
	}
	if current == nil {
		reason := "stale"
		if snapshot.FormatVersion != checkpoint.CurrentFormatVersion {
			reason = "legacy"
		}
		e.logger.Warn("discarding stale or legacy checkpoint work", "event", "checkpoint_discarded", "format_version", snapshot.FormatVersion, "reason", reason)
		if e.manualStage != "" && e.cfg.Policy.Holds != nil {
			// A concurrent sibling may already be running. Preserve its own
			// guard before discarding the checkpoint, excluding pending work.
			for _, a := range snapshot.Active {
				if a.Outcome != "" {
					continue
				}
				members := make(map[int]string)
				for _, pr := range a.PRs {
					if e.manualHeads[pr.Number] != pr.HeadSHA {
						members[pr.Number] = pr.HeadSHA
					}
				}
				if len(members) > 0 {
					if _, err := e.cfg.Policy.Holds.WithContext(ctx).HoldRunNow(e.holdQueue(), a.StagingBranch, members,
						manualRecoveryReason); err != nil {
						return err
					}
				}
			}
		}
		e.discardSnapshotBranches(ctx, snapshot)
		// Terminal events describe completed work, independent of the frontier.
		snapshot = checkpoint.QueueSnapshot{FormatVersion: checkpoint.CurrentFormatVersion, Key: snapshot.Key, TransitionOutbox: snapshot.TransitionOutbox}
	}
	for n, strike := range snapshot.MergeStrikes {
		e.mergeStrikes[n] = strike
		e.markQueued(n)
	}
	e.pending = clonePending(snapshot.Pending)
	e.lineage = map[int]string{}
	e.lineageRunID = map[int]string{}
	e.rootAnchor = map[string]string{}
	for _, node := range snapshot.PendingNodes {
		if node.GateRetries > 0 {
			e.gateRetries[node.PRs[0]] = node
		}
		if node.RunID == "" {
			continue
		}
		e.lineage[node.PRs[0]] = node.Path
		e.lineageRunID[node.PRs[0]] = node.RunID
	}
	e.lingerSince = snapshot.LingerSince
	e.baseGen = snapshot.BaseGeneration
	e.stagingSeq = snapshot.StagingSequence

	restore := func(snap checkpoint.ActiveBatchSnapshot, prs []forge.PullRequest) *activeBatch {
		a := e.restoreBatch(snap, prs)
		if e.cfg.Policy.VerifyMergeTrees && a.releaseTree != "" && a.releasedPR == 0 {
			e.uncertain = a
		}
		return a
	}
	active := make([]*activeBatch, 0, len(snapshot.Active))
	for _, snap := range snapshot.Active {
		prs := current.batch(snap.PRs)
		if len(prs) == 0 {
			e.deleteStagingBranch(ctx, snap.StagingBranch, snap.StagingSHA)
			continue
		}
		active = append(active, restore(snap, prs))
		if snap.RunID != "" && snap.BaseAnchor != "" {
			e.rootAnchor[snap.RunID] = snap.BaseAnchor
		}
	}
	e.active = active

	e.trees = map[string]*bisectionTree{}
	for _, ts := range snapshot.Trees {
		tree := &bisectionTree{cursor: ts.Cursor, waitFor: ts.WaitFor, results: map[string]string{}, gateSHAs: map[string]string{}}
		maps.Copy(tree.results, ts.Results)
		maps.Copy(tree.gateSHAs, ts.GateSHAs)
		tree.accepted = current.batch(ts.Accepted)
		for _, held := range ts.Held {
			prs := current.batch(held.Batch.PRs)
			tree.held = append(tree.held, heldLeaf{batch: restore(held.Batch, prs), outcome: held.Outcome})
		}
		e.trees[ts.RunID] = tree
		if ts.Anchor != "" {
			e.rootAnchor[ts.RunID] = ts.Anchor
		}
	}

	e.restoreHistory(trace, recovery.merged)
	if current == nil {
		e.history.Pending = nil
	}
	for branch, sha := range cleanup {
		suffix, ok := strings.CutPrefix(branch, e.cfg.StagingBranch+"-")
		if run, _, found := strings.Cut(suffix, "-"); ok && found {
			e.cancelStaleRuns(ctx, &activeBatch{runID: run, stagingBranch: branch, stagingSHA: sha})
		}
	}
	e.outbox = e.outbox[:0]
	for _, ob := range snapshot.TransitionOutbox {
		e.outbox = append(e.outbox, outboxEntry{
			t: Transition{
				Kind:          ob.Kind,
				PRs:           append([]int(nil), ob.PRs...),
				StagingBranch: ob.StagingBranch,
				RunID:         ob.RunID,
				LineagePath:   ob.LineagePath,
				Reason:        ob.Reason,
				EventID:       ob.EventID,
			},
			attempts: ob.Attempts,
		})
	}
	if current == nil {
		for _, m := range recovery.merged {
			e.recordLanded(ctx, e.restoreBatch(*m.batch, []forge.PullRequest{m.pr}), m.pr)
		}
	} else {
		e.logger.Info("queue checkpoint restored", "event", "checkpoint_restored", "format_version", snapshot.FormatVersion,
			"saved_active", len(snapshot.Active), "saved_pending", len(snapshot.Pending),
			"active_batches", len(e.active), "pending_batches", len(e.pending), "trees", len(e.trees), "outbox_events", len(e.outbox))
	}
	return nil
}

// Reattach only to work that independently passed checkpoint validation.
func (e *Engine) restoreHistory(raw json.RawMessage, merged []recoveredMerge) {
	e.history = journal{raw: raw}
	if len(raw) == 0 || e.traceLimit() <= 0 {
		return
	}
	if err := json.Unmarshal(raw, &e.history); err != nil {
		e.history = journal{}
		e.logger.Warn("could not restore history", "event", "history_unavailable")
		return
	}
	e.history.dirty = true // Apply the current retention limit on the next save.
	live := make(map[string]*activeBatch, len(e.active))
	for _, batch := range e.active {
		live[batch.stagingBranch] = batch
	}
	for _, tree := range e.trees {
		for _, leaf := range tree.held[tree.cursor:] {
			live[leaf.batch.stagingBranch] = leaf.batch
		}
	}
	for i := range e.history.Attempts {
		a := &e.history.Attempts[i]
		if !a.Ended.IsZero() {
			continue
		}
		if batch := live[a.Stage]; batch != nil && batch.stagingSHA == a.StagingSHA {
			batch.traceID = a.ID
			if len(batch.prs) > 0 && batch.releasedPR == batch.prs[0].Number && !batch.releasedAt.IsZero() {
				e.history.mark(a.ID, batch.prs[0], false, batch.releasedAt)
			}
		} else {
			a.Decision, a.Ended = "interrupted", e.now()
			// A stale suffix invalidates future work, not an observed merge.
			for _, m := range merged {
				b, pr := m.batch, m.pr
				if b.StagingBranch == a.Stage && b.StagingSHA == a.StagingSHA {
					e.history.mark(a.ID, pr, false, b.ReleasedAt)
					e.history.mark(a.ID, pr, true, a.Ended)
					// Like live landing, finish only on the last owned PR.
					// Earlier split siblings record their own merge facts.
					if len(b.PRs) != 1 || len(a.Members) == 0 || pr.MergeCommitSHA == "" {
						continue
					}
					last := a.Members[len(a.Members)-1]
					if b.PRs[0].Number == pr.Number && b.PRs[0].HeadSHA == pr.Head.Sha &&
						last.PR == pr.Number && last.SHA == pr.Head.Sha && last.MergedSHA == pr.MergeCommitSHA {
						a.Decision = "merged"
					}
				}
			}
		}
	}
}

func (e *Engine) discardSnapshotBranches(ctx context.Context, snapshot checkpoint.QueueSnapshot) {
	for _, batch := range snapshot.Active {
		e.deleteStagingBranch(ctx, batch.StagingBranch, batch.StagingSHA)
	}
	for _, tree := range snapshot.Trees {
		for _, leaf := range tree.Held {
			e.deleteStagingBranch(ctx, leaf.Batch.StagingBranch, leaf.Batch.StagingSHA)
		}
	}
}

func orNow(t, fallback time.Time) time.Time {
	if t.IsZero() {
		return fallback
	}
	return t
}

func phaseForOutcome(outcome string) string {
	switch outcome {
	case "success":
		return "waiting_merge"
	case "failure", "cancelled", "error":
		return "bisecting"
	default:
		return "waiting_gate"
	}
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
