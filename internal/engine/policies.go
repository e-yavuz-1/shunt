package engine

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
)

func schedule(ctx context.Context, fc ForgeAPI, owner, repo, base string, n int) (forge.AutomergeState, error) {
	if f, ok := fc.(interface {
		ScheduleForBase(context.Context, string, string, string, int) (forge.AutomergeState, error)
	}); ok {
		return f.ScheduleForBase(ctx, owner, repo, base, n)
	}
	return fc.AutomergeState(ctx, owner, repo, n)
}

func (e *Engine) gatePolicy() string {
	if fc, ok := e.fc.(interface{ GatePolicy() string }); ok {
		return fc.GatePolicy()
	}
	return ""
}

// A failed setup has no workflow to inspect later. Clean up even if the
// engine was stopped during setup. Store writes still require the lease.
func (e *Engine) releaseUnused(ctx context.Context, branch string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var probeErr error
	if o := e.holds.Outage; o != nil && o.Probe == branch {
		_, probeErr = e.cfg.Holds.WithContext(ctx).Budget(e.holdQueue(), e.gatePolicy(), branch, "retired", e.now())
	}
	_, slotErr := e.capacity(ctx, "", nil, nil)
	return errors.Join(probeErr, slotErr)
}

func (e *Engine) recoverSlots(ctx context.Context) error {
	if e.orphanChecks == nil {
		s := e.cfg.Holds.WithContext(ctx)
		slots, err := s.RecoverReservations(e.holdQueue())
		if err != nil {
			return err
		}
		if o := e.holds.Outage; o != nil && o.Probe != "" {
			state, err := s.ReadOwned(e.holdQueue())
			if err != nil {
				return err
			}
			e.holds.Outage = state.Outage
		}
		e.orphanChecks = slots
		e.capacityDirty = true
	}
	for _, a := range e.active {
		if a.outcome == "" {
			delete(e.orphanChecks, a.stagingBranch)
		}
	}
	for branch, at := range e.orphanChecks {
		if e.holds.Resolved[branch] == "" && e.now().Before(at.Add(30*time.Second)) {
			continue
		}
		if busy, err := e.stageBusy(ctx, branch, ""); busy || err != nil {
			e.orphanChecks[branch] = e.now()
			continue
		}
		delete(e.orphanChecks, branch)
		e.capacityDirty = true
	}
	return nil
}

func (e *Engine) stageBusy(ctx context.Context, branch, sha string) (bool, error) {
	f, ok := e.fc.(interface {
		StageBusy(context.Context, string, string, string, string) (bool, error)
	})
	if !ok {
		return false, errors.New("test capacity requires run lookup")
	}
	busy, err := f.StageBusy(ctx, e.cfg.Owner, e.cfg.Repo, branch, sha)
	if confirmed := e.holds.Resolved[branch]; confirmed != "" && (sha == "" || sha == confirmed) && err == forge.ErrNoStagingRuns {
		return false, nil
	}
	return busy, err
}

func (e *Engine) capacity(ctx context.Context, branch string, refs []gitops.MergedRef, replacing *activeBatch) (bool, error) {
	s := e.cfg.Holds
	if branch != "" && len(e.orphanChecks) > 0 {
		return false, nil
	}
	if replacing != nil {
		if busy, err := e.stageBusy(ctx, replacing.stagingBranch, replacing.stagingSHA); busy || err != nil {
			return false, err
		}
	}
	if s == nil || s.MaxTests == 0 {
		e.capacityDirty = false
		return true, nil
	}
	live := make(map[string]bool)
	for name := range e.orphanChecks {
		live[name] = true
	}
	for _, a := range e.active {
		if a != replacing && a.outcome == "" {
			live[a.stagingBranch] = true
		}
	}
	key := ""
	if branch != "" && s.RetryBudget > 0 {
		key = fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprint(e.holdQueue(), refs))))
	}
	ok, err := s.WithContext(ctx).Reserve(e.holdQueue(), branch, key, live, e.now())
	e.capacityDirty = err != nil || ok || len(live) > len(e.active)
	return ok, err
}

func groupID(refs []gitops.MergedRef) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprint(refs))))
}

func (e *Engine) reserveProbe(ctx context.Context, branch string, refs []gitops.MergedRef, replacing *activeBatch) (bool, error) {
	o := e.holds.Outage
	if o != nil && (e.now().Before(o.Until) || o.Until.IsZero() && e.now().Before(o.RetryAt) && o.Attempts[groupID(refs)]) {
		return false, nil
	}
	if o != nil && o.Probe != "" {
		for _, a := range e.active {
			if a.stagingBranch == o.Probe && a != replacing {
				return false, nil
			}
		}
		// A restarted queue may no longer have the probe in memory.
		if busy, err := e.stageBusy(ctx, o.Probe, ""); busy || err != nil {
			return false, err
		}
		if _, err := e.cfg.Holds.WithContext(ctx).Budget(e.holdQueue(), e.gatePolicy(), o.Probe, "retired", e.now()); err != nil {
			return false, err
		}
		o.Probe = ""
	}
	if ok, err := e.capacity(ctx, branch, refs, replacing); err != nil || !ok {
		return false, err
	}
	if o != nil && !o.Until.IsZero() && e.cfg.Holds.MaxTests > 0 {
		ok, err := e.cfg.Holds.WithContext(ctx).Budget(e.holdQueue(), e.gatePolicy(), branch, "", e.now())
		if ok && err == nil {
			o.Probe = branch
		}
		return ok, err
	}
	return true, nil
}

// Custom stagers do not expose a pre-push hook. Mark them before entry.
func (e *Engine) buildStage(ctx context.Context, branch string, refs []gitops.MergedRef, replacing *activeBatch) (string, int, error) {
	s, o := e.cfg.Holds, e.holds.Outage
	slot := s != nil && s.MaxTests > 0
	probe := s != nil && o != nil && !o.Until.IsZero()
	checkpoint := replacing != nil && e.cfg.Checkpoint != nil
	initial := replacing == nil && !slot && e.cfg.GateTimeout > 0
	if slot || probe || checkpoint || initial {
		mark := func() error {
			if slot {
				return s.WithContext(ctx).BeginPush(e.holdQueue(), branch)
			}
			if initial {
				// The first candidate has no active batch to carry a retry guard.
				e.guardInitialPush(branch, refs)
				if e.cfg.Checkpoint != nil {
					if err := e.saveCheckpoint(ctx); err != nil {
						return err
					}
				}
				if !probe {
					return nil
				}
			}
			// A lost lease can prevent the end-of-tick checkpoint after push.
			if checkpoint {
				replacing.retryBranch = branch
				err := e.saveCheckpoint(ctx)
				replacing.retryBranch = ""
				if err != nil || !probe {
					return err
				}
			}
			// Without slots, reserve only at the push boundary.
			ok, err := s.WithContext(ctx).Budget(e.holdQueue(), e.gatePolicy(), branch, "", e.now())
			if err != nil {
				return err
			}
			if !ok {
				return errors.New("probe no longer available")
			}
			o.Probe = branch
			return nil
		}
		if _, ok := e.st.(*gitops.Stager); ok {
			ctx = gitops.BeforePush(ctx, mark)
		} else if err := mark(); err != nil {
			if initial {
				e.recovering = nil
			}
			return "", 0, fmt.Errorf("%w: %w", gitops.ErrBeforePush, err)
		}
	}
	sha, conflict, err := e.st.BuildStaging(ctx, e.cfg.Base, branch, refs)
	if initial && (err == nil || conflict > 0 || errors.Is(err, gitops.ErrBeforePush)) {
		e.recovering = nil
	}
	return sha, conflict, err
}

func (e *Engine) guardInitialPush(branch string, refs []gitops.MergedRef) {
	a := checkpoint.ActiveBatchSnapshot{StagingBranch: branch, RetryBranch: branch, BaseGeneration: e.baseGen}
	for _, ref := range refs {
		a.PRs = append(a.PRs, checkpoint.PullRequestSnapshot{Number: ref.PR, HeadSHA: ref.HeadSHA})
	}
	e.recovering = []checkpoint.ActiveBatchSnapshot{a}
}
