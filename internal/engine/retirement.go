package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

type retiredStage struct {
	branch, sha string
	retries     int
	next        time.Time
}

// Only retry deletes of branches we can still identify as our own.
func (e *Engine) retireStage(ctx context.Context, stage retiredStage) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if reader, ok := e.fc.(branchReader); ok {
		prefix := e.cfg.StagingBranch + "-"
		var stamp int64
		var seq int
		if _, err := fmt.Sscanf(strings.TrimPrefix(stage.branch, prefix), "%d-%d", &stamp, &seq); err != nil ||
			stage.branch != fmt.Sprintf("%s%d-%d", prefix, stamp, seq) || seq < 1 ||
			stage.sha == "" || stage.branch == e.cfg.Base {
			return
		}
		for _, active := range e.active {
			if stage.branch == active.stagingBranch {
				return
			}
		}
		tip, err := reader.BranchSHA(ctx, e.cfg.Owner, e.cfg.Repo, stage.branch)
		if err != nil {
			e.retryRetirement(stage, err)
			return
		}
		if tip != stage.sha || e.cfg.Holds != nil && e.cfg.Holds.OtherQueueUses(e.holdQueue(), stage.branch) {
			return
		}
	} else if stage.retries > 0 {
		return
	}
	if err := e.fc.DeleteBranch(ctx, e.cfg.Owner, e.cfg.Repo, stage.branch); err != nil {
		e.retryRetirement(stage, err)
	}
}

func (e *Engine) retryRetirement(stage retiredStage, err error) {
	if errors.Is(err, forge.ErrNotFound) {
		return
	}
	e.logger.Warn("staging cleanup failed", "branch", stage.branch, "retry", stage.retries, "error", err)
	if stage.retries < 3 {
		stage.next = e.now().Add((30 * time.Second) << stage.retries)
		stage.retries++
		e.rememberRetirement(stage)
	}
}

func (e *Engine) rememberRetirement(stage retiredStage) {
	if _, ok := e.fc.(branchReader); !ok {
		return
	}
	if len(e.retired) >= 256 {
		e.logger.Warn("staging cleanup backlog full", "branch", stage.branch)
		return
	}
	e.retired = append(e.retired, stage)
}

// Recover at most one interrupted or failed cleanup per leader tick.
func (e *Engine) retireOne(ctx context.Context) {
	for i, stage := range e.retired {
		if !e.now().Before(stage.next) {
			e.retired = append(e.retired[:i], e.retired[i+1:]...)
			e.retireStage(ctx, stage)
			return
		}
	}
}
