package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/mq/checkpoint"
)

type retiredStage = checkpoint.RetiredStage

// Only retry deletes of branches we can still identify as our own.
func (e *Engine) retireStage(ctx context.Context, stage retiredStage) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if reader, ok := e.fc.(branchReader); ok {
		prefix := e.cfg.StagingBranch + "-"
		var stamp int64
		var seq int
		if _, err := fmt.Sscanf(strings.TrimPrefix(stage.Branch, prefix), "%d-%d", &stamp, &seq); err != nil ||
			stage.Branch != fmt.Sprintf("%s%d-%d", prefix, stamp, seq) || seq < 1 ||
			stage.SHA == "" || stage.Branch == e.cfg.Base {
			return
		}
		for _, active := range e.active {
			if stage.Branch == active.stagingBranch {
				return
			}
		}
		tip, err := reader.BranchSHA(ctx, e.cfg.Owner, e.cfg.Repo, stage.Branch)
		if err != nil {
			e.retryRetirement(stage, err)
			return
		}
		if tip != stage.SHA || e.cfg.Holds != nil && e.cfg.Holds.OtherQueueUses(e.holdQueue(), stage.Branch) {
			return
		}
	} else if stage.Retries > 0 {
		return
	}
	if err := e.fc.DeleteBranch(ctx, e.cfg.Owner, e.cfg.Repo, stage.Branch); err != nil {
		e.retryRetirement(stage, err)
	}
}

func (e *Engine) retryRetirement(stage retiredStage, err error) {
	if errors.Is(err, forge.ErrNotFound) {
		return
	}
	e.logger.Warn("staging cleanup failed", "branch", stage.Branch, "retry", stage.Retries, "error", err)
	if stage.Retries < 3 {
		stage.Next = e.now().Add((30 * time.Second) << stage.Retries)
		stage.Retries++
		e.rememberRetirement(stage)
	}
}

func (e *Engine) rememberRetirement(stage retiredStage) {
	if _, ok := e.fc.(branchReader); !ok || stage.SHA == "" || stage.Branch == "" {
		return
	}
	if len(e.retired) >= 256 {
		e.logger.Warn("staging cleanup backlog full", "branch", stage.Branch)
		return
	}
	e.retired = append(e.retired, stage)
}

// Recover at most one interrupted or failed cleanup per leader tick.
func (e *Engine) retireOne(ctx context.Context) {
	for i, stage := range e.retired {
		if !e.now().Before(stage.Next) {
			e.retired = append(e.retired[:i], e.retired[i+1:]...)
			e.retireStage(ctx, stage)
			return
		}
	}
}
