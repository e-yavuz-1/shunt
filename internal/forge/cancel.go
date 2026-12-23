package forge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

func (c *Client) CancelStaleRuns(ctx context.Context, owner, repo, branch, sha, bot, workflows string, record func(int64) error, finish func(error) error) error {
	return c.cancelRuns(ctx, owner, repo, branch, sha, bot, workflows, 0, record, finish)
}

var ErrIneligibleRun = errors.New("not an active Shunt staging run")
var ErrNoStagingRuns = fmt.Errorf("%w: no matching staging branch", ErrIneligibleRun)

// CancelSelectedRun records the operator decision before sending the one allowed POST.
func (c *Client) CancelSelectedRun(ctx context.Context, owner, repo, branch, sha, bot, workflows string, id int64, record func() error) error {
	if id <= 0 || record == nil || bot == "" || sha == "" || branch == "" {
		return ErrIneligibleRun
	}
	return c.cancelRuns(ctx, owner, repo, branch, sha, bot, workflows, id, func(int64) error { return record() }, nil)
}

func (c *Client) cancellationRuns(ctx context.Context, owner, repo, sha string, requireCount bool) ([]workflowRun, error) {
	path := "/repos/" + repoPath(owner, repo) + "/actions/runs?head_sha=" + url.QueryEscape(sha) + "&"
	return listActions[workflowRun](ctx, c, path, runPageLimit, requireCount)
}

func (c *Client) cancelRuns(ctx context.Context, owner, repo, branch, sha, bot, workflows string, id int64, record func(int64) error, finish func(error) error) error {
	// Cleanup may retire a finished stage without sending a cancellation.
	runs, err := c.cancellationRuns(ctx, owner, repo, sha, id == 0)
	if err != nil {
		return err
	}
	var submitted, visible, finishedPush bool
	for _, run := range runs {
		if run.CommitSHA == sha && run.PrettyRef == branch {
			visible = true
		}
		if run.ID <= 0 || (id != 0 && run.ID != id) || run.CommitSHA != sha || run.PrettyRef != branch || run.TriggerUser.Login != bot ||
			run.Event != "push" || run.TriggerEvent != "push" {
			continue
		}
		switch run.Status {
		case "success", "failure", "error", "skipped", "cancelled":
			finishedPush = true
		}
		for name := range strings.SplitSeq(workflows, ",") {
			if run.WorkflowID == "" || run.WorkflowID != strings.TrimSpace(name) {
				continue
			}
			switch run.Status {
			case "success", "failure", "error", "skipped", "cancelled":
				continue
			case "waiting", "running", "queued":
				if run.Attempt > 1 {
					return ErrIneligibleRun
				}
			default:
				return ErrIneligibleRun
			}
			path := fmt.Sprintf("/repos/%s/actions/runs/%d", repoPath(owner, repo), run.ID)
			var jobs []struct {
				RunID   int64 `json:"run_id"`
				Attempt int   `json:"attempt"`
			}
			if err := c.do(ctx, http.MethodGet, path+"/jobs", nil, &jobs); err != nil {
				return err
			}
			original := len(jobs) > 0
			for _, job := range jobs {
				original = original && job.RunID == run.ID && job.Attempt == 1
			}
			if !original {
				return ErrIneligibleRun
			}
			if record != nil {
				if err := record(run.ID); err != nil {
					return err
				}
			}
			err := c.do(ctx, http.MethodPost, path+"/cancel", nil, nil)
			if finish != nil {
				if saveErr := finish(err); saveErr != nil {
					return errors.Join(err, saveErr)
				}
			}
			if err != nil || id != 0 {
				return err
			}
			submitted = true
			break
		}
	}
	if id == 0 && !visible {
		return ErrNoStagingRuns
	}
	// Submitted cancellations retain their durable guard until confirmation.
	// Without an intent, cleanup itself must wait for the entire stage.
	if id != 0 || !submitted && (!finishedPush || stageRunning(runs, branch, sha)) {
		return ErrIneligibleRun
	}
	return nil
}

func stageRunning(runs []workflowRun, branch, sha string) bool {
	for _, run := range runs {
		if run.CommitSHA != sha || run.PrettyRef == "" || run.ID <= 0 {
			return true
		}
		if run.PrettyRef != branch {
			continue
		}
		switch run.Status {
		case "success", "failure", "error", "skipped", "cancelled":
		default:
			return true
		}
	}
	return false
}

func (c *Client) VerifyMissingRun(ctx context.Context, owner, repo, branch, sha string, id int64) error {
	runs, err := c.cancellationRuns(ctx, owner, repo, sha, true)
	if err != nil {
		return err
	}
	if stageRunning(runs, branch, sha) {
		return ErrIneligibleRun
	}
	seen := make(map[int64]bool)
	for _, run := range runs {
		if run.CommitSHA != sha || run.ID == id || run.ID <= 0 || seen[run.ID] {
			return ErrIneligibleRun
		}
		seen[run.ID] = true
	}
	return nil
}

// CancellationResult inspects the selected attempt without repeating a POST.
func (c *Client) CancellationResult(ctx context.Context, owner, repo, branch, sha string, id int64) (string, error) {
	runs, err := c.cancellationRuns(ctx, owner, repo, sha, true)
	if err != nil {
		return "", err
	}
	for _, run := range runs {
		if run.ID == id && run.CommitSHA == sha && run.PrettyRef == branch {
			var result string
			switch run.Status {
			case "cancelled":
				result = "cancelled"
			case "success", "failure", "error", "skipped":
				result = "completed"
			default:
				return "active", nil
			}
			if stageRunning(runs, branch, sha) {
				return result + "_waiting", nil
			}
			return result, nil
		}
	}
	return "unknown", nil
}

func (c *Client) StageBusy(ctx context.Context, owner, repo, branch, sha string) (bool, error) {
	path := "/repos/" + repoPath(owner, repo) + "/actions/runs?branch=" + url.QueryEscape(branch) + "&"
	runs, err := listActions[workflowRun](ctx, c, path, runPageLimit, true)
	if err != nil {
		return false, err
	}
	if len(runs) == 0 {
		return false, ErrNoStagingRuns
	}
	seen := make(map[int64]bool)
	for _, run := range runs {
		if run.ID <= 0 || seen[run.ID] || run.PrettyRef != branch || run.CommitSHA == "" || sha != "" && run.CommitSHA != sha {
			return false, ErrIneligibleRun
		}
		seen[run.ID] = true
		switch run.Status {
		case "success", "failure", "error", "skipped", "cancelled":
		default:
			return true, nil
		}
	}
	return false, nil
}
