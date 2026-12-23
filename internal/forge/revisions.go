package forge

import (
	"context"
	"errors"
	"net/http"
	"net/url"
)

// BranchSHA reads the live tip, including advances outside the queue.
func (c *Client) BranchSHA(ctx context.Context, owner, repo, branch string) (string, error) {
	var result struct {
		Name   string
		Commit struct{ ID string }
	}
	path := "/repos/" + repoPath(owner, repo) + "/branches/" + url.PathEscape(branch)
	if err := c.do(ctx, http.MethodGet, path, nil, &result); err != nil {
		return "", err
	}
	if result.Name != branch || result.Commit.ID == "" {
		return "", errors.New("missing branch revision")
	}
	return result.Commit.ID, nil
}

// VerifyMissingStage requires a readable repository, a missing ref and a
// complete, empty run list before accepting an operator's confirmation.
func (c *Client) VerifyMissingStage(ctx context.Context, owner, repo, base, branch string) error {
	if _, err := c.BranchSHA(ctx, owner, repo, base); err != nil {
		return err
	}
	path := "/repos/" + repoPath(owner, repo) + "/branches/" + url.PathEscape(branch)
	if _, err := c.doRaw(ctx, http.MethodGet, path, nil); !errors.Is(err, ErrNotFound) {
		if err != nil {
			return err
		}
		return ErrIneligibleRun
	}
	_, err := c.StageBusy(ctx, owner, repo, branch, "")
	if err == ErrNoStagingRuns {
		return nil
	}
	if err != nil {
		return err
	}
	return ErrIneligibleRun
}

// FirstParent identifies the base immediately before a native merge.
func (c *Client) FirstParent(ctx context.Context, owner, repo, sha string) (string, error) {
	var result struct {
		SHA     string
		Parents []struct{ SHA string }
	}
	path := "/repos/" + repoPath(owner, repo) + "/git/commits/" + url.PathEscape(sha)
	if err := c.do(ctx, http.MethodGet, path, nil, &result); err != nil {
		return "", err
	}
	if result.SHA != sha || len(result.Parents) == 0 || result.Parents[0].SHA == "" {
		return "", errors.New("missing merge parent")
	}
	return result.Parents[0].SHA, nil
}
