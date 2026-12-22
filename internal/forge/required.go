package forge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// RequiredChecks binds job names to workflow IDs, never to unrelated runs.
type RequiredChecks struct {
	jobs      map[string][]string
	policy    string
	signal    string
	Threshold int
	Cooldown  time.Duration
}

func ParseRequiredChecks(workflows, jobs string) (*RequiredChecks, error) {
	workflows, jobs = strings.TrimSpace(workflows), strings.TrimSpace(jobs)
	if workflows == "" && jobs == "" {
		return nil, nil
	}
	r := &RequiredChecks{jobs: make(map[string][]string)}
	if workflows != "" {
		for name := range strings.SplitSeq(workflows, ",") {
			name = strings.TrimSpace(name)
			if name == "" || strings.Contains(name, ":") {
				return nil, errors.New("SHUNT_REQUIRED_WORKFLOWS expects comma-separated workflow IDs")
			}
			r.jobs[name] = nil
		}
	}
	if jobs != "" {
		for pair := range strings.SplitSeq(jobs, ",") {
			name, job, _ := strings.Cut(pair, ":")
			name, job = strings.TrimSpace(name), strings.TrimSpace(job)
			if name == "" || job == "" {
				return nil, errors.New("SHUNT_REQUIRED_JOBS expects comma-separated workflow:job pairs")
			}
			if !slices.Contains(r.jobs[name], job) {
				r.jobs[name] = append(r.jobs[name], job)
			}
		}
	}
	var names, pairs []string
	for name, required := range r.jobs {
		if len(required) == 0 {
			names = append(names, name)
		}
		for _, job := range required {
			pairs = append(pairs, name+":"+job)
		}
	}
	slices.Sort(names)
	slices.Sort(pairs)
	r.policy = fmt.Sprintf("%q:%q", strings.Join(names, ","), strings.Join(pairs, ","))
	return r, nil
}

func (r *RequiredChecks) WithInfrastructure(signal string, threshold int, cooldown time.Duration) (*RequiredChecks, error) {
	if signal == "" || strings.ContainsAny(signal, ",:") || threshold < 2 || cooldown <= 0 {
		return nil, errors.New("invalid infrastructure workflow, threshold or cooldown")
	}
	if r == nil {
		r = &RequiredChecks{jobs: make(map[string][]string)}
	}
	if _, ok := r.jobs[signal]; !ok {
		r.jobs[signal] = nil
	}
	r.signal, r.Threshold, r.Cooldown = signal, threshold, cooldown
	r.policy += fmt.Sprintf("|infra=%q", signal)
	return r, nil
}

func (c *Client) GatePolicy() string {
	if c.cfg.Required == nil {
		return ""
	}
	return c.cfg.Required.policy
}

// Task rows materialize lazily and cannot prove that a required run is complete.
func (c *Client) requiredStatus(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	if sha == "" || branch == "" {
		return "", errors.New("required checks need a staging commit and branch")
	}
	path := "/repos/" + repoPath(owner, repo) + "/actions/runs"
	next := pages[runsResponse](ctx, c, path+"?head_sha="+url.QueryEscape(sha), runPageLimit)
	var runs []workflowRun
	seen := make(map[int64]bool)
	total := -1
	for {
		page, err := next()
		if err != nil {
			return "", err
		}
		if total < 0 {
			total = page.TotalCount
		}
		if total != page.TotalCount {
			return "", errors.New("workflow run count changed during pagination")
		}
		for _, run := range page.WorkflowRuns {
			if run.ID <= 0 || seen[run.ID] || run.IndexInRepo <= 0 || run.WorkflowID == "" || run.Event == "" || run.CommitSHA == "" || run.PrettyRef == "" {
				return "", errors.New("incomplete or duplicate workflow run")
			}
			seen[run.ID] = true
			if run.Event == "push" {
				runs = append(runs, run)
			}
		}
		if len(seen) == page.TotalCount {
			break
		}
		if len(page.WorkflowRuns) == 0 || len(seen) > page.TotalCount {
			return "", errors.New("inconsistent workflow run count")
		}
	}
	latest := latestRuns(runs, sha, branch)
	if status := aggregateStatus(latest); status != "success" {
		if status == "error" && latest[c.cfg.Required.signal].Status == "error" {
			return "infrastructure_error", nil
		}
		return status, nil
	}
	for workflow, names := range c.cfg.Required.jobs {
		run := latest[workflow]
		if run.Status != "success" {
			return "", nil
		}
		if len(names) == 0 {
			continue
		}
		// Forgejo returns the complete job array for one run.
		var jobs []struct {
			RunID   int64  `json:"run_id"`
			Name    string `json:"name"`
			Status  string `json:"status"`
			Attempt int    `json:"attempt"`
		}
		if err := c.do(ctx, http.MethodGet, fmt.Sprintf("%s/%d/jobs", path, run.ID), nil, &jobs); err != nil {
			return "", err
		}
		for _, name := range names {
			found := false
			for _, job := range jobs {
				if job.Name == name {
					if job.RunID != run.ID || job.Attempt < 1 || job.Status != "success" {
						return "", nil
					}
					found = true
				}
			}
			if !found {
				return "", nil
			}
		}
	}
	return "success", nil
}
