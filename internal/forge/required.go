package forge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// RequiredChecks binds job names to workflow IDs, never to unrelated runs.
type RequiredChecks struct {
	jobs      map[string][]string
	groups    []map[string][]string
	optional  map[string]bool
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

// WithAlternatives accepts OR-separated groups of comma-separated checks.
func (r *RequiredChecks) WithAlternatives(raw string) (*RequiredChecks, error) {
	if strings.TrimSpace(raw) == "" {
		return r, nil
	}
	if r == nil {
		r = &RequiredChecks{jobs: make(map[string][]string)}
	}
	r.optional = make(map[string]bool)
	for group := range strings.SplitSeq(raw, "|") {
		checks := make(map[string][]string)
		for item := range strings.SplitSeq(group, ",") {
			id, job, named := strings.Cut(item, ":")
			id, job = strings.TrimSpace(id), strings.TrimSpace(job)
			if id == "" || named && job == "" {
				return nil, errors.New("empty workflow or job in SHUNT_GATE_ALTERNATIVES")
			}
			if _, mandatory := r.jobs[id]; !mandatory {
				r.optional[id] = true
			}
			if _, ok := checks[id]; !ok {
				checks[id] = nil
			}
			if named && !slices.Contains(checks[id], job) {
				checks[id] = append(checks[id], job)
			}
		}
		r.groups = append(r.groups, checks)
	}
	r.policy += fmt.Sprintf("|alternatives=%q", raw)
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
	next := actionPages[workflowRun](ctx, c, path+"?head_sha="+url.QueryEscape(sha), runPageLimit)
	var runs []workflowRun
	seen := make(map[int64]bool)
	indices := make(map[int]bool)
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
			if run.CommitSHA == sha && run.PrettyRef == branch {
				switch stagingEvent(run.Event, run.TriggerEvent) {
				case "":
					return "", errors.New("conflicting staging events")
				case "push":
					if err := run.checkFormat(runs); err != nil {
						return "", err
					}
					if indices[run.IndexInRepo] {
						return "", errors.New("ambiguous staging run index")
					}
					indices[run.IndexInRepo] = true
					runs = append(runs, run)
				}
			}
		}
		if c.cfg.StrictPagination && page.WorkflowRuns == nil {
			return "", errors.New("missing workflow run page")
		}
		if page.pageCounts {
			if page.more {
				continue
			}
			break
		}
		if len(seen) == page.TotalCount && (!c.cfg.StrictPagination || len(page.WorkflowRuns) == 0) {
			break
		}
		if len(page.WorkflowRuns) == 0 || len(seen) > page.TotalCount {
			return "", errors.New("inconsistent workflow run count")
		}
	}
	latest := latestRuns(runs, sha, branch)
	measureRuns(ctx, latest)
	required := c.cfg.Required
	independent := make(map[string]workflowRun)
	for name, run := range latest {
		if !required.optional[name] {
			independent[name] = run
		}
	}
	if status := aggregateStatus(independent); len(independent) != 0 && status != "success" {
		if status == "error" && latest[required.signal].Status == "error" {
			return "infrastructure_error", nil
		}
		return status, nil
	}
	cache := make(map[int64][]gateJob)
	evaluate := func(group map[string][]string) (string, error) {
		statuses := []string{"success"}
		add := func(status string) {
			if status == "skipped" {
				status = ""
			}
			statuses = append(statuses, status)
		}
		for workflow, names := range group {
			run := latest[workflow]
			if run.Status != "success" {
				add(run.Status)
				continue
			}
			if len(names) == 0 {
				continue
			}
			jobs, ok := cache[run.ID]
			if !ok {
				var err error
				jobs, err = c.runJobs(ctx, fmt.Sprintf("%s/%d", path, run.ID), nil)
				if err != nil {
					return "", err
				}
				if ctx.Value(evidenceKey{}) != nil {
					currentJobs(ctx, run, jobs)
				}
				cache[run.ID] = jobs
			}
			attempt := run.Attempt
			for _, job := range jobs {
				if job.RunID != run.ID || job.Attempt < 1 || run.Attempt > 0 && job.Attempt > run.Attempt {
					return "", nil
				}
				attempt = max(attempt, job.Attempt)
			}
			for _, name := range names {
				found := false
				for _, job := range jobs {
					if job.Name == name && job.Attempt == attempt {
						if found {
							return "", nil
						}
						add(job.Status)
						found = true
					}
				}
				if !found {
					add("")
				}
			}
		}
		return gateStatus(statuses), nil
	}
	if status, err := evaluate(required.jobs); err != nil || status != "success" {
		return status, err
	}
	if len(required.groups) == 0 {
		return "success", nil
	}
	// Only isolate a product failure if every alternative failed.
	priority := []string{"failure", "cancelled", "error", "", "running"}
	outcome := 0
	for _, group := range required.groups {
		status, err := evaluate(group)
		if err != nil || status == "success" {
			return status, err
		}
		rank := slices.Index(priority, status)
		if rank < 0 {
			rank = len(priority) - 1
		}
		outcome = max(outcome, rank)
	}
	return priority[outcome], nil
}

func (c *Client) runJobs(ctx context.Context, path string, before func() error) ([]gateJob, error) {
	var header http.Header
	data, _, err := c.requestChecked(ctx, http.MethodGet, path+"/jobs", nil, &header, before)
	if err != nil {
		return nil, err
	}
	var jobs []gateJob
	if err := json.Unmarshal(data, &jobs); err != nil {
		return nil, err
	}
	counts := header.Values("X-Total-Count")
	if hasNext(header) || len(counts) > 1 || len(counts) == 1 && counts[0] != strconv.Itoa(len(jobs)) {
		return nil, errors.New("incomplete workflow jobs")
	}
	return jobs, nil
}
