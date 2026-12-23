package forge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// Gate requires every mandatory check and, if configured, one complete alternative.
type Gate struct {
	Signal   string
	required checks
	any      []checks
	optional map[string]bool
}

type checks map[string][]string

func (c *Client) GateRequirements() []string {
	return c.cfg.Gate.GateRequirements()
}

func (g *Gate) GateRequirements() []string {
	if g == nil {
		return nil
	}
	required := g.required.names()
	var alternatives []string
	for _, group := range g.any {
		alternatives = append(alternatives, strings.Join(group.names(), ","))
	}
	if len(alternatives) != 0 {
		required = append(required, strings.Join(alternatives, "|"))
	}
	return required
}

func (c checks) names() []string {
	var names []string
	for id, jobs := range c {
		if len(jobs) == 0 {
			names = append(names, id)
		}
		for _, job := range jobs {
			names = append(names, id+":"+job)
		}
	}
	slices.Sort(names)
	return names
}

func ParseGate(workflows, jobs, alternatives string) (*Gate, error) {
	workflows, jobs, alternatives = strings.TrimSpace(workflows), strings.TrimSpace(jobs), strings.TrimSpace(alternatives)
	if workflows == "" && jobs == "" && alternatives == "" {
		return nil, nil
	}
	g := &Gate{required: make(checks), optional: make(map[string]bool)}
	if workflows != "" {
		for id := range strings.SplitSeq(workflows, ",") {
			id = strings.TrimSpace(id)
			if id == "" || strings.ContainsAny(id, ":|") {
				return nil, errors.New("SHUNT_REQUIRED_WORKFLOWS expects comma-separated workflow IDs")
			}
			g.required[id] = nil
		}
	}
	if jobs != "" && !g.required.parse(jobs, true) {
		return nil, errors.New("SHUNT_REQUIRED_JOBS expects comma-separated workflow:job pairs")
	}
	if alternatives != "" {
		for raw := range strings.SplitSeq(alternatives, "|") {
			group := make(checks)
			if !group.parse(raw, false) {
				return nil, errors.New("SHUNT_GATE_ALTERNATIVES expects groups of workflows or workflow:job pairs")
			}
			for id := range group {
				_, required := g.required[id]
				g.optional[id] = !required
			}
			g.any = append(g.any, group)
		}
	}
	return g, nil
}

func (c checks) parse(raw string, requireJob bool) bool {
	for item := range strings.SplitSeq(raw, ",") {
		id, job, named := strings.Cut(item, ":")
		id, job = strings.TrimSpace(id), strings.TrimSpace(job)
		if id == "" || strings.Contains(item, "|") || (requireJob || named) && job == "" {
			return false
		}
		if named && !slices.Contains(c[id], job) {
			c[id] = append(c[id], job)
		} else if _, ok := c[id]; !ok {
			c[id] = nil
		}
	}
	return true
}

// Task rows appear lazily. Only a complete set of staging pushes can prove a gate.
func (c *Client) stagingRuns(ctx context.Context, path, sha, branch string) (map[string]workflowRun, error) {
	if sha == "" || branch == "" {
		return nil, errors.New("gate needs a staging commit and branch")
	}
	runs, err := listActions[workflowRun](ctx, c, path+"?head_sha="+url.QueryEscape(sha)+"&", runPageLimit, true)
	if err != nil {
		return nil, err
	}
	latest := make(map[string]workflowRun)
	seen := make(map[int64]bool)
	indices := make(map[int]bool)
	for _, run := range runs {
		event := stagingEvent(run.Event, run.TriggerEvent)
		if run.ID <= 0 || seen[run.ID] || run.CommitSHA == "" || run.PrettyRef == "" {
			return nil, errors.New("incomplete or duplicate workflow run")
		}
		seen[run.ID] = true
		if run.CommitSHA != sha || run.PrettyRef != branch {
			continue
		}
		if event == "" {
			return nil, errors.New("unknown staging event")
		}
		if event != "push" {
			continue
		}
		if run.Attempt < 0 || run.WorkflowID == "" || run.IndexInRepo <= 0 || indices[run.IndexInRepo] {
			return nil, errors.New("ambiguous staging run")
		}
		indices[run.IndexInRepo] = true
		if run.IndexInRepo > latest[run.WorkflowID].IndexInRepo {
			latest[run.WorkflowID] = run
		}
	}
	return latest, nil
}

type gateJob struct {
	RunID   int64 `json:"run_id"`
	Attempt int   `json:"attempt"`
	Name    string
	Status  string
}

func (c *Client) gateStatus(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	path := "/repos/" + repoPath(owner, repo) + "/actions/runs"
	latest, err := c.stagingRuns(ctx, path, sha, branch)
	if err != nil {
		return "", err
	}
	measureRuns(ctx, latest)
	g := c.cfg.Gate
	if latest[g.Signal].Status == "error" {
		return "infrastructure_error", nil
	}
	independent := make(map[string]workflowRun)
	for id, run := range latest {
		if !g.optional[id] && run.Status != "skipped" {
			independent[id] = run
		}
	}
	if status := aggregateStatus(independent); len(independent) != 0 && status != "success" {
		return status, nil
	}

	// Alternatives can share a workflow. Read its jobs at most once per poll.
	cache := make(map[int64]map[string]string)
	evaluate := func(group checks) (string, error) {
		status := "success"
		for id := range group {
			switch outcome := latest[id].Status; outcome {
			case "success":
			case "failure", "cancelled", "error":
				status = terminalOutcome(status, outcome)
			default:
				if status == "success" {
					status = ""
				}
			}
		}
		if status != "success" {
			return status, nil
		}
		for id, names := range group {
			if len(names) == 0 {
				continue
			}
			run := latest[id]
			if _, ok := cache[run.ID]; !ok {
				var jobs []gateJob
				if err := c.do(ctx, http.MethodGet, fmt.Sprintf("%s/%d/jobs", path, run.ID), nil, &jobs); err != nil {
					cache[run.ID] = nil
					return "", err
				}
				cache[run.ID] = currentJobs(ctx, run, jobs)
			}
			for _, name := range names {
				if cache[run.ID][name] != "success" {
					return "", nil
				}
			}
		}
		return "success", nil
	}
	if status, err := evaluate(g.required); err != nil || status != "success" || len(g.any) == 0 {
		return status, err
	}
	// Avoid job requests when the runs already prove an alternative.
	for _, group := range g.any {
		complete := true
		for id, jobs := range group {
			if len(jobs) != 0 || latest[id].Status != "success" {
				complete = false
				break
			}
		}
		if complete {
			return "success", nil
		}
	}
	// A single failed alternative cannot justify bisecting the batch.
	var lookupErr error
	result := "failure"
	for _, group := range g.any {
		status, err := evaluate(group)
		if err != nil {
			lookupErr = err
			continue
		}
		if status == "success" {
			return status, nil
		}
		if status == "" {
			result = ""
		} else if result != "" {
			result = terminalOutcome(result, status)
		}
	}
	if lookupErr != nil {
		return "", lookupErr
	}
	return result, nil
}

// Prefer error over cancellation over failure regardless of group order.
func terminalOutcome(current, next string) string {
	if current == "error" || next == "error" {
		return "error"
	}
	if current == "cancelled" || next == "cancelled" {
		return "cancelled"
	}
	return "failure"
}

func currentJobs(ctx context.Context, run workflowRun, jobs []gateJob) map[string]string {
	var evidence *RunEvidence
	if dst, ok := ctx.Value(evidenceKey{}).(evidenceTarget); ok && dst.runs != nil {
		for i := range *dst.runs {
			if (*dst.runs)[i].ID == run.ID {
				evidence = &(*dst.runs)[i]
				break
			}
		}
	}
	// Some servers expose the attempt only on the complete jobs array.
	attempt := run.Attempt
	for _, job := range jobs {
		if job.RunID != run.ID || job.Attempt < 1 || run.Attempt > 0 && job.Attempt > run.Attempt {
			if evidence != nil {
				evidence.Incomplete = true
			}
			return nil
		}
		attempt = max(attempt, job.Attempt)
	}
	statuses := make(map[string]string)
	for _, job := range jobs {
		if job.Attempt == attempt {
			status := job.Status
			switch status {
			case "success", "failure", "cancelled", "skipped", "error", "running", "waiting", "queued":
			default:
				status = "unknown"
			}
			if _, duplicate := statuses[job.Name]; duplicate {
				status = "ambiguous"
			}
			statuses[job.Name] = status
		}
	}
	if evidence != nil {
		evidence.Attempt = attempt
		evidence.Incomplete = evidence.Incomplete || len(statuses) > 64
		for name := range statuses {
			if len(name) > 256 {
				evidence.Incomplete = true
				break
			}
		}
		if !evidence.Incomplete {
			evidence.Jobs = statuses
		}
	}
	return statuses
}

func (c *Client) GatePolicy() string {
	if g := c.cfg.Gate; g != nil {
		return g.Signal
	}
	return ""
}

func (g *Gate) SetSignal(name string) error {
	if g != nil {
		if _, ok := g.required[name]; ok && name != "" {
			g.Signal = name
			return nil
		}
	}
	return errors.New("SHUNT_INFRA_WORKFLOW must name a mandatory workflow")
}
