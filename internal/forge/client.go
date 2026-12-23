// Package forge is a minimal Forgejo (Gitea-compatible) API client covering
// exactly what the merge queue needs: discovering auto-merge PRs, driving the
// required status check, merging, and reading gate-CI results.
package forge

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

var (
	ErrNotFound    = errors.New("forge: not found")
	ErrUnavailable = errors.New("forge: unavailable")
	ErrRateLimited = errors.New("forge: rate limited")
)

// UnavailableError reports that the client is temporarily quieting requests
// after an outage or rate-limit response.
type UnavailableError struct {
	Cause   error
	RetryAt time.Time
}

func (e *UnavailableError) Error() string {
	if e.RetryAt.IsZero() {
		return ErrUnavailable.Error()
	}
	return fmt.Sprintf("%s until %s", ErrUnavailable, e.RetryAt.Format(time.RFC3339Nano))
}

func (e *UnavailableError) Unwrap() []error {
	if e.Cause == nil {
		return []error{ErrUnavailable}
	}
	return []error{ErrUnavailable, e.Cause}
}

// Config controls process-wide request limiting and per-client resilience.
type Config struct {
	ScheduleActors *ScheduleRules

	HoldComments bool

	Gate          *Gate
	RatePerSecond float64
	RateBurst     int
	RetryInitial  time.Duration
	RetryMax      time.Duration
	RetryAttempts int
	OutageInitial time.Duration
	OutageMax     time.Duration
}

// DefaultConfig returns the forge client runtime defaults.
func DefaultConfig() Config {
	return Config{
		RatePerSecond: 2,
		RateBurst:     4,
		RetryInitial:  250 * time.Millisecond,
		RetryMax:      2 * time.Second,
		RetryAttempts: 3,
		OutageInitial: 15 * time.Second,
		OutageMax:     5 * time.Minute,
	}
}

// Validate reports whether c has usable resilience settings.
func (c Config) Validate() error {
	if c.RatePerSecond <= 0 || math.IsNaN(c.RatePerSecond) || math.IsInf(c.RatePerSecond, 0) {
		return errors.New("forge rate per second must be positive")
	}
	if c.RateBurst < 1 {
		return errors.New("forge rate burst must be at least one")
	}
	if c.RetryInitial <= 0 || c.RetryMax <= 0 || c.RetryInitial > c.RetryMax {
		return errors.New("forge retry durations must be positive and ordered")
	}
	if c.RetryAttempts < 0 {
		return errors.New("forge retry attempts must not be negative")
	}
	if c.OutageInitial <= 0 || c.OutageMax <= 0 || c.OutageInitial > c.OutageMax {
		return errors.New("forge outage durations must be positive and ordered")
	}
	return nil
}

type Client struct {
	background bool
	catalog    atomic.Pointer[labelCatalog]
	smallPages atomic.Bool

	apiBase      string
	instanceBase string
	token        string
	http         *http.Client
	cfg          Config
	limiter      *tokenBucket
	outage       outageCircuit
}

func New(instanceURL, token string) *Client {
	return newClient(instanceURL, token, DefaultConfig())
}

// NewWithConfig creates a client with cfg.
func NewWithConfig(instanceURL, token string, cfg Config) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return newClient(instanceURL, token, cfg), nil
}

func newClient(instanceURL, token string, cfg Config) *Client {
	instanceBase := strings.TrimRight(instanceURL, "/")
	return &Client{
		apiBase:      instanceBase + "/api/v1",
		instanceBase: instanceBase,
		token:        token,
		http:         &http.Client{Timeout: 30 * time.Second},
		cfg:          cfg,
		limiter:      sharedLimiter(cfg),
		outage: outageCircuit{
			backoff: cfg.OutageInitial,
		},
	}
}

type PullRequest struct {
	Mergeable      *bool  `json:"mergeable,omitempty"`
	MergeCommitSHA string `json:"merge_commit_sha,omitempty"`

	Body   string  `json:"body,omitempty"`
	Labels []label `json:"labels,omitempty"`
	Number int     `json:"number"`
	Title  string  `json:"title"`
	State  string  `json:"state"`
	Merged bool    `json:"merged"`
	Head   struct {
		Sha string `json:"sha"`
		Ref string `json:"ref"`
	} `json:"head"`
	Base struct {
		Ref string `json:"ref"`
	} `json:"base"`
}

type IssueComment struct {
	ID   int64  `json:"id"`
	Body string `json:"body"`
	User struct {
		UserName  string `json:"username"`
		Login     string `json:"login"`
		LoginName string `json:"login_name"`
	} `json:"user"`
}

type AutomergeState struct {
	Reason    string
	HeadSHA   string
	Scheduled bool
	UpdatedAt time.Time
}

// Review is the subset of a pull-request review that shunt's admission gate
// needs. Official is computed by Forgejo (reviewer in the approvals whitelist
// or with write access when no rule exists); Stale marks a review made before
// the head commit changed; Dismissed means an admin dismissed it.
type Review struct {
	State     string `json:"state"` // APPROVED | REQUEST_CHANGES | REQUEST_REVIEW | COMMENT | PENDING
	Official  bool   `json:"official"`
	Dismissed bool   `json:"dismissed"`
	Stale     bool   `json:"stale"`
}

// ScheduleAutomergeResult captures the outcome of a ScheduleAutomerge attempt.
type ScheduleAutomergeResult struct {
	// Eligible is true when Forgejo accepted the schedule request.
	// false means Forgejo rejected it (e.g., missing approvals, conflicts).
	Eligible bool
}

type CommitStatus struct {
	ID          int64     `json:"id"`
	Status      string    `json:"status"`
	Description string    `json:"description"`
	Context     string    `json:"context"`
	CreatedAt   time.Time `json:"created_at"`
}

type timelineComment struct {
	Body string `json:"body"`
	User struct {
		Login string `json:"login"`
	} `json:"user"`

	ID        int64     `json:"id"`
	Type      string    `json:"type"`
	CreatedAt time.Time `json:"created_at"`
}

type workflowTask struct {
	Name         string `json:"name"`
	ID           int64  `json:"id"`
	TriggerEvent string `json:"trigger_event"`

	HeadSHA    string `json:"head_sha"`
	HeadBranch string `json:"head_branch"`
	RunNumber  int    `json:"run_number"`
	WorkflowID string `json:"workflow_id"`
	Status     string `json:"status"`
	Event      string `json:"event"`
	HTMLURL    string `json:"html_url"`
	TargetURL  string `json:"target_url"`
}

type tasksResponse = actionPage[workflowTask]

type workflowRun struct {
	Started json.RawMessage `json:"started_at,omitempty"`
	Stopped json.RawMessage `json:"stopped_at,omitempty"`

	TriggerEvent string `json:"trigger_event"`
	TriggerUser  struct {
		Login string `json:"login"`
	} `json:"trigger_user"`

	ID          int64  `json:"id"`
	Attempt     int    `json:"run_attempt"`
	Event       string `json:"event"`
	CommitSHA   string `json:"commit_sha"`
	PrettyRef   string `json:"prettyref"`
	IndexInRepo int    `json:"index_in_repo"`
	WorkflowID  string `json:"workflow_id"`
	Status      string `json:"status"`
	HTMLURL     string `json:"html_url"`
}

type runsResponse = actionPage[workflowRun]

type actionPage[T any] struct {
	TotalCount   int `json:"total_count"`
	WorkflowRuns []T `json:"workflow_runs"`
}

const taskPageLimit = 100
const runPageLimit = 50
const issuePageLimit = 50

func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	data, _, err := c.request(ctx, method, path, body)
	if err != nil {
		return err
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

func (c *Client) doRaw(ctx context.Context, method, path string, body any) ([]byte, error) {
	data, status, err := c.request(ctx, method, path, body)
	if status == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %s %s", ErrNotFound, method, path)
	}
	if err != nil {
		return nil, err
	}
	return data, nil
}

type releaseHead struct {
	number int
	sha    string
}

// WithReleaseHead allows early rejection, never early approval.
func WithReleaseHead(ctx context.Context, pr PullRequest) context.Context {
	return context.WithValue(ctx, releaseHead{}, releaseHead{pr.Number, pr.Head.Sha})
}

var ErrSharedHead = errors.New("forge: another open pull request shares the head")

// ListOpenPRs returns open PRs, optionally filtered to those targeting base.
func (c *Client) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]PullRequest, error) {
	limit := 50
	if base == "" && !c.smallPages.Load() {
		limit = 100
	}
	target, _ := ctx.Value(releaseHead{}).(releaseHead)
	var out []PullRequest
	seen := make(map[int]bool)
	for page := 1; ; page++ {
		var prs []PullRequest
		path := fmt.Sprintf("/repos/%s/pulls?state=open&limit=%d&page=%d", repoPath(owner, repo), limit, page)
		if err := c.do(ctx, http.MethodGet, path, nil, &prs); err != nil {
			var status *httpStatusError
			if page == 1 && limit == 100 && errors.As(err, &status) && (status.status == 400 || status.status == 422) {
				limit = 50
				page--
				continue
			}
			return nil, err
		}
		for _, p := range prs {
			if base == "" && target.sha != "" {
				if p.Number <= 0 || p.Head.Sha == "" {
					return nil, errors.New("incomplete pull request in release scan")
				}
				if p.Head.Sha == target.sha && p.Number != target.number {
					return nil, ErrSharedHead
				}
			}
			if seen[p.Number] {
				return nil, fmt.Errorf("repeated PR #%d during pagination", p.Number)
			}
			seen[p.Number] = true
			if base == "" || p.Base.Ref == base {
				out = append(out, p)
			}
		}
		// An unfiltered scan establishes unique ownership of commit statuses.
		// A server may cap each page below the requested limit.
		if base == "" && prs == nil {
			return nil, errors.New("missing pull request page")
		}
		if base == "" && page == 1 && limit == 50 {
			c.smallPages.Store(true)
		}
		if len(prs) == 0 || base != "" && len(prs) < limit {
			return out, nil
		}
	}
}

// GetPR fetches a single pull request.
func (c *Client) GetPR(ctx context.Context, owner, repo string, index int) (PullRequest, error) {
	var pr PullRequest
	err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/pulls/%d", repoPath(owner, repo), index), nil, &pr)
	return pr, err
}

func (c *Client) ReadFile(ctx context.Context, owner, repo, ref, path string) ([]byte, error) {
	u := fmt.Sprintf("/repos/%s/raw/%s", repoPath(owner, repo), url.PathEscape(path))
	if ref != "" {
		u += "?ref=" + url.QueryEscape(ref)
	}
	return c.doRaw(ctx, http.MethodGet, u, nil)
}

// AutomergeState returns the latest scheduled-auto-merge transition recorded in
// the PR timeline. Forgejo does not expose the live state on the PR object.
func (c *Client) AutomergeState(ctx context.Context, owner, repo string, index int) (AutomergeState, error) {
	return c.ScheduleForBase(ctx, owner, repo, "", index)
}

func (c *Client) ScheduleForBase(ctx context.Context, owner, repo, base string, index int) (AutomergeState, error) {
	var rule ScheduleRule
	var strict bool
	if rules := c.cfg.ScheduleActors; rules != nil {
		if base == "" {
			return AutomergeState{}, errors.New("schedule policy requires a target branch")
		}
		rule, strict = (*rules)[owner+"/"+repo+"@"+base]
	}
	var latest, push timelineComment
	var lastID int64
	var lastAt time.Time
	seen := make(map[int64]bool)
	for page := 1; ; page++ {
		var comments []timelineComment
		path := fmt.Sprintf("/repos/%s/issues/%d/timeline?limit=%d&page=%d", repoPath(owner, repo), index, issuePageLimit, page)
		if err := c.do(ctx, http.MethodGet, path, nil, &comments); err != nil {
			return AutomergeState{}, err
		}
		if comments == nil {
			return AutomergeState{}, errors.New("missing timeline page")
		}
		// Forgejo filters entries after paging. Only an empty page ends the timeline.
		if len(comments) == 0 {
			break
		}
		// Detect servers that ignore the page parameter, including cycles.
		if seen[comments[0].ID] {
			return AutomergeState{}, errors.New("repeated timeline page")
		}
		seen[comments[0].ID] = true
		for _, comment := range comments {
			if strict && (comment.Type == "pull_push" || comment.Type == "pull_scheduled_merge" || comment.Type == "pull_cancel_scheduled_merge") {
				if comment.ID <= lastID || comment.CreatedAt.IsZero() || comment.CreatedAt.Before(lastAt) {
					return AutomergeState{Reason: "ambiguous_schedule"}, nil
				}
				lastID, lastAt = comment.ID, comment.CreatedAt
			}
			if strict && comment.Type == "pull_push" && comment.ID > push.ID {
				push = comment
			}
			if comment.Type != "pull_scheduled_merge" && comment.Type != "pull_cancel_scheduled_merge" {
				continue
			}
			if later(comment.ID, comment.CreatedAt, latest.ID, latest.CreatedAt) {
				latest = comment
			}
		}
	}
	state := AutomergeState{Scheduled: latest.Type == "pull_scheduled_merge", UpdatedAt: latest.CreatedAt}
	if state.Scheduled && strict {
		// Forgejo records commits oldest first. A subsequent push requires a new schedule.
		var body struct {
			Commits []string `json:"commit_ids"`
		}
		if push.ID > 0 && push.ID < latest.ID && json.Unmarshal([]byte(push.Body), &body) == nil && len(body.Commits) > 0 {
			state.HeadSHA = body.Commits[len(body.Commits)-1]
		}
		if !validHead(state.HeadSHA) {
			state.Scheduled, state.Reason = false, "missing_push"
			if push.ID > latest.ID {
				state.Reason = "stale_schedule"
			}
		} else if ok, err := rule.allows(ctx, c, latest.User.Login); err != nil {
			return AutomergeState{}, err
		} else if !ok {
			state.Scheduled, state.Reason = false, "schedule_actor"
		}
	} else if latest.Type == "pull_cancel_scheduled_merge" {
		state.Reason = "withdrawn"
	}
	return state, nil
}

func (s AutomergeState) ForHead(sha string) bool {
	return s.Scheduled && (s.HeadSHA == "" || s.HeadSHA == sha)
}

func (c *Client) AutomergeScheduled(ctx context.Context, owner, repo string, index int) (bool, error) {
	state, err := c.AutomergeState(ctx, owner, repo, index)
	return state.Scheduled, err
}

func (c *Client) LatestCommitStatus(ctx context.Context, owner, repo, sha, statusContext string) (CommitStatus, bool, error) {
	for page := 1; ; page++ {
		var statuses []CommitStatus
		path := fmt.Sprintf(
			"/repos/%s/commits/%s/statuses?limit=%d&page=%d",
			repoPath(owner, repo),
			url.PathEscape(sha),
			issuePageLimit,
			page,
		)
		if err := c.do(ctx, http.MethodGet, path, nil, &statuses); err != nil {
			return CommitStatus{}, false, err
		}
		var latest CommitStatus
		for _, status := range statuses {
			if status.Context != statusContext {
				continue
			}
			if latest.ID == 0 || later(status.ID, status.CreatedAt, latest.ID, latest.CreatedAt) {
				latest = status
			}
		}
		if latest.ID != 0 {
			return latest, true, nil
		}
		if len(statuses) < issuePageLimit {
			break
		}
	}
	return CommitStatus{}, false, nil
}

// RunStatus returns the aggregate gate workflow status for (sha, branch), or ""
// if no run exists yet or all checks were skipped. Prefer Forgejo's run-level
// status because dependent task rows are materialized lazily in multi-job workflows.
func (c *Client) RunStatus(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	if c.cfg.Gate != nil {
		return c.gateStatus(ctx, owner, repo, sha, branch)
	}
	runs, err := c.listActionRuns(ctx, owner, repo)
	if err == nil {
		latest := latestRuns(runs, sha, branch)
		measureRuns(ctx, latest)
		return aggregateStatus(latest), nil
	} else if !errors.Is(err, ErrNotFound) {
		return "", err
	}

	tasks, err := c.listActionTasks(ctx, owner, repo)
	if err != nil {
		return "", err
	}

	matches := func(task workflowTask) bool {
		return task.HeadSHA == sha && (branch == "" || task.HeadBranch == branch)
	}
	latest := make(map[string]int)
	for _, task := range tasks {
		if matches(task) {
			event := stagingEvent(task.Event, task.TriggerEvent)
			if event == "" {
				return "", nil
			}
			if event != "push" {
				continue
			}
			if task.RunNumber <= 0 || task.WorkflowID == "" {
				return "", nil
			}
			latest[task.WorkflowID] = max(latest[task.WorkflowID], task.RunNumber)
		}
	}

	result := ""
	terminal := ""
	pendingStatus := ""
	missing := false
	for _, task := range tasks {
		if !matches(task) || stagingEvent(task.Event, task.TriggerEvent) != "push" || task.RunNumber != latest[task.WorkflowID] {
			continue
		}
		switch task.Status {
		case "failure", "cancelled", "error":
			terminal = terminalOutcome(terminal, task.Status)
		case "success":
			result = task.Status
		case "skipped":
			continue
		case "":
			missing = true
		default:
			if pendingStatus == "" {
				pendingStatus = task.Status
			}
		}
	}
	if terminal != "" {
		return terminal, nil
	}
	if missing {
		return "", nil
	}
	if pendingStatus != "" {
		return pendingStatus, nil
	}
	return result, nil
}

// Some servers expose only trigger_event. Missing or conflicting
// evidence must not allow an earlier success to release a batch.
func stagingEvent(event, trigger string) string {
	if event == "" {
		return trigger
	}
	if trigger != "" && trigger != event {
		return ""
	}
	return event
}

// RunTargetURL returns a browser/debug URL for the newest matching staging run
// when Forgejo/Gitea exposes one. Not every version includes this in the task
// payload, so an empty URL is a valid "not available" result.
func (c *Client) RunTargetURL(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	runs, err := c.listActionRuns(ctx, owner, repo)
	if err == nil {
		if run := latestMatchingRun(runs, sha, branch); run != nil {
			if run.HTMLURL != "" {
				return run.HTMLURL, nil
			}
		}
	} else if !errors.Is(err, ErrNotFound) {
		return "", err
	}

	tasks, err := c.listActionTasks(ctx, owner, repo)
	if err != nil {
		return "", err
	}
	runNumber, workflowID := latestRun(tasks, sha, branch)
	if runNumber == 0 {
		return "", nil
	}
	for _, task := range tasks {
		if task.HeadSHA != sha || (branch != "" && task.HeadBranch != branch) {
			continue
		}
		if task.RunNumber != runNumber || task.WorkflowID != workflowID {
			continue
		}
		if task.HTMLURL != "" {
			return task.HTMLURL, nil
		}
		if task.TargetURL != "" {
			return task.TargetURL, nil
		}
	}
	return "", nil
}

func aggregateMatchingRuns(runs []workflowRun, sha, branch string) string {
	return aggregateStatus(latestRuns(runs, sha, branch))
}

func latestRuns(runs []workflowRun, sha, branch string) map[string]workflowRun {
	latest := make(map[string]workflowRun)
	indices := make(map[int]bool)
	for _, run := range runs {
		if run.CommitSHA != sha || (branch != "" && run.PrettyRef != branch) {
			continue
		}
		switch stagingEvent(run.Event, run.TriggerEvent) {
		case "":
			return nil
		case "push":
		default:
			continue
		}
		if run.IndexInRepo <= 0 || indices[run.IndexInRepo] || run.WorkflowID == "" {
			return nil
		}
		indices[run.IndexInRepo] = true
		key := run.WorkflowID
		if previous, ok := latest[key]; !ok || later(int64(run.IndexInRepo), time.Time{}, int64(previous.IndexInRepo), time.Time{}) {
			latest[key] = run
		}
	}
	return latest
}

func aggregateStatus(latest map[string]workflowRun) string {
	result := ""
	terminal := ""
	pending := ""
	missing := false
	for _, run := range latest {
		switch run.Status {
		case "failure", "cancelled", "error":
			terminal = terminalOutcome(terminal, run.Status)
		case "success":
			result = run.Status
		case "skipped":
			continue
		case "":
			missing = true
		default:
			if pending == "" || run.Status == "running" || pending != "running" && run.Status < pending {
				pending = run.Status
			}
		}
	}
	if terminal != "" {
		return terminal
	}
	if missing {
		return ""
	}
	if pending != "" {
		return pending
	}
	return result
}

func latestMatchingRun(runs []workflowRun, sha, branch string) *workflowRun {
	var out *workflowRun
	for i := range runs {
		run := &runs[i]
		if run.CommitSHA != sha || (branch != "" && run.PrettyRef != branch) {
			continue
		}
		if out == nil || run.IndexInRepo > out.IndexInRepo {
			out = run
		}
	}
	return out
}

func latestRun(tasks []workflowTask, sha, branch string) (int, string) {
	var runNumber int
	var workflowID string
	for _, task := range tasks {
		if task.HeadSHA == sha && (branch == "" || task.HeadBranch == branch) {
			if task.RunNumber > runNumber {
				runNumber = task.RunNumber
				workflowID = task.WorkflowID
			}
		}
	}
	return runNumber, workflowID
}

func (c *Client) listActionRuns(ctx context.Context, owner, repo string) ([]workflowRun, error) {
	return listActions[workflowRun](ctx, c, "/repos/"+repoPath(owner, repo)+"/actions/runs?", runPageLimit, false)
}

func (c *Client) listActionTasks(ctx context.Context, owner, repo string) ([]workflowTask, error) {
	return listActions[workflowTask](ctx, c, "/repos/"+repoPath(owner, repo)+"/actions/tasks?", taskPageLimit, false)
}

// A forge can cap page size below the requested limit. Prefer its reported
// count and only use short pages as a stop signal on older servers.
func listActions[T any](ctx context.Context, c *Client, prefix string, limit int, requireCount bool) ([]T, error) {
	var out []T
	var seen map[int64]bool
	var taskPages map[workflowTask]int
	var total int
	for page := 1; ; page++ {
		path := fmt.Sprintf("%slimit=%d&page=%d", prefix, limit, page)
		data, err := c.doRaw(ctx, http.MethodGet, path, nil)
		if page > 1 && errors.Is(err, ErrNotFound) {
			return nil, errors.New("missing Actions page")
		}
		if err != nil {
			return nil, err
		}
		var result actionPage[T]
		if requireCount {
			// Missing and null counts must not look like an explicit zero.
			result.TotalCount = -1
		}
		if err := json.Unmarshal(data, &result); err != nil {
			return nil, err
		}
		if requireCount && (result.TotalCount < 0 || result.WorkflowRuns == nil) {
			return nil, errors.New("incomplete Actions response")
		}
		if page == 1 {
			total = result.TotalCount
		}
		// Count distinct runs as pages arrive. Older responses may only
		// provide the repository index, so keep it in a separate key range.
		if runs, ok := any(result.WorkflowRuns).([]workflowRun); ok {
			if seen == nil {
				seen = make(map[int64]bool, len(runs))
			}
			for _, run := range runs {
				key := run.ID
				if key == 0 {
					key = -int64(run.IndexInRepo)
				}
				if seen[key] || key == 0 && (page > 1 || total > len(runs)) {
					return nil, errors.New("ambiguous workflow run page")
				}
				seen[key] = true
			}
		}
		if tasks, ok := any(result.WorkflowRuns).([]workflowTask); ok {
			if seen == nil {
				seen = make(map[int64]bool)
			}
			for _, task := range tasks {
				// Legacy tasks lack IDs. Identical jobs on one page are valid.
				if task.ID > 0 {
					if seen[task.ID] {
						return nil, errors.New("duplicate task ID")
					}
					seen[task.ID] = true
					continue
				}
				if taskPages == nil {
					taskPages = make(map[workflowTask]int)
				}
				if prev := taskPages[task]; prev != 0 && prev != page {
					return nil, errors.New("overlapping workflow task pages")
				}
				taskPages[task] = page
			}
		}
		out = append(out, result.WorkflowRuns...)
		if total != result.TotalCount || total < 0 {
			return nil, errors.New("inconsistent Actions count")
		}
		if total == 0 && !requireCount {
			if len(result.WorkflowRuns) < limit {
				return out, nil
			}
			continue
		}
		if len(out) == total {
			return out, nil
		}
		if len(out) > total || len(result.WorkflowRuns) == 0 {
			return nil, errors.New("incomplete Actions list")
		}
	}
}

func (c *Client) SetCommitStatus(ctx context.Context, owner, repo, sha, statusContext, state, desc, targetURL string) error {
	return c.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/statuses/%s", repoPath(owner, repo), url.PathEscape(sha)), map[string]string{
		"state": state, "context": statusContext, "description": desc, "target_url": targetURL,
	}, nil)
}

func (c *Client) ScheduleAutomerge(ctx context.Context, owner, repo string, index int, style, headSHA string) (ScheduleAutomergeResult, error) {
	_, _, err := c.request(ctx, http.MethodPost,
		fmt.Sprintf("/repos/%s/pulls/%d/merge", repoPath(owner, repo), index),
		map[string]any{
			"Do":                        style,
			"head_commit_id":            headSHA,
			"merge_when_checks_succeed": true,
		})
	if err != nil {
		var statusErr *httpStatusError
		if errors.As(err, &statusErr) && statusErr.status == http.StatusConflict &&
			strings.Contains(strings.ToLower(string(statusErr.body)), "already scheduled") {
			// Already scheduled — the user clicked "merge when checks succeed".
			// This is a valid eligibility signal.
			return ScheduleAutomergeResult{Eligible: true}, nil
		}
		// Other errors (422, network, auth) — pass through.
		return ScheduleAutomergeResult{Eligible: false}, err
	}
	// 201 Created — schedule accepted.
	return ScheduleAutomergeResult{Eligible: true}, nil
}

// ListReviews returns the reviews posted on a pull request, newest first.
func (c *Client) ListReviews(ctx context.Context, owner, repo string, index int) ([]Review, error) {
	var reviews []Review
	if err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/pulls/%d/reviews", repoPath(owner, repo), index), nil, &reviews); err != nil {
		return nil, err
	}
	return reviews, nil
}

// ProtectedBranch returns the branch-protection rule for branch, or
// (zero-value, nil) when the branch has no protection rule (not blocked).
func (c *Client) ProtectedBranch(ctx context.Context, owner, repo, branch string) (BranchProtection, error) {
	data, err := c.doRaw(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/branch_protections/%s", repoPath(owner, repo), url.PathEscape(branch)), nil)
	if errors.Is(err, ErrNotFound) {
		return BranchProtection{}, nil
	}
	if err != nil {
		return BranchProtection{}, err
	}
	var p BranchProtection
	if err := json.Unmarshal(data, &p); err != nil {
		return BranchProtection{}, err
	}
	return p, nil
}

// CancelAutomerge reports whether a live scheduled merge was removed.
func (c *Client) CancelAutomerge(ctx context.Context, owner, repo string, index int) (bool, error) {
	_, err := c.doRaw(ctx, http.MethodDelete, fmt.Sprintf("/repos/%s/pulls/%d/merge", repoPath(owner, repo), index), nil)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// DeleteBranch removes the named branch from the repository.
// A 404 response is treated as success (branch already deleted).
func (c *Client) DeleteBranch(ctx context.Context, owner, repo, branch string) error {
	_, err := c.doRaw(ctx, http.MethodDelete,
		fmt.Sprintf("/repos/%s/branches/%s", repoPath(owner, repo), url.PathEscape(branch)), nil)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

func (c *Client) Comment(ctx context.Context, owner, repo string, index int, body string) error {
	return c.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/issues/%d/comments", repoPath(owner, repo), index), map[string]string{"body": body}, nil)
}

func (c *Client) UpsertComment(ctx context.Context, owner, repo string, index int, marker, botUser, body string) error {
	comments, err := c.listIssueComments(ctx, owner, repo, index)
	if err != nil {
		return err
	}
	var existing IssueComment
	for _, comment := range comments {
		if !strings.Contains(comment.Body, marker) {
			continue
		}
		if botUser != "" && !commentByUser(comment, botUser) {
			continue
		}
		if comment.ID > existing.ID {
			existing = comment
		}
	}
	if existing.ID == 0 {
		return c.Comment(ctx, owner, repo, index, body)
	}
	if existing.Body == body {
		return nil
	}
	return c.do(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/issues/comments/%d", repoPath(owner, repo), existing.ID), map[string]string{"body": body}, nil)
}

func (c *Client) listIssueComments(ctx context.Context, owner, repo string, index int) ([]IssueComment, error) {
	var out []IssueComment
	for page := 1; ; page++ {
		var comments []IssueComment
		path := fmt.Sprintf("/repos/%s/issues/%d/comments?limit=%d&page=%d", repoPath(owner, repo), index, issuePageLimit, page)
		if err := c.do(ctx, http.MethodGet, path, nil, &comments); err != nil {
			return nil, err
		}
		out = append(out, comments...)
		if len(comments) < issuePageLimit {
			return out, nil
		}
	}
}

func repoPath(owner, repo string) string {
	return url.PathEscape(owner) + "/" + url.PathEscape(repo)
}

func commentByUser(comment IssueComment, botUser string) bool {
	return comment.User.UserName == botUser || comment.User.Login == botUser || comment.User.LoginName == botUser
}

func later(id int64, createdAt time.Time, otherID int64, otherCreatedAt time.Time) bool {
	return createdAt.After(otherCreatedAt) || (createdAt.Equal(otherCreatedAt) && id > otherID)
}

// API is the interface that *Client implements.
// Both the standard *Client and alternative implementations satisfy this.
type API interface {
	ListOpenPRs(ctx context.Context, owner, repo, base string) ([]PullRequest, error)
	GetPR(ctx context.Context, owner, repo string, index int) (PullRequest, error)
	AutomergeScheduled(ctx context.Context, owner, repo string, index int) (bool, error)
	AutomergeState(ctx context.Context, owner, repo string, index int) (AutomergeState, error)
	LatestCommitStatus(ctx context.Context, owner, repo, sha, statusContext string) (CommitStatus, bool, error)
	RunStatus(ctx context.Context, owner, repo, sha, branch string) (string, error)
	RunTargetURL(ctx context.Context, owner, repo, sha, branch string) (string, error)
	SetCommitStatus(ctx context.Context, owner, repo, sha, statusContext, state, desc, targetURL string) error
	ScheduleAutomerge(ctx context.Context, owner, repo string, index int, style, headSHA string) (ScheduleAutomergeResult, error)
	CancelAutomerge(ctx context.Context, owner, repo string, index int) (bool, error)
	DeleteBranch(ctx context.Context, owner, repo, branch string) error
	Comment(ctx context.Context, owner, repo string, index int, body string) error
	UpsertComment(ctx context.Context, owner, repo string, index int, marker, botUser, body string) error
	ReadFile(ctx context.Context, owner, repo, ref, path string) ([]byte, error)
}

// RunEvidence identifies the execution observed by one gate poll.
// A missing attempt number means the forge did not supply one.
type RunEvidence struct {
	Incomplete bool              `json:"incomplete,omitempty"`
	Workflow   string            `json:"workflow,omitempty"`
	Jobs       map[string]string `json:"jobs,omitempty"`

	ID      int64  `json:"id"`
	Attempt int    `json:"attempt,omitempty"`
	Index   int    `json:"index,omitempty"`
	URL     string `json:"url,omitempty"`
	Status  string `json:"status"`
}

type evidenceKey struct{}

type evidenceTarget struct {
	runs *[]RunEvidence
	root string
}

// WithRunEvidence captures the latest matched runs without another forge read.
// Use a separate destination for each RunStatus call.
func WithRunEvidence(ctx context.Context, runs *[]RunEvidence, root string) context.Context {
	return context.WithValue(ctx, evidenceKey{}, evidenceTarget{runs, root})
}

type timingKey struct{}

// WithRunTime reports only observed workflow execution, excluding runner wait.
func WithRunTime(ctx context.Context, d *time.Duration) context.Context {
	return context.WithValue(ctx, timingKey{}, d)
}

func measureRuns(ctx context.Context, runs map[string]workflowRun) {
	if dst, ok := ctx.Value(evidenceKey{}).(evidenceTarget); ok && dst.runs != nil {
		observed := make([]RunEvidence, 0, len(runs))
		for _, run := range runs {
			if run.ID <= 0 {
				continue
			}
			status := run.Status
			switch status {
			case "waiting", "queued", "running", "success", "failure", "error", "cancelled", "skipped":
			default:
				status = "unknown"
			}
			v := RunEvidence{ID: run.ID, Attempt: max(0, run.Attempt), Status: status}
			if len(run.WorkflowID) <= 256 {
				v.Workflow = run.WorkflowID
			} else {
				v.Incomplete = true
			}
			if dst.root != "" && run.IndexInRepo > 0 && run.HTMLURL == fmt.Sprintf("%s/actions/runs/%d", dst.root, run.IndexInRepo) {
				v.Index = run.IndexInRepo
			}
			observed = append(observed, v)
		}
		slices.SortFunc(observed, func(a, b RunEvidence) int { return cmp.Compare(a.ID, b.ID) })
		*dst.runs = observed
	}
	d, _ := ctx.Value(timingKey{}).(*time.Duration)
	if d == nil {
		return
	}
	for _, run := range runs {
		var start, stop time.Time
		if json.Unmarshal(run.Started, &start) == nil && json.Unmarshal(run.Stopped, &stop) == nil &&
			!start.IsZero() && stop.After(start) {
			*d += stop.Sub(start)
		}
	}
}

// CommitTree resolves a specific observed merge, never a moving branch.
func (c *Client) CommitTree(ctx context.Context, owner, repo, sha string) (string, error) {
	var result struct {
		SHA    string
		Commit struct{ Tree struct{ SHA string } }
	}
	path := fmt.Sprintf("/repos/%s/git/commits/%s", repoPath(owner, repo), url.PathEscape(sha))
	if err := c.do(ctx, http.MethodGet, path, nil, &result); err != nil {
		return "", err
	}
	if result.SHA != sha {
		return "", errors.New("unexpected commit revision")
	}
	return result.Commit.Tree.SHA, nil
}
