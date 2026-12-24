// Package forge is a minimal Forgejo (Gitea-compatible) API client covering
// exactly what the merge queue needs: discovering auto-merge PRs, driving the
// required status check, merging, and reading gate-CI results.
package forge

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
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
	Number int    `json:"number"`
	Title  string `json:"title"`
	State  string `json:"state"`
	Merged bool   `json:"merged"`
	Head   struct {
		Sha string `json:"sha"`
		Ref string `json:"ref"`
	} `json:"head"`
	Base struct {
		Ref string `json:"ref"`
	} `json:"base"`

	MergeCommitSHA string `json:"merge_commit_sha"`
	MergeParentSHA string `json:"-"`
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
	ID        int64     `json:"id"`
	Type      string    `json:"type"`
	CreatedAt time.Time `json:"created_at"`
}

type workflowTask struct {
	TriggerEvent string `json:"trigger_event"`
	Attempt      int    `json:"run_attempt"`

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
	ID           int64  `json:"id"`
	Attempt      int    `json:"run_attempt"`
	Event        string `json:"event"`
	TriggerEvent string `json:"trigger_event"`

	CommitSHA   string `json:"commit_sha"`
	PrettyRef   string `json:"prettyref"`
	IndexInRepo int    `json:"index_in_repo"`
	WorkflowID  string `json:"workflow_id"`
	Status      string `json:"status"`
	HTMLURL     string `json:"html_url"`
}

// Gitea reports a run's lifecycle in status and its result in conclusion.
// Keep Forgejo's native representation for the rest of the client.
func (r *workflowRun) UnmarshalJSON(data []byte) error {
	type native workflowRun
	var v struct {
		native
		HeadSHA    string `json:"head_sha"`
		HeadBranch string `json:"head_branch"`
		Number     int    `json:"run_number"`
		Path       string `json:"path"`
		Conclusion string `json:"conclusion"`
	}
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	*r = workflowRun(v.native)
	if v.HeadSHA == "" && v.HeadBranch == "" && v.Number == 0 && v.Conclusion == "" {
		return nil
	}
	if r.CommitSHA != "" || r.PrettyRef != "" || r.IndexInRepo != 0 || r.WorkflowID != "" ||
		v.HeadSHA == "" || v.HeadBranch == "" || v.Number <= 0 || v.Path == "" || r.ID <= 0 || r.Event == "" {
		return errors.New("incomplete or mixed workflow run identity")
	}
	r.CommitSHA, r.PrettyRef, r.IndexInRepo = v.HeadSHA, v.HeadBranch, v.Number
	r.WorkflowID = strings.TrimPrefix(v.Path, ".gitea/workflows/")
	switch r.Status {
	case "completed":
		r.Status = v.Conclusion
		if r.Status == "canceled" {
			r.Status = "cancelled"
		}
	case "queued", "waiting", "in_progress", "pending", "running":
		r.Status = "running"
	default:
		r.Status = ""
	}
	return nil
}

type runsResponse = actionPage[workflowRun]

type actionPage[T any] struct {
	WorkflowRuns []T  `json:"workflow_runs"`
	TotalCount   *int `json:"total_count,omitempty"`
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

// ListOpenPRs returns open PRs, optionally filtered to those targeting base.
func (c *Client) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]PullRequest, error) {
	var prs []PullRequest
	seen := make(map[int]bool)
	total := -1
	for page := 1; ; page++ {
		path := fmt.Sprintf("/repos/%s/pulls?state=open&limit=%d&page=%d", repoPath(owner, repo), issuePageLimit, page)
		var header http.Header
		data, _, err := c.requestWithHeaders(ctx, http.MethodGet, path, nil, &header)
		if err != nil {
			return nil, err
		}
		var batch []PullRequest
		if err := json.Unmarshal(data, &batch); err != nil || batch == nil {
			return nil, errors.New("invalid open PR page")
		}
		for _, p := range batch {
			if p.Number <= 0 || seen[p.Number] || p.Head.Sha == "" {
				return nil, errors.New("incomplete or duplicate open PR")
			}
			seen[p.Number] = true
			if base == "" || p.Base.Ref == base {
				prs = append(prs, p)
			}
		}
		// A short page alone is inconclusive on servers that cap the limit.
		if count := header.Get("X-Total-Count"); count != "" || total >= 0 {
			n, err := strconv.Atoi(count)
			if err != nil || n < len(seen) || total >= 0 && n != total || len(batch) == 0 && n != len(seen) {
				return nil, errors.New("inconsistent open PR count")
			}
			total = n
		}
		if len(batch) == 0 || len(seen) == total && header.Get("Link") == "" {
			return prs, nil
		}
	}
}

// BranchHead reads the live base just before native release.
func (c *Client) BranchHead(ctx context.Context, owner, repo, branch string) (string, error) {
	var b struct {
		Commit struct {
			ID string `json:"id"`
		} `json:"commit"`
	}
	path := fmt.Sprintf("/repos/%s/branches/%s", repoPath(owner, repo), url.PathEscape(branch))
	if err := c.do(ctx, http.MethodGet, path, nil, &b); err != nil {
		return "", err
	}
	if b.Commit.ID == "" {
		return "", errors.New("missing branch tip")
	}
	return b.Commit.ID, nil
}

// GetPR fetches a single pull request.
func (c *Client) GetPR(ctx context.Context, owner, repo string, index int) (PullRequest, error) {
	var pr PullRequest
	err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/pulls/%d", repoPath(owner, repo), index), nil, &pr)
	if err != nil || !pr.Merged || pr.MergeCommitSHA == "" {
		return pr, err
	}
	var commit struct {
		SHA     string `json:"sha"`
		Parents []struct {
			SHA string `json:"sha"`
		} `json:"parents"`
	}
	path := fmt.Sprintf("/repos/%s/git/commits/%s?stat=false&files=false&verification=false", repoPath(owner, repo), url.PathEscape(pr.MergeCommitSHA))
	if err := c.do(ctx, http.MethodGet, path, nil, &commit); errors.Is(err, ErrNotFound) {
		return pr, nil
	} else if err != nil {
		return pr, err
	}
	if commit.SHA == pr.MergeCommitSHA && len(commit.Parents) > 0 {
		pr.MergeParentSHA = commit.Parents[0].SHA
	}
	return pr, nil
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
	var latest timelineComment
	for page := 1; ; page++ {
		var comments []timelineComment
		path := fmt.Sprintf("/repos/%s/issues/%d/timeline?limit=%d&page=%d", repoPath(owner, repo), index, issuePageLimit, page)
		if err := c.do(ctx, http.MethodGet, path, nil, &comments); err != nil {
			return AutomergeState{}, err
		}
		for _, comment := range comments {
			if comment.Type != "pull_scheduled_merge" && comment.Type != "pull_cancel_scheduled_merge" {
				continue
			}
			if later(comment.ID, comment.CreatedAt, latest.ID, latest.CreatedAt) {
				latest = comment
			}
		}
		if len(comments) < issuePageLimit {
			break
		}
	}
	return AutomergeState{
		Scheduled: latest.Type == "pull_scheduled_merge",
		UpdatedAt: latest.CreatedAt,
	}, nil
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
// if no run exists yet. Prefer Forgejo's run-level status because dependent task
// rows are materialized lazily in multi-job workflows.
func (c *Client) RunStatus(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	runs, err := listActions[workflowRun](ctx, c, owner, repo, sha, branch, "runs", runPageLimit)
	if err == nil {
		return aggregateMatchingRuns(runs, sha, branch), nil
	} else if !errors.Is(err, ErrNotFound) {
		return "", err
	}

	tasks, err := listActions[workflowTask](ctx, c, owner, repo, sha, branch, "tasks", taskPageLimit)
	if err != nil {
		return "", err
	}

	var statuses []string
	for _, task := range latestTasks(tasks, sha, branch) {
		statuses = append(statuses, task.Status)
	}
	return gateStatus(statuses), nil
}

// RunTargetURL returns a browser/debug URL for the newest matching staging run
// when Forgejo/Gitea exposes one. Not every version includes this in the task
// payload, so an empty URL is a valid "not available" result.
func (c *Client) RunTargetURL(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	runs, err := listActions[workflowRun](ctx, c, owner, repo, sha, branch, "runs", runPageLimit)
	if err == nil {
		if run := latestMatchingRun(runs, sha, branch); run != nil {
			if run.HTMLURL != "" {
				return run.HTMLURL, nil
			}
		}
	} else if !errors.Is(err, ErrNotFound) {
		return "", err
	}

	tasks, err := listActions[workflowTask](ctx, c, owner, repo, sha, branch, "tasks", taskPageLimit)
	if err != nil {
		return "", err
	}
	var run int
	var target string
	for _, task := range latestTasks(tasks, sha, branch) {
		if task.RunNumber > run {
			run, target = task.RunNumber, ""
		}
		if task.RunNumber == run && target == "" {
			target = cmp.Or(task.HTMLURL, task.TargetURL)
		}
	}
	return target, nil
}

func latestTasks(tasks []workflowTask, sha, branch string) []workflowTask {
	matches := func(task workflowTask) bool {
		return task.HeadSHA == sha && (branch == "" || task.HeadBranch == branch)
	}
	var events stagingEvents
	type attempt struct{ run, number int }
	latest := make(map[string]attempt)
	for _, task := range tasks {
		if !matches(task) {
			continue
		}
		switch events.check(task.Event, task.TriggerEvent) {
		case "":
			return nil
		case "push":
			prev := latest[task.WorkflowID]
			if task.RunNumber <= 0 || task.Attempt < 0 || task.WorkflowID == "" && prev.run != 0 && prev.run != task.RunNumber {
				return nil
			}
			if task.RunNumber == prev.run && (task.Attempt == 0) != (prev.number == 0) {
				return nil
			}
			if task.RunNumber > prev.run || task.RunNumber == prev.run && task.Attempt > prev.number {
				latest[task.WorkflowID] = attempt{task.RunNumber, task.Attempt}
			}
		}
	}
	var matched []workflowTask
	for _, task := range tasks {
		if matches(task) && events.check(task.Event, task.TriggerEvent) == "push" && latest[task.WorkflowID] == (attempt{task.RunNumber, task.Attempt}) {
			matched = append(matched, task)
		}
	}
	return matched
}

// Older forges omit the event on every row. Do not mix those rows with
// explicitly identified events on the same staging ref.
type stagingEvents struct{ known, missing bool }

func (s *stagingEvents) check(event, trigger string) string {
	if event == "" && trigger == "" {
		s.missing = true
	} else {
		s.known = true
	}
	if s.known && s.missing {
		return ""
	}
	if event != "" && trigger != "" && event != trigger {
		return ""
	}
	return cmp.Or(event, trigger, "push")
}

func latestRuns(runs []workflowRun, sha, branch string) map[string]workflowRun {
	var events stagingEvents
	latest := make(map[string]workflowRun)
	for _, run := range runs {
		if run.CommitSHA != sha || (branch != "" && run.PrettyRef != branch) {
			continue
		}
		event := events.check(run.Event, run.TriggerEvent)
		if event == "" {
			return nil
		}
		if event != "push" {
			continue
		}
		if run.IndexInRepo <= 0 || run.Attempt < 0 {
			return nil
		}
		key := run.WorkflowID
		if _, anonymous := latest[""]; anonymous || key == "" && len(latest) > 0 {
			return nil
		}
		if previous, ok := latest[key]; ok {
			if run.IndexInRepo == previous.IndexInRepo {
				if run.ID != previous.ID || run.Attempt < 1 || previous.Attempt < 1 {
					return nil
				}
				if run.Attempt == previous.Attempt {
					// An ambiguous attempt cannot pass, but a later one can supersede it.
					run.Status = ""
				}
				if run.Attempt < previous.Attempt {
					continue
				}
			} else if run.IndexInRepo < previous.IndexInRepo {
				continue
			}
		}
		latest[key] = run
	}
	return latest
}

func aggregateMatchingRuns(runs []workflowRun, sha, branch string) string {
	latest := latestRuns(runs, sha, branch)
	statuses := make([]string, 0, len(latest))
	for _, run := range latest {
		statuses = append(statuses, run.Status)
	}
	return gateStatus(statuses)
}

func gateStatus(statuses []string) string {
	var pending, terminal string
	var passed, missing bool
	for _, status := range statuses {
		switch status {
		case "failure":
			return status
		case "error":
			terminal = status
		case "cancelled":
			if terminal == "" {
				terminal = status
			}
		case "success":
			passed = true
		case "skipped":
		case "":
			missing = true
		default:
			if pending != "running" {
				pending = status
			}
		}
	}
	if terminal != "" {
		return terminal
	}
	if missing {
		return ""
	}
	if pending != "" || !passed {
		return pending
	}
	return "success"
}

func latestMatchingRun(runs []workflowRun, sha, branch string) *workflowRun {
	var out *workflowRun
	for _, run := range latestRuns(runs, sha, branch) {
		if out == nil || run.IndexInRepo > out.IndexInRepo {
			out = &run
		}
	}
	return out
}

// Malformed rows can be ignored only when neither provider's identity
// could refer to the requested head and staging branch.
func unrelatedAction(data []byte, sha, branch string) bool {
	var row struct {
		HeadSHA    string `json:"head_sha"`
		HeadBranch string `json:"head_branch"`
		CommitSHA  string `json:"commit_sha"`
		PrettyRef  string `json:"prettyref"`
	}
	if json.Unmarshal(data, &row) != nil {
		return false
	}
	return (row.HeadSHA != "" || row.CommitSHA != "") && row.HeadSHA != sha && row.CommitSHA != sha ||
		branch != "" && (row.HeadBranch != "" || row.PrettyRef != "") && row.HeadBranch != branch && row.PrettyRef != branch
}

// Only inspect link relations. A repository name can itself contain "next".
func hasNext(header http.Header) bool {
	for _, link := range strings.Split(strings.Join(header.Values("Link"), ","), ",") {
		_, params, _ := strings.Cut(link, ">")
		for _, param := range strings.Split(params, ";") {
			key, value, _ := strings.Cut(param, "=")
			if strings.EqualFold(strings.TrimSpace(key), "rel") {
				for _, rel := range strings.Fields(strings.Trim(strings.TrimSpace(value), `"`)) {
					if strings.EqualFold(rel, "next") {
						return true
					}
				}
			}
		}
	}
	return false
}

func listActions[T any](ctx context.Context, c *Client, owner, repo, sha, branch, kind string, limit int) ([]T, error) {
	var out []T
	seen := make(map[[32]byte]bool)
	total, read := -1, 0
	var more bool
	for page := 1; ; page++ {
		var header http.Header
		path := fmt.Sprintf("/repos/%s/actions/%s?limit=%d&page=%d", repoPath(owner, repo), kind, limit, page)
		data, status, err := c.requestWithHeaders(ctx, http.MethodGet, path, nil, &header)
		if status == http.StatusNotFound {
			if page > 1 {
				return nil, errors.New("missing Actions page")
			}
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, err
		}
		var body actionPage[json.RawMessage]
		if err := json.Unmarshal(data, &body); err != nil {
			return nil, err
		}
		key := sha256.Sum256(data)
		if seen[key] {
			return nil, errors.New("repeated Actions page")
		}
		seen[key] = true
		for _, row := range body.WorkflowRuns {
			var item T
			if err := json.Unmarshal(row, &item); err != nil {
				if unrelatedAction(row, sha, branch) {
					continue
				}
				return nil, err
			}
			out = append(out, item)
		}
		read += len(body.WorkflowRuns)
		if counts := header.Values("X-Total-Count"); len(counts) > 0 {
			n, err := strconv.Atoi(counts[0])
			if err != nil || len(counts) != 1 || body.TotalCount != nil && *body.TotalCount != n {
				return nil, errors.New("invalid Actions count header")
			}
			body.TotalCount = &n
		}
		if n := body.TotalCount; n != nil {
			if total >= 0 && *n != total || *n < 0 {
				return nil, errors.New("inconsistent Actions count")
			}
			total = *n
		}
		next := hasNext(header)
		if len(body.WorkflowRuns) == 0 {
			if more || next || total > read || read > 0 && body.WorkflowRuns == nil {
				return nil, errors.New("incomplete Actions page")
			}
			return out, nil
		}
		if total >= 0 && read >= total {
			if next || read > total {
				return nil, errors.New("unexpected Actions continuation")
			}
			return out, nil
		}
		more = next
	}
}

func (c *Client) SetCommitStatus(ctx context.Context, owner, repo, sha, statusContext, state, desc, targetURL string) error {
	return c.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/statuses/%s", repoPath(owner, repo), url.PathEscape(sha)), map[string]string{
		"state": state, "context": statusContext, "description": desc, "target_url": targetURL,
	}, nil)
}

func (c *Client) ScheduleAutomerge(ctx context.Context, owner, repo string, index int, style, headSHA string) (ScheduleAutomergeResult, error) {
	_, status, err := c.request(ctx, http.MethodPost,
		fmt.Sprintf("/repos/%s/pulls/%d/merge", repoPath(owner, repo), index),
		map[string]any{
			"Do":                        style,
			"head_commit_id":            headSHA,
			"merge_when_checks_succeed": true,
		})
	if status == http.StatusUnprocessableEntity {
		return ScheduleAutomergeResult{Eligible: false}, nil
	}
	if err != nil {
		var statusErr *httpStatusError
		if errors.As(err, &statusErr) && statusErr.status == http.StatusConflict &&
			strings.Contains(strings.ToLower(string(statusErr.body)), "already scheduled") {
			// Already scheduled — the user clicked "merge when checks succeed".
			// This is a valid eligibility signal.
			return ScheduleAutomergeResult{Eligible: true}, nil
		}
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
