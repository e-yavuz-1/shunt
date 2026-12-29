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
	"strconv"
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
	smallPRPages atomic.Bool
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
		http: &http.Client{
			Timeout: 30 * time.Second,
			// A redirected write can turn into a successful GET.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		cfg:     cfg,
		limiter: sharedLimiter(cfg),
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

	MergeCommitSHA string         `json:"merge_commit_sha"`
	MergeParentSHA string         `json:"-"`
	MergeParentErr error          `json:"-"`
	Schedule       AutomergeState `json:"-"`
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
	EventID   int64
	UpdatedAt time.Time
}

// Review is the subset of a pull-request review that shunt's admission gate
// needs. Official is computed by Forgejo (reviewer in the approvals whitelist
// or with write access when no rule exists); Stale marks a review made before
// the head commit changed; Dismissed means an admin dismissed it.
type Review struct {
	ID        int64  `json:"id"`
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
	TargetURL   string    `json:"target_url"`
	CreatedAt   time.Time `json:"created_at"`
}

type timelineComment struct {
	ID        int64     `json:"id"`
	Type      string    `json:"type"`
	CreatedAt time.Time `json:"created_at"`
}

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

	// Gitea runs and legacy tasks use the head_* fields.
	HeadSHA    string `json:"head_sha"`
	HeadBranch string `json:"head_branch"`
	RunNumber  int    `json:"run_number"`
	Path       string `json:"path"`
	Conclusion string `json:"conclusion"`
	TargetURL  string `json:"target_url"`
}

// Gitea reports a run's lifecycle in status and its result in conclusion.
func (r *workflowRun) normalize() error {
	if r.HeadSHA == "" && r.HeadBranch == "" && r.RunNumber == 0 && r.Conclusion == "" {
		return nil
	}
	if r.CommitSHA != "" || r.PrettyRef != "" || r.IndexInRepo != 0 || r.WorkflowID != "" ||
		r.HeadSHA == "" || r.HeadBranch == "" || r.RunNumber <= 0 || r.Path == "" || r.ID <= 0 || r.Event == "" {
		return errors.New("incomplete or mixed workflow run identity")
	}
	r.CommitSHA, r.PrettyRef, r.IndexInRepo = r.HeadSHA, r.HeadBranch, r.RunNumber
	r.WorkflowID = strings.TrimPrefix(r.Path, ".gitea/workflows/")
	switch r.Status {
	case "completed":
		r.Status = r.Conclusion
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

type workflowTask = workflowRun
type tasksResponse = runsResponse

type runsResponse struct {
	WorkflowRuns []workflowRun `json:"workflow_runs"`
	TotalCount   *int          `json:"total_count,omitempty"`
}

const taskPageLimit = 100
const runPageLimit = 100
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
	path := fmt.Sprintf("/repos/%s/pulls?state=open", repoPath(owner, repo))
	prs, err := issuePages(ctx, c, path, func(p PullRequest) int64 { return int64(p.Number) })
	if err != nil {
		return nil, err
	}
	out := prs[:0]
	for _, p := range prs {
		if p.Head.Sha == "" {
			number := p.Number
			p, err = c.GetPR(ctx, owner, repo, number)
			if err != nil {
				return nil, err
			}
			if p.Number != number || p.State != "open" || p.Merged || p.Head.Sha == "" {
				return nil, errors.New("cannot verify open PR head")
			}
		}
		if base == "" || p.Base.Ref == base {
			out = append(out, p)
		}
	}
	return out, nil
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
	// Keep the PR visible for shared-head checks without trusting a partial
	// commit response. Lease, cancellation and outage errors still propagate.
	if err := c.do(ctx, http.MethodGet, path, nil, &commit); errors.Is(err, ErrNotFound) {
		return pr, nil
	} else if err != nil {
		switch err.(type) {
		case *httpStatusError, *json.SyntaxError, *json.UnmarshalTypeError:
			pr.MergeParentErr = err
			return pr, nil
		}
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
	path := fmt.Sprintf("/repos/%s/issues/%d/timeline", repoPath(owner, repo), index)
	comments, err := issuePages(ctx, c, path, func(t timelineComment) int64 { return t.ID })
	if err != nil {
		return AutomergeState{}, err
	}
	var latest timelineComment
	for _, comment := range comments {
		if comment.Type != "pull_scheduled_merge" && comment.Type != "pull_cancel_scheduled_merge" {
			continue
		}
		if latest.ID != 0 && latest.CreatedAt.IsZero() != comment.CreatedAt.IsZero() {
			return AutomergeState{}, errors.New("inconsistent schedule transition timestamps")
		}
		if later(comment.ID, comment.CreatedAt, latest.ID, latest.CreatedAt) {
			latest = comment
		}
	}
	return AutomergeState{
		Scheduled: latest.Type == "pull_scheduled_merge",
		EventID:   latest.ID,
		UpdatedAt: latest.CreatedAt,
	}, nil
}

func (c *Client) AutomergeScheduled(ctx context.Context, owner, repo string, index int) (bool, error) {
	state, err := c.AutomergeState(ctx, owner, repo, index)
	return state.Scheduled, err
}

func (c *Client) LatestCommitStatus(ctx context.Context, owner, repo, sha, statusContext string) (CommitStatus, bool, error) {
	statuses, err := c.LatestCommitStatuses(ctx, owner, repo, sha)
	status, ok := statuses[statusContext]
	return status, ok, err
}

// LatestCommitStatuses reads the history once for all checks on this head.
func (c *Client) LatestCommitStatuses(ctx context.Context, owner, repo, sha string) (map[string]CommitStatus, error) {
	path := fmt.Sprintf("/repos/%s/commits/%s/statuses", repoPath(owner, repo), url.PathEscape(sha))
	rows, err := issuePages(ctx, c, path, func(s CommitStatus) int64 { return s.ID })
	if err != nil {
		return nil, err
	}
	latest := make(map[string]CommitStatus)
	for _, s := range rows {
		prev, ok := latest[s.Context]
		if ok && prev.CreatedAt.IsZero() != s.CreatedAt.IsZero() {
			return nil, errors.New("inconsistent commit status timestamps")
		}
		if !ok || later(s.ID, s.CreatedAt, prev.ID, prev.CreatedAt) {
			latest[s.Context] = s
		}
	}
	return latest, nil
}

// RunStatus returns the aggregate gate workflow status for (sha, branch), or ""
// if no run exists yet. Prefer Forgejo's run-level status because dependent task
// rows are materialized lazily in multi-job workflows.
func (c *Client) RunStatus(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	status, _, err := c.RunStatusWithTarget(ctx, owner, repo, sha, branch)
	return status, err
}

// RunTargetURL links to the workflow explaining the gate verdict.
func (c *Client) RunTargetURL(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	_, target, err := c.RunStatusWithTarget(ctx, owner, repo, sha, branch)
	return target, err
}

// RunStatusWithTarget selects a verdict and its link from one Actions listing.
func (c *Client) RunStatusWithTarget(ctx context.Context, owner, repo, sha, branch string) (string, string, error) {
	runs, err := listActions(ctx, c, owner, repo, sha, branch, "runs", runPageLimit)
	var rows []workflowRun
	if err == nil {
		rows = latestRuns(runs, sha, branch)
	} else if errors.Is(err, ErrNotFound) {
		tasks, err := listActions(ctx, c, owner, repo, sha, branch, "tasks", taskPageLimit)
		if err != nil {
			return "", "", err
		}
		rows = latestTasks(tasks, sha, branch)
	} else {
		return "", "", err
	}
	status, target := gateVerdict(rows)
	return status, target, nil
}

func gateVerdict(rows []workflowRun) (string, string) {
	statuses := make([]string, 0, len(rows))
	for _, row := range rows {
		statuses = append(statuses, row.Status)
	}
	verdict := gateStatus(statuses)
	var number int
	var target string
	for _, row := range rows {
		n := cmp.Or(row.IndexInRepo, row.RunNumber)
		if row.Status == verdict && (n > number || n == number && target == "") {
			number, target = n, cmp.Or(row.HTMLURL, row.TargetURL)
		}
	}
	return verdict, target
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
			if _, anonymous := latest[""]; len(latest) > 0 && anonymous != (task.WorkflowID == "") {
				return nil
			}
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

func latestRuns(runs []workflowRun, sha, branch string) []workflowRun {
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
	rows := make([]workflowRun, 0, len(latest))
	for _, run := range latest {
		rows = append(rows, run)
	}
	return rows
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

// A server may ignore head_sha. Walk every page of the returned listing,
// keep only staging rows and reject duplicate identities before counting them.
func listActions(ctx context.Context, c *Client, owner, repo, sha, branch, kind string, limit int) ([]workflowRun, error) {
	type identity struct {
		id      int64
		attempt int
		number  int
		name    string
		htmlURL string
		target  string
	}
	var out []workflowRun
	seen := make(map[identity]int)
	byID := make(map[int64]int)
	total, read := -1, 0
	var more, pageCounts bool
	filter := ""
	if kind == "runs" {
		filter = "&head_sha=" + url.QueryEscape(sha)
	}
	page := 1
	for {
		var header http.Header
		path := fmt.Sprintf("/repos/%s/actions/%s?limit=%d&page=%d", repoPath(owner, repo), kind, limit, page) + filter
		data, status, err := c.requestWithHeaders(ctx, http.MethodGet, path, nil, &header)
		// Try the smaller page first, then drop an unsupported filter.
		if page == 1 && (limit > 50 || filter != "") && (status == http.StatusBadRequest || status == http.StatusUnprocessableEntity) {
			if limit > 50 {
				limit = 50
			} else {
				filter = ""
			}
			continue
		}
		if status == http.StatusNotFound {
			if page > 1 {
				return nil, errors.New("missing Actions page")
			}
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, err
		}
		var body runsResponse
		if err := json.Unmarshal(data, &body); err != nil {
			return nil, err
		}
		for _, row := range body.WorkflowRuns {
			key := identity{id: row.ID, attempt: row.Attempt}
			if row.ID == 0 {
				key.number, key.name = cmp.Or(row.IndexInRepo, row.RunNumber), row.WorkflowID
				if kind == "tasks" {
					key.htmlURL, key.target = row.HTMLURL, row.TargetURL
				}
			}
			// A job without its own ID may cross a page boundary only
			// when its links distinguish it from earlier jobs of that run.
			if prev := seen[key]; prev != 0 && (prev != page || kind == "runs" || row.ID != 0) {
				return nil, errors.New("overlapping Actions pages")
			}
			seen[key] = page
			if (row.HeadSHA != "" || row.CommitSHA != "") && row.HeadSHA != sha && row.CommitSHA != sha ||
				branch != "" && (row.HeadBranch != "" || row.PrettyRef != "") && row.HeadBranch != branch && row.PrettyRef != branch {
				if row.ID != 0 {
					if i, ok := byID[row.ID]; ok && i >= 0 {
						return nil, errors.New("conflicting Actions head")
					}
					byID[row.ID] = -1
				}
				continue
			}
			head, ref := row.HeadSHA, row.HeadBranch
			if kind == "runs" {
				if err := row.normalize(); err != nil {
					return nil, err
				}
				// Forgejo and Gitea use different run counters.
				if len(out) > 0 && (row.RunNumber == 0) != (out[0].RunNumber == 0) {
					return nil, errors.New("inconsistent workflow run format")
				}
				head, ref = row.CommitSHA, row.PrettyRef
			} else if row.CommitSHA != "" && row.CommitSHA != head ||
				row.PrettyRef != "" && row.PrettyRef != ref ||
				row.IndexInRepo != 0 && row.IndexInRepo != row.RunNumber {
				return nil, errors.New("conflicting task identity")
			} else if row.Conclusion != "" && row.Conclusion != row.Status {
				return nil, errors.New("conflicting task result")
			}
			if head != sha || branch != "" && ref != branch {
				return nil, errors.New("incomplete staging identity")
			}
			// Attempts of one ID must describe the same workflow run.
			if row.ID != 0 {
				if i, ok := byID[row.ID]; ok {
					if i < 0 {
						return nil, errors.New("conflicting Actions head")
					}
					prev := out[i]
					if row.WorkflowID != prev.WorkflowID || row.IndexInRepo != prev.IndexInRepo || row.RunNumber != prev.RunNumber ||
						cmp.Or(row.Event, row.TriggerEvent) != cmp.Or(prev.Event, prev.TriggerEvent) {
						return nil, errors.New("inconsistent Actions identity across attempts")
					}
				}
				byID[row.ID] = len(out)
			}
			out = append(out, row)
		}
		read += len(body.WorkflowRuns)
		if counts := header.Values("X-Total-Count"); len(counts) > 0 {
			n, err := strconv.Atoi(counts[0])
			if err != nil || len(counts) != 1 || body.TotalCount != nil && *body.TotalCount != n {
				return nil, errors.New("invalid Actions count header")
			}
			body.TotalCount = &n
		}
		if page > 1 && (body.TotalCount != nil) != (total >= 0) {
			return nil, errors.New("inconsistent Actions count availability")
		}
		next := hasNext(header)
		if n := body.TotalCount; n != nil {
			if page == 1 {
				total = *n
				// Even a single matching run can fill a server-capped page.
				pageCounts = total == read
			}
			if pageCounts && *n == len(body.WorkflowRuns) {
				total = read
			} else if *n < 0 || *n != total || pageCounts && read != total {
				return nil, errors.New("inconsistent Actions count")
			}
		}
		if len(body.WorkflowRuns) == 0 {
			if more || next || total >= 0 && total != read || read > 0 && body.WorkflowRuns == nil {
				return nil, errors.New("incomplete Actions page")
			}
			return out, nil
		}
		if !pageCounts && total >= 0 && read >= total {
			if next || read > total {
				return nil, errors.New("unexpected Actions continuation")
			}
			return out, nil
		}
		more = next
		page++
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
	path := fmt.Sprintf("/repos/%s/pulls/%d/reviews", repoPath(owner, repo), index)
	return issuePages(ctx, c, path, func(r Review) int64 { return r.ID })
}

// A short page may be a server cap. Never count overlapping reviews twice
// or infer a live schedule from a truncated timeline.
func issuePages[T any](ctx context.Context, c *Client, path string, id func(T) int64) ([]T, error) {
	timeline := strings.HasSuffix(path, "/timeline")
	limit := issuePageLimit
	if strings.HasSuffix(path, "/pulls?state=open") && !c.smallPRPages.Load() {
		limit = 100
	}
	if strings.Contains(path, "?") {
		path += "&"
	} else {
		path += "?"
	}
	var rows []T
	seen := make(map[int64]bool)
	total, more := -1, false
	var counted bool
	for page := 1; ; page++ {
		var header http.Header
		url := fmt.Sprintf("%slimit=%d&page=%d", path, limit, page)
		data, status, err := c.requestWithHeaders(ctx, http.MethodGet, url, nil, &header)
		// Remember only a rejected page size. Never mix offsets in one scan.
		if page == 1 && limit > issuePageLimit && (status == 400 || status == 422) {
			c.smallPRPages.Store(true)
			limit = issuePageLimit
			page--
			continue
		}
		if err != nil {
			return nil, err
		}
		// Both forges can return null past the last timeline page.
		// The continuation and count checks below still apply.
		var batch []T
		if err := json.Unmarshal(data, &batch); err != nil {
			return nil, errors.New("invalid issue page")
		}
		counts := header.Values("X-Total-Count")
		if page == 1 {
			counted = len(counts) == 1
		}
		if batch == nil && (!timeline || page == 1 || !counted || len(counts) == 0) {
			return nil, errors.New("missing issue page")
		}
		if len(counts) > 0 || timeline && total >= 0 {
			n, err := strconv.Atoi(header.Get("X-Total-Count"))
			if err != nil || len(counts) != 1 || n < len(batch) || total >= 0 && total != n {
				return nil, errors.New("inconsistent issue count")
			}
			// Forgejo can report the number of events on this page as the total.
			if !timeline || n > len(batch) {
				total = n
				if page == 1 {
					rows = make([]T, 0, min(n, 1024))
				}
			}
		}
		for _, row := range batch {
			key := id(row)
			if key <= 0 || seen[key] {
				return nil, errors.New("invalid or duplicate issue entry")
			}
			seen[key] = true
		}
		rows = append(rows, batch...)
		next := hasNext(header)
		if len(batch) == 0 && (more || next || total > len(rows)) ||
			total >= 0 && (len(rows) > total || next && len(rows) == total) {
			return nil, errors.New("incomplete issue pagination")
		}
		if len(batch) == 0 || len(rows) == total {
			return rows, nil
		}
		more = next
	}
}

// ProtectedBranch returns the first matching rule in the forge's ordered
// list. A lookup by name alone misses rules covering several branches.
func (c *Client) ProtectedBranch(ctx context.Context, owner, repo, branch string) (BranchProtection, error) {
	var header http.Header
	endpoint := fmt.Sprintf("/repos/%s/branch_protections", repoPath(owner, repo))
	data, status, err := c.requestWithHeaders(ctx, http.MethodGet, endpoint, nil, &header)
	if err != nil {
		return BranchProtection{}, err
	}
	var rules []BranchProtection
	if err := json.Unmarshal(data, &rules); err != nil {
		return BranchProtection{}, err
	}
	// Both providers return the full list. Never infer a missing rule
	// (and potentially create one) from a partial response.
	counts := header.Values("X-Total-Count")
	if status != http.StatusOK || rules == nil || hasNext(header) ||
		len(counts) > 1 || len(counts) == 1 && counts[0] != strconv.Itoa(len(rules)) {
		return BranchProtection{}, errors.New("incomplete branch protection rules")
	}
	for _, rule := range rules {
		match, err := matchBranchRule(rule.RuleName, branch)
		if err != nil {
			return BranchProtection{}, err
		}
		if match {
			return rule, nil
		}
	}
	return BranchProtection{}, nil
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
