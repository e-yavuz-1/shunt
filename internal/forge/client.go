// Package forge is a minimal Forgejo (Gitea-compatible) API client covering
// exactly what the merge queue needs: discovering auto-merge PRs, driving the
// required status check, merging, and reading gate-CI results.
package forge

import (
	"bytes"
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
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrNotFound    = errors.New("forge: not found")
	ErrUnavailable = errors.New("forge: unavailable")
	ErrRateLimited = errors.New("forge: rate limited")
	ErrInvalidTree = errors.New("forge: invalid staging tree")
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
	Required      *RequiredChecks

	ScheduleActors      *ScheduleRules
	RequireScheduleHead bool
	StrictPagination    bool
	HoldComments        bool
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
	background   bool
	outage       outageCircuit
	catalog      atomic.Pointer[labelCatalog]
	prPageSize   atomic.Int32
	largePRProbe atomic.Bool
	growthFrom   atomic.Int32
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
	Schedule  AutomergeState `json:"-"`
	UpdatedAt time.Time      `json:"updated_at"`

	Mergeable *bool `json:"mergeable,omitempty"`

	Body   string `json:"body,omitempty"`
	Number int    `json:"number"`
	Title  string `json:"title"`
	State  string `json:"state"`
	Merged bool   `json:"merged"`

	// MergeParentSHA is the first parent of the reported merge commit.
	MergeCommitSHA string `json:"merge_commit_sha"`
	MergeParentSHA string `json:"-"`
	MergeTreeSHA   string `json:"-"`

	Head struct {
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
	EventID   int64
	HeadSHA   string
	Scheduled bool
	UpdatedAt time.Time
}

func (s AutomergeState) ForHead(sha string) bool {
	return s.Scheduled && (s.HeadSHA == "" || s.HeadSHA == sha)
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
	TargetURL   string    `json:"target_url"`
	ID          int64     `json:"id"`
	Status      string    `json:"status"`
	Description string    `json:"description"`
	Context     string    `json:"context"`
	CreatedAt   time.Time `json:"created_at"`
}

type timelineComment struct {
	User struct {
		Login string `json:"login"`
	} `json:"user"`
	Body      string    `json:"body"`
	ID        int64     `json:"id"`
	Type      string    `json:"type"`
	CreatedAt time.Time `json:"created_at"`
}

type workflowTask workflowRun
type tasksResponse = actionPage[workflowTask]

type workflowRun struct {
	HeadSHA    string          `json:"head_sha,omitempty"`
	HeadBranch string          `json:"head_branch,omitempty"`
	RunNumber  int             `json:"run_number,omitempty"`
	Path       string          `json:"path,omitempty"`
	Conclusion string          `json:"conclusion,omitempty"`
	Completed  json.RawMessage `json:"completed_at,omitempty"`
	TargetURL  string          `json:"target_url,omitempty"`

	Started json.RawMessage `json:"started_at,omitempty"`
	Stopped json.RawMessage `json:"stopped_at,omitempty"`

	Attempt      int    `json:"run_attempt,omitempty"`
	TriggerEvent string `json:"trigger_event"`
	TriggerUser  struct {
		Login string `json:"login"`
	} `json:"trigger_user"`

	ID          int64  `json:"id"`
	Event       string `json:"event"`
	CommitSHA   string `json:"commit_sha"`
	PrettyRef   string `json:"prettyref"`
	IndexInRepo int    `json:"index_in_repo"`
	WorkflowID  string `json:"workflow_id"`
	Status      string `json:"status"`
	HTMLURL     string `json:"html_url"`
}

// Gitea reports run progress separately from the terminal conclusion.
// Never combine identities from different response formats.
func (r *workflowRun) UnmarshalJSON(data []byte) error {
	type native workflowRun
	if err := json.Unmarshal(data, (*native)(r)); err != nil {
		return err
	}
	return r.normalize()
}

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
	r.Stopped = r.Completed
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

// Forgejo and Gitea use different counters to order workflow runs.
func (r *workflowRun) checkFormat(previous []workflowRun) error {
	if len(previous) > 0 && (r.RunNumber == 0) != (previous[0].RunNumber == 0) {
		return errors.New("inconsistent workflow run format")
	}
	return nil
}

type runsResponse = actionPage[workflowRun]

type actionPage[T any] struct {
	WorkflowRuns []T `json:"workflow_runs"`
	TotalCount   int `json:"total_count,omitempty"`
	more         bool
	pageCounts   bool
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

// A targeted ownership scan needs no titles, bodies or timestamps.
type headOwner struct {
	Number int    `json:"number"`
	State  string `json:"state"`
	Merged bool   `json:"merged"`
	Head   struct {
		Sha string `json:"sha"`
	} `json:"head"`
	Base struct {
		Ref string `json:"ref"`
	} `json:"base"`
}

func (p headOwner) head() (int, string) { return p.Number, p.Head.Sha }

// ListOpenPRs returns open PRs, optionally filtered to those targeting base.
func (c *Client) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]PullRequest, error) {
	if check, ok := ctx.Value(headCheck{}).(headCheck); ok && check.sha != "" {
		owners, err := openPRs[headOwner](ctx, c, owner, repo)
		if err != nil || len(owners) == 0 || base != "" && owners[0].Base.Ref != base {
			return nil, err
		}
		// A second match or a different owner already returned ErrSharedHead.
		p := owners[0]
		pr := PullRequest{Number: p.Number, State: p.State, Merged: p.Merged, Base: p.Base}
		pr.Head.Sha = p.Head.Sha
		return []PullRequest{pr}, nil
	}
	prs, err := openPRs[PullRequest](ctx, c, owner, repo)
	if err != nil || base == "" {
		return prs, err
	}
	var out []PullRequest
	for _, p := range prs {
		if p.Base.Ref == base {
			out = append(out, p)
		}
	}
	return out, nil
}

type batchLookup struct{}

type batchHint struct {
	numbers  []int
	oldest   bool
	rejected atomic.Bool
}

// WithBatchLookup limits a read-only refresh to known PR numbers.
// A head ownership check always takes precedence over this hint.
func WithBatchLookup(ctx context.Context, numbers []int, oldest bool) context.Context {
	return context.WithValue(ctx, batchLookup{}, &batchHint{numbers: numbers, oldest: oldest})
}

// BatchSortRejected reports a rejected ordering hint for this refresh only.
func BatchSortRejected(ctx context.Context) bool {
	h, ok := ctx.Value(batchLookup{}).(*batchHint)
	return ok && h.rejected.Load()
}

type headCheck struct {
	number int
	sha    string
}

// WithHeadCheck requires a complete listing even on forges that cap pages.
// A nonempty SHA requests only ownership fields and permits early rejection, never early approval.
func WithHeadCheck(ctx context.Context, number int, sha string) context.Context {
	return context.WithValue(ctx, headCheck{}, headCheck{number, sha})
}

var ErrSharedHead = errors.New("forge: another open pull request shares the head")
var errOpenCount = errors.New("inconsistent open pull request count")

func (pr PullRequest) head() (int, string) { return pr.Number, pr.Head.Sha }

func hasNext(header http.Header) bool {
	for _, link := range strings.Split(strings.Join(header.Values("Link"), ","), ",") {
		_, params, ok := strings.Cut(link, ">")
		if !ok {
			continue
		}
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

const largePRPage = 500

type prPageKey struct{}

var prPages = sync.Pool{New: func() any { return new(bytes.Buffer) }}

func openPRs[T interface{ head() (int, string) }](ctx context.Context, c *Client, owner, repo string) ([]T, error) {
	// Each scan decodes its pages serially. Reuse only the read buffer,
	// never the response or the ownership decision.
	page := prPages.Get().(*bytes.Buffer)
	defer func() {
		if page.Cap() <= 4<<20 {
			page.Reset()
			clear(page.Bytes()[:page.Cap()])
			prPages.Put(page)
		}
	}()
	ctx = context.WithValue(ctx, prPageKey{}, page)
	prs, err := readOpenPRs[T](ctx, c, owner, repo)
	// Native landing can change the count between pages. Discard the entire
	// scan and check ownership once more, never combining two snapshots.
	if _, guard := ctx.Value(headCheck{}).(headCheck); guard && errors.Is(err, errOpenCount) {
		prs, err = readOpenPRs[T](ctx, c, owner, repo)
	}
	return prs, err
}

func readOpenPRs[T interface{ head() (int, string) }](ctx context.Context, c *Client, owner, repo string) ([]T, error) {
	path := "/repos/" + repoPath(owner, repo) + "/pulls?state=open"
	target, guard := ctx.Value(headCheck{}).(headCheck)
	// Remember only the supported page size. Each check still reads fresh PRs.
	size := c.prPageSize.Load()
	hint := &batchHint{}
	if !guard && !c.cfg.StrictPagination {
		if batch, ok := ctx.Value(batchLookup{}).(*batchHint); ok {
			hint = batch
		}
		if size < 100 && len(hint.numbers) == 0 {
			return listPages[T](ctx, c, path)
		}
	}
	wanted := hint.numbers
	limit := issuePageLimit
	if guard && size > 100 {
		limit = int(size)
	} else if size >= 100 || guard && size == 0 {
		limit = 100
	}
	oldest := hint.oldest && len(wanted) > 0
	if oldest {
		limit = min(limit, len(wanted))
		path += "&sort=oldest"
	}
	var header http.Header
	total := -1
	next := pageDecoder(ctx, c, path, limit, &header)
	var prs, batch []T
	var continuation bool
	var seen map[int]bool
	for {
		// Retained PRs are copied below. Clear every field before decoding
		// so a missing head cannot inherit the previous page's SHA.
		clear(batch)
		batch = batch[:0]
		err := next(&batch)
		var status *httpStatusError
		if len(seen) == 0 && errors.As(err, &status) && (status.status == 400 || status.status == 422) {
			if oldest {
				hint.rejected.Store(true)
				return readOpenPRs[T](WithBatchLookup(ctx, hint.numbers, false), c, owner, repo)
			}
			if limit == issuePageLimit {
				return nil, err
			}
			if prior := int(c.growthFrom.Load()); limit == largePRPage && prior > 100 {
				limit = prior
			} else if limit > 100 {
				limit = 100
			} else {
				limit = issuePageLimit
			}
			c.prPageSize.Store(int32(limit))
			next = pageDecoder(ctx, c, path, limit, &header)
			continue
		}
		if err != nil {
			return nil, err
		}
		if batch == nil {
			return nil, errors.New("missing pull request page")
		}
		// Only a consistent total can replace the final empty page.
		count, parseErr := strconv.Atoi(header.Get("X-Total-Count"))
		valid := parseErr == nil && count >= 0 && len(header.Values("X-Total-Count")) == 1
		if len(seen) == 0 && valid {
			total = count
			if limit == 100 && count >= len(batch) && len(batch) > issuePageLimit {
				c.prPageSize.CompareAndSwap(0, 100)
			}
		}
		read := len(seen) + len(batch)
		if total >= 0 && valid && count != total {
			return nil, fmt.Errorf("%w: initial=%d current=%d read=%d", errOpenCount, total, count, read)
		}
		if total >= 0 && (!valid || read > total || len(batch) == 0 && read < total) {
			return nil, errors.New("incomplete open pull request listing")
		}
		if len(batch) == 0 {
			if continuation || hasNext(header) {
				return nil, errors.New("empty pull request page with continuation")
			}
			return prs, nil
		}
		// Some servers reject 500 but can serve the whole list in one page.
		// Use the count only to size the next scan. If the list grows, try
		// the maximum once and remember the last working size for fallback.
		if guard && len(seen) == 0 && len(batch) == limit && total != limit {
			switch {
			case limit == 100 && c.largePRProbe.CompareAndSwap(false, true):
				size := largePRPage
				if total > limit {
					size = min(total, largePRPage)
				}
				c.prPageSize.Store(int32(size))
			case limit > 100 && limit < largePRPage && c.growthFrom.CompareAndSwap(0, int32(limit)):
				c.prPageSize.Store(largePRPage)
			}
		}
		if limit > 100 && (len(seen) == 0 && len(batch) <= 100 && total > len(batch) ||
			len(seen) > 0 && len(seen) <= 100) {
			c.prPageSize.Store(100)
		}
		if seen == nil {
			seen = make(map[int]bool, min(largePRPage, max(len(batch), total)))
		}
		continuation = hasNext(header)
		for _, pr := range batch {
			n, sha := pr.head()
			if n <= 0 || seen[n] {
				return nil, errors.New("missing or duplicate open PR number")
			}
			if guard && sha == "" {
				return nil, errors.New("missing pull request head")
			}
			seen[n] = true
			if target.sha != "" && sha == target.sha {
				if n != target.number {
					return nil, ErrSharedHead
				}
				prs = append(prs, pr)
			}
		}
		if target.sha == "" {
			prs = append(prs, batch...)
		}
		for len(wanted) > 0 && seen[wanted[0]] {
			wanted = wanted[1:]
			if len(wanted) == 0 {
				return prs, nil
			}
		}
		// Continue through a silent cap while every row matches the prefix.
		// If sorting was ignored or an older PR reopened, avoid tiny pages.
		if oldest && limit < issuePageLimit && len(seen)+len(wanted) > limit {
			return readOpenPRs[T](WithBatchLookup(ctx, hint.numbers, false), c, owner, repo)
		}
		if !c.cfg.StrictPagination && len(seen) == total && !continuation {
			return prs, nil
		}
	}
}

type gitCommit struct {
	SHA    string `json:"sha"`
	Commit struct {
		Tree struct {
			SHA string `json:"sha"`
		} `json:"tree"`
	} `json:"commit"`
	Parents []struct {
		SHA string `json:"sha"`
	} `json:"parents"`
}

func (c *Client) gitCommit(ctx context.Context, owner, repo, sha string) (gitCommit, error) {
	var commit gitCommit
	path := fmt.Sprintf("/repos/%s/git/commits/%s?stat=false&files=false&verification=false", repoPath(owner, repo), url.PathEscape(sha))
	data, err := c.doRaw(ctx, http.MethodGet, path, nil)
	if err == nil {
		err = json.Unmarshal(data, &commit)
	}
	return commit, err
}

// CommitTree returns only unambiguous API evidence for a read-only report.
func (c *Client) CommitTree(ctx context.Context, owner, repo, sha string) (string, error) {
	commit, err := c.gitCommit(ctx, owner, repo, sha)
	if err != nil {
		return "", err
	}
	if commit.SHA != sha || commit.Commit.Tree.SHA == "" || commit.Commit.Tree.SHA == sha {
		return "", ErrInvalidTree
	}
	return commit.Commit.Tree.SHA, nil
}

// StagingTrees walks Shunt's --no-ff merges backwards. Each second parent
// must be the tested PR head, even when the batch contains a prior prefix.
func (c *Client) StagingTrees(ctx context.Context, owner, repo, sha string, prs []PullRequest) (map[int]string, error) {
	trees := make(map[int]string, len(prs))
	for i := len(prs) - 1; i >= 0; i-- {
		commit, err := c.gitCommit(ctx, owner, repo, sha)
		if err != nil {
			return nil, err
		}
		pr := prs[i]
		if sha == "" || commit.SHA != sha || commit.Commit.Tree.SHA == "" || commit.Commit.Tree.SHA == sha || len(commit.Parents) != 2 ||
			commit.Parents[0].SHA == "" || pr.Head.Sha == "" || commit.Parents[1].SHA != pr.Head.Sha {
			return nil, fmt.Errorf("%w for PR #%d", ErrInvalidTree, pr.Number)
		}
		trees[pr.Number] = commit.Commit.Tree.SHA
		sha = commit.Parents[0].SHA
	}
	return trees, nil
}

// GetPRState reads the PR without resolving its merge commit.
func (c *Client) GetPRState(ctx context.Context, owner, repo string, index int) (PullRequest, error) {
	var pr PullRequest
	data, err := c.doRaw(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/pulls/%d", repoPath(owner, repo), index), nil)
	if err == nil {
		err = json.Unmarshal(data, &pr)
	}
	return pr, err
}

// MergeParentError preserves the complete PR when only the commit read failed.
type MergeParentError struct {
	PR  PullRequest
	Err error
}

func (e *MergeParentError) Error() string {
	return fmt.Sprintf("read merge commit for PR #%d: %v", e.PR.Number, e.Err)
}

func (e *MergeParentError) Unwrap() error { return e.Err }

// GetPR fetches a single pull request.
func (c *Client) GetPR(ctx context.Context, owner, repo string, index int) (PullRequest, error) {
	pr, err := c.GetPRState(ctx, owner, repo, index)
	if err != nil || !pr.Merged || pr.MergeCommitSHA == "" {
		return pr, err
	}
	// The branch may have advanced while native auto-merge was running.
	// A tip match alone cannot tell us what the forge merged onto.
	commit, err := c.gitCommit(ctx, owner, repo, pr.MergeCommitSHA)
	if errors.Is(err, ErrNotFound) {
		// The PR exists. A missing commit cannot prove it left the queue.
		return PullRequest{}, &MergeParentError{pr, errors.New("missing merge commit")}
	}
	if err != nil {
		// Outages, rate limits and interrupted requests still stop the tick.
		switch err.(type) {
		case *httpStatusError, *json.SyntaxError, *json.UnmarshalTypeError:
			return PullRequest{}, &MergeParentError{pr, err}
		}
		return PullRequest{}, fmt.Errorf("read merge commit for PR #%d: %w", index, err)
	}
	if commit.SHA == pr.MergeCommitSHA && commit.Commit.Tree.SHA != commit.SHA {
		pr.MergeTreeSHA = commit.Commit.Tree.SHA
	}
	if (commit.SHA == "" || commit.SHA == pr.MergeCommitSHA) && len(commit.Parents) > 0 {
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
	seen := make(map[int64]bool)
	var latest, push timelineComment
	var lastID int64
	var lastAt time.Time
	var header http.Header
	read, total := 0, -1
	var continuation, counted bool
	next := pagesWithHeaders[[]timelineComment](ctx, c, fmt.Sprintf("/repos/%s/issues/%d/timeline", repoPath(owner, repo), index), issuePageLimit, &header)
	for {
		comments, err := next()
		if err != nil {
			return AutomergeState{}, err
		}
		// Forgejo may report the page length as the total. Only a larger
		// count establishes a collection size. Otherwise probe the next page.
		count, countErr := strconv.Atoi(header.Get("X-Total-Count"))
		counts := header.Values("X-Total-Count")
		if len(counts) > 0 && (len(counts) != 1 || countErr != nil || count < len(comments)) {
			return AutomergeState{}, errors.New("invalid timeline count")
		}
		if read == 0 {
			counted = len(counts) == 1
		}
		if total < 0 && count > len(comments) {
			total = count
		}
		// Some forges return null past the end of a counted timeline.
		if comments == nil && (read == 0 || !counted || len(counts) == 0 || count != 0 && count != read) {
			return AutomergeState{}, errors.New("missing timeline page")
		}
		for _, comment := range comments {
			if strict && (comment.Type == "pull_push" || comment.Type == "pull_scheduled_merge" || comment.Type == "pull_cancel_scheduled_merge") {
				if comment.ID <= lastID || comment.CreatedAt.IsZero() || comment.CreatedAt.Before(lastAt) {
					return AutomergeState{}, nil
				}
				lastID, lastAt = comment.ID, comment.CreatedAt
			}
			if (strict || c.cfg.RequireScheduleHead) && comment.Type == "pull_push" && comment.ID > push.ID {
				push = comment
			}
			if comment.Type != "pull_scheduled_merge" && comment.Type != "pull_cancel_scheduled_merge" {
				continue
			}
			if comment.ID <= 0 || seen[comment.ID] {
				return AutomergeState{}, errors.New("missing or duplicate schedule transition ID")
			}
			seen[comment.ID] = true
			if latest.ID != 0 && latest.CreatedAt.IsZero() != comment.CreatedAt.IsZero() {
				return AutomergeState{}, errors.New("inconsistent schedule transition timestamps")
			}
			if later(comment.ID, comment.CreatedAt, latest.ID, latest.CreatedAt) {
				latest = comment
			}
		}
		read += len(comments)
		if total >= 0 && (count != total || read > total) {
			return AutomergeState{}, errors.New("inconsistent timeline count")
		}
		more := hasNext(header)
		if len(comments) == 0 && (continuation || more || read < total) || read == total && more {
			return AutomergeState{}, errors.New("incomplete timeline")
		}
		continuation = more
		if len(comments) == 0 || !c.cfg.StrictPagination && read == total {
			break
		}
	}
	state := AutomergeState{EventID: latest.ID, Scheduled: latest.Type == "pull_scheduled_merge", UpdatedAt: latest.CreatedAt}
	if state.Scheduled && (strict || c.cfg.RequireScheduleHead) {
		// Forgejo records commits oldest first. A subsequent push requires a new schedule.
		var body struct {
			Commits []string `json:"commit_ids"`
		}
		if push.ID > 0 && push.ID < latest.ID && json.Unmarshal([]byte(push.Body), &body) == nil && len(body.Commits) > 0 {
			state.HeadSHA = body.Commits[len(body.Commits)-1]
		}
		state.Scheduled = state.HeadSHA != ""
		if strict {
			state.Scheduled = validHead(state.HeadSHA) && rule.allows(ctx, c, latest.User.Login)
		}
	}
	return state, nil
}

func (c *Client) AutomergeScheduled(ctx context.Context, owner, repo string, index int) (bool, error) {
	state, err := c.AutomergeState(ctx, owner, repo, index)
	return state.Scheduled, err
}

func (c *Client) LatestCommitStatus(ctx context.Context, owner, repo, sha, statusContext string) (CommitStatus, bool, error) {
	statuses, err := c.CommitStatuses(ctx, owner, repo, sha)
	for _, status := range statuses {
		if status.Context == statusContext {
			return status, true, nil
		}
	}
	return CommitStatus{}, false, err
}

// CommitStatuses returns the latest commit status per context on sha. It reads
// the status list with explicit pages and picks the newest status per context
// client-side: the combined status endpoint slices to a default page of 30
// without a defined order, which can hide a required check on busy commits.
func (c *Client) CommitStatuses(ctx context.Context, owner, repo, sha string) ([]CommitStatus, error) {
	path := fmt.Sprintf("/repos/%s/commits/%s/statuses", repoPath(owner, repo), url.PathEscape(sha))
	statuses, err := listPages[CommitStatus](ctx, c, path)
	if err != nil {
		return nil, err
	}
	byContext := map[string]CommitStatus{}
	seen := make(map[int64]bool)
	for _, status := range statuses {
		if status.ID != 0 && seen[status.ID] {
			return nil, errors.New("duplicate commit status ID")
		}
		seen[status.ID] = true
		cur, ok := byContext[status.Context]
		if ok && cur.CreatedAt.IsZero() != status.CreatedAt.IsZero() {
			return nil, errors.New("inconsistent commit status timestamps")
		}
		newer := status.ID > cur.ID
		if !ok || status.ID == 0 || cur.ID == 0 {
			newer = later(status.ID, status.CreatedAt, cur.ID, cur.CreatedAt)
		}
		if !ok || newer {
			byContext[status.Context] = status
		}
	}
	out := make([]CommitStatus, 0, len(byContext))
	for _, s := range byContext {
		out = append(out, s)
	}
	return out, nil
}

// RunStatus returns the aggregate gate workflow status for (sha, branch), or ""
// if no run exists yet. Prefer Forgejo's run-level status because dependent task
// rows are materialized lazily in multi-job workflows.
func (c *Client) RunStatus(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	if c.cfg.Required != nil {
		return c.requiredStatus(ctx, owner, repo, sha, branch)
	}
	runs, err := gateRows(ctx, c, owner, repo, sha, branch, "runs", runPageLimit)
	if err == nil {
		latest := latestRuns(runs, sha, branch)
		measureRuns(ctx, latest)
		return aggregateStatus(latest), nil
	} else if !errors.Is(err, ErrNotFound) {
		return "", err
	}

	tasks, err := gateRows(ctx, c, owner, repo, sha, branch, "tasks", taskPageLimit)
	if err != nil {
		return "", err
	}

	var statuses []string
	latest := latestTasks(tasks, sha, branch)
	if target, ok := ctx.Value(targetKey{}).(*RunTarget); ok {
		target.tasks = latest
	}
	for _, task := range latest {
		statuses = append(statuses, task.Status)
	}
	return gateStatus(statuses), nil
}

type targetKey struct{}

// RunTarget captures only the rows selected by a single RunStatus call.
type RunTarget struct {
	runs  map[string]workflowRun
	tasks []workflowRun
}

func WithRunTarget(ctx context.Context, target *RunTarget) context.Context {
	return context.WithValue(ctx, targetKey{}, target)
}

// RunTargetURL links to the workflow explaining the gate verdict.
func (c *Client) RunTargetURL(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	runs, err := gateRows(ctx, c, owner, repo, sha, branch, "runs", runPageLimit)
	var target RunTarget
	if err == nil {
		target.runs = latestRuns(runs, sha, branch)
	} else if errors.Is(err, ErrNotFound) {
		tasks, err := gateRows(ctx, c, owner, repo, sha, branch, "tasks", taskPageLimit)
		if err != nil {
			return "", err
		}
		target.tasks = latestTasks(tasks, sha, branch)
	} else {
		return "", err
	}
	url, _ := target.URL("")
	return url, nil
}

// URL distinguishes a verdict without a link from an adapter that did not
// supply rows. Only the latter needs a separate lookup.
func (t RunTarget) URL(verdict string) (string, bool) {
	rows := t.tasks
	if t.runs != nil {
		rows = make([]workflowRun, 0, len(t.runs))
		for _, run := range t.runs {
			rows = append(rows, run)
		}
	}
	if verdict == "" {
		statuses := make([]string, 0, len(rows))
		for _, row := range rows {
			statuses = append(statuses, row.Status)
		}
		verdict = gateStatus(statuses)
	}
	var number int
	var target string
	for _, row := range rows {
		n := cmp.Or(row.IndexInRepo, row.RunNumber)
		if row.Status == verdict && (n > number || n == number && target == "") {
			number, target = n, cmp.Or(row.HTMLURL, row.TargetURL)
		}
	}
	return target, rows != nil
}

func latestTasks(tasks []workflowRun, sha, branch string) []workflowRun {
	matches := func(task workflowRun) bool {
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
	var matched []workflowRun
	for _, task := range tasks {
		if matches(task) && events.check(task.Event, task.TriggerEvent) == "push" && latest[task.WorkflowID] == (attempt{task.RunNumber, task.Attempt}) {
			if task.Conclusion != "" && task.Conclusion != task.Status {
				return nil
			}
			matched = append(matched, task)
		}
	}
	return matched
}

// Older servers omit events entirely. A partial omission is ambiguous.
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
	return stagingEvent(event, trigger)
}

func stagingEvent(event, trigger string) string {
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
	return aggregateStatus(latestRuns(runs, sha, branch))
}

func aggregateStatus(latest map[string]workflowRun) string {
	statuses := make([]string, 0, len(latest))
	for _, run := range latest {
		statuses = append(statuses, run.Status)
	}
	return gateStatus(statuses)
}

// Skipped jobs are neutral. A gate needs at least one completed success.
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

// The run count cannot prove completeness if the forge advertises another page.
func actionPages[T any](ctx context.Context, c *Client, path string, limit int) func() (actionPage[T], error) {
	var header http.Header
	// Older servers may supply the count only in the response header.
	type response struct {
		WorkflowRuns []T  `json:"workflow_runs"`
		TotalCount   *int `json:"total_count"`
	}
	next := pagesWithHeaders[response](ctx, c, path, limit, &header)
	read := 0
	var continuation, pageCounts bool
	return func() (actionPage[T], error) {
		body, err := next()
		var status *httpStatusError
		if read == 0 && limit > 50 && errors.As(err, &status) && (status.status == 400 || status.status == 422) {
			limit = 50
			next = pagesWithHeaders[response](ctx, c, path, limit, &header)
			body, err = next()
		}
		if err != nil {
			return actionPage[T]{}, err
		}
		page := actionPage[T]{WorkflowRuns: body.WorkflowRuns, more: hasNext(header)}
		read += len(page.WorkflowRuns)
		counts := header.Values("X-Total-Count")
		if body.TotalCount != nil {
			page.TotalCount = *body.TotalCount
		} else if len(counts) == 1 {
			page.TotalCount, err = strconv.Atoi(counts[0])
		}
		counted := body.TotalCount != nil || len(counts) != 0
		size := len(page.WorkflowRuns)
		if read == size {
			// A matching first count may describe just this page, even for
			// one filtered run. Strict mode rejects any count overrun.
			pageCounts = !c.cfg.StrictPagination && counted && size > 0 && page.TotalCount == size
		}
		if err != nil || len(counts) > 1 || len(counts) == 1 && counts[0] != strconv.Itoa(page.TotalCount) ||
			size == 0 && (continuation || page.more) {
			return page, errors.New("inconsistent action pagination")
		}
		continuation = page.more
		if pageCounts {
			if !counted || body.WorkflowRuns == nil || page.TotalCount != size && (size != 0 || page.TotalCount != read) {
				return page, errors.New("inconsistent action page count")
			}
			page.TotalCount, page.more, page.pageCounts = 0, size > 0, true
		} else if counted && (read > page.TotalCount || page.more && read == page.TotalCount) {
			return page, errors.New("inconsistent action pagination")
		}
		return page, nil
	}
}

// Decode both wire formats before normalizing. A row for a different
// commit need not supply complete staging evidence.
func gateRows(ctx context.Context, c *Client, owner, repo, sha, branch, kind string, limit int) ([]workflowRun, error) {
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
	path := "/repos/" + repoPath(owner, repo) + "/actions/" + kind
	if kind == "runs" {
		path += "?head_sha=" + url.QueryEscape(sha)
	}
	next := actionPages[workflowTask](ctx, c, path, limit)
	total, read := -1, 0
	for page := 1; ; page++ {
		body, err := next()
		if err != nil {
			if page > 1 && errors.Is(err, ErrNotFound) {
				return nil, errors.New("missing Actions page")
			}
			return nil, err
		}
		if page == 1 {
			total = body.TotalCount
		}
		if total != body.TotalCount || total < 0 || body.WorkflowRuns == nil && (read > 0 || c.cfg.StrictPagination) {
			return nil, errors.New("inconsistent Actions page")
		}
		for _, item := range body.WorkflowRuns {
			row := workflowRun(item)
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
				if err := row.checkFormat(out); err != nil {
					return nil, err
				}
				head, ref = row.CommitSHA, row.PrettyRef
			} else if row.CommitSHA != "" && row.CommitSHA != head ||
				row.PrettyRef != "" && row.PrettyRef != ref ||
				row.IndexInRepo != 0 && row.IndexInRepo != row.RunNumber {
				return nil, errors.New("conflicting task identity")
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
		if len(body.WorkflowRuns) == 0 {
			if total != 0 && read != total {
				return nil, errors.New("incomplete Actions page")
			}
			return out, nil
		}
		if total == read && !c.cfg.StrictPagination {
			return out, nil
		}
	}
}

func (c *Client) listActionRuns(ctx context.Context, owner, repo, sha string) ([]workflowRun, error) {
	path := "/repos/" + repoPath(owner, repo) + "/actions/runs"
	filter := ""
	if sha != "" {
		filter = "?head_sha=" + url.QueryEscape(sha)
	}
	next := actionPages[workflowRun](ctx, c, path+filter, runPageLimit)
	return listActions(c, func() (runsResponse, error) {
		page, err := next()
		if err == nil && filter != "" && !c.cfg.StrictPagination {
			filter = ""
			for _, run := range page.WorkflowRuns {
				if run.CommitSHA != sha {
					// Restart unfiltered before collecting any pages.
					next = actionPages[workflowRun](ctx, c, path, runPageLimit)
					return next()
				}
			}
		}
		return page, err
	})
}

// A server may cap the page size below the requested limit. Never accept a
// partial result when it reports more entries than we have seen.
// Without a reliable total, require an explicit empty page.
func listActions[T any](c *Client, next func() (actionPage[T], error)) ([]T, error) {
	var out []T
	total := 0
	for {
		page, err := next()
		if err != nil {
			if len(out) > 0 && errors.Is(err, ErrNotFound) {
				return nil, errors.New("missing action page")
			}
			return nil, err
		}
		if page.WorkflowRuns == nil {
			return nil, errors.New("missing action entries")
		}
		if len(out) == 0 {
			total = page.TotalCount
		}
		out = append(out, page.WorkflowRuns...)
		size := len(page.WorkflowRuns)
		if total != page.TotalCount || total < 0 || total > 0 && (len(out) > total || size == 0 && len(out) < total) {
			return nil, errors.New("inconsistent action count")
		}
		done := size == 0
		if total > 0 && !c.cfg.StrictPagination {
			done = len(out) == total
		}
		if done {
			return out, nil
		}
	}
}

// CancelStaleRuns only targets the original bot push. A manual rerun can
// retain the original event, so inspect job attempts before cancelling.
func (c *Client) CancelStaleRuns(ctx context.Context, owner, repo, branch, sha, bot, workflows string, check func(int64) error) error {
	return c.cancelRuns(ctx, owner, repo, branch, sha, bot, workflows, 0, check)
}

var ErrIneligibleRun = errors.New("not an active Shunt staging run")

// CancelSelectedRun records the operator decision before sending the one allowed POST.
func (c *Client) CancelSelectedRun(ctx context.Context, owner, repo, branch, sha, bot, workflows string, id int64, record func() error) error {
	if id <= 0 || record == nil || bot == "" || sha == "" || branch == "" {
		return ErrIneligibleRun
	}
	return c.cancelRuns(ctx, owner, repo, branch, sha, bot, workflows, id, func(int64) error { return record() })
}

func (c *Client) cancelRuns(ctx context.Context, owner, repo, branch, sha, bot, workflows string, id int64, record func(int64) error) error {
	runs, err := c.listActionRuns(ctx, owner, repo, sha)
	if err != nil {
		return err
	}
	for _, run := range runs {
		if run.ID <= 0 || (run.Attempt != 0 && run.Attempt != 1) || (id != 0 && run.ID != id) ||
			run.CommitSHA != sha || run.PrettyRef != branch || run.TriggerUser.Login != bot ||
			run.Event != "push" || run.TriggerEvent != "push" || (run.Status != "waiting" && run.Status != "running" && run.Status != "queued") {
			continue
		}
		for name := range strings.SplitSeq(workflows, ",") {
			if run.WorkflowID == "" || run.WorkflowID != strings.TrimSpace(name) {
				continue
			}
			path := fmt.Sprintf("/repos/%s/actions/runs/%d", repoPath(owner, repo), run.ID)
			sent, err := c.cancelOriginal(ctx, path, run.ID, record)
			if err != nil || sent && id != 0 {
				return err
			}
			break
		}
	}
	if id != 0 {
		return ErrIneligibleRun
	}
	return nil
}

// Forge cancellation targets a run, not an attempt. Refresh stale job
// evidence once, and never retry after recording intent or sending a POST.
func (c *Client) cancelOriginal(ctx context.Context, path string, run int64, record func(int64) error) (bool, error) {
	expired := errors.New("cancellation evidence expired")
	for attempt := 0; ; attempt++ {
		var expires time.Time
		jobs, err := c.runJobs(ctx, path, func() error {
			expires = time.Now().Add(5 * time.Second)
			return nil
		})
		if err != nil || len(jobs) == 0 {
			return false, err
		}
		for _, job := range jobs {
			if job.RunID != run || job.Attempt != 1 {
				return false, nil
			}
		}
		refresh := false
		_, _, err = c.requestChecked(ctx, http.MethodPost, path+"/cancel", nil, nil, func() error {
			if !time.Now().Before(expires) {
				refresh = attempt == 0
				return expired
			}
			if record != nil {
				if err := record(run); err != nil {
					return err
				}
			}
			if !time.Now().Before(expires) {
				return expired
			}
			return nil
		})
		if !refresh {
			return err == nil, err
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

// Keep one digest per response so a forge that cycles through pages cannot
// trap a worker. Each endpoint still decides when its listing is complete.
func pages[T any](ctx context.Context, c *Client, path string, limit int) func() (T, error) {
	return pagesWithHeaders[T](ctx, c, path, limit, nil)
}

func pagesWithHeaders[T any](ctx context.Context, c *Client, path string, limit int, headers *http.Header) func() (T, error) {
	next := pageDecoder(ctx, c, path, limit, headers)
	return func() (T, error) {
		var batch T
		err := next(&batch)
		return batch, err
	}
}

func pageDecoder(ctx context.Context, c *Client, path string, limit int, headers *http.Header) func(any) error {
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	seen := make(map[[sha256.Size]byte]bool)
	page := 0
	return func(dst any) error {
		page++
		u := fmt.Sprintf("%s%slimit=%d&page=%d", path, sep, limit, page)
		data, status, err := c.requestHeaders(ctx, http.MethodGet, u, nil, headers)
		if status == http.StatusNotFound {
			return fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		if err != nil {
			return err
		}
		if c.cfg.StrictPagination && bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
			return errors.New("null collection page")
		}
		key := sha256.Sum256(data)
		if seen[key] {
			return fmt.Errorf("repeated page for %s", path)
		}
		seen[key] = true
		return json.Unmarshal(data, dst)
	}
}

// Some servers silently cap the requested page size.
func (c *Client) lastPage(size, limit int) bool {
	return size == 0 || !c.cfg.StrictPagination && size < limit
}

func listPages[T any](ctx context.Context, c *Client, path string) ([]T, error) {
	var header http.Header
	next := pagesWithHeaders[[]T](ctx, c, path, issuePageLimit, &header)
	var all []T
	evidence := strings.HasSuffix(path, "/comments") || strings.HasSuffix(path, "/statuses") || strings.HasSuffix(path, "/reviews")
	total := -1
	var more bool
	for {
		batch, err := next()
		if err != nil {
			return nil, err
		}
		if evidence && batch == nil {
			return nil, errors.New("missing issue page")
		}
		if len(batch) == 0 && (more || hasNext(header)) {
			return nil, errors.New("empty page with continuation")
		}
		all = append(all, batch...)
		more = hasNext(header)
		if counts := header.Values("X-Total-Count"); len(counts) != 0 {
			count, err := strconv.Atoi(counts[0])
			if len(counts) != 1 || err != nil || count < 0 || total >= 0 && count != total {
				return nil, errors.New("inconsistent listing count")
			}
			total = count
		}
		if total >= 0 && (len(all) > total || len(all) == total && more || len(batch) == 0 && len(all) < total) {
			return nil, errors.New("incomplete listing")
		}
		if more || len(all) < total {
			continue
		}
		// A short page without a count cannot establish the final verdict.
		if len(batch) == 0 || !c.cfg.StrictPagination && (len(all) == total || !evidence && len(batch) < issuePageLimit) {
			return all, nil
		}
	}
}

func (c *Client) ListReviews(ctx context.Context, owner, repo string, index int) ([]Review, error) {
	reviews, err := listPages[Review](ctx, c, fmt.Sprintf("/repos/%s/pulls/%d/reviews", repoPath(owner, repo), index))
	if err != nil {
		return nil, err
	}
	seen := make(map[int64]bool, len(reviews))
	for _, review := range reviews {
		if review.ID == 0 && !c.cfg.StrictPagination {
			continue
		}
		if review.ID <= 0 || seen[review.ID] {
			return nil, errors.New("missing or duplicate review ID")
		}
		seen[review.ID] = true
	}
	return reviews, nil
}

// ProtectedBranch returns the first branch-protection rule matching branch, or
// (zero-value, nil) when the branch has no protection rule (not blocked).
// Forgejo's list endpoint returns every rule in merge-gate priority order and
// ignores page/limit, so one request suffices. The path
// /branches/{branch}/protection is parsed as branch "{branch}/protection" and
// 404s, which would silently disable the admission gate. A list or rule-match
// error is returned rather than treated as an unprotected branch.
func (c *Client) ProtectedBranch(ctx context.Context, owner, repo, branch string) (BranchProtection, error) {
	var rules []BranchProtection
	path := fmt.Sprintf("/repos/%s/branch_protections", repoPath(owner, repo))
	if err := c.do(ctx, http.MethodGet, path, nil, &rules); err != nil {
		return BranchProtection{}, err
	}
	if rules == nil {
		return BranchProtection{}, errors.New("missing branch protection rules")
	}
	for _, p := range rules {
		if p.RuleName == "" {
			return BranchProtection{}, errors.New("missing branch protection rule name")
		}
		ok, err := matchBranchRule(p.RuleName, branch)
		if err != nil {
			return BranchProtection{}, err
		}
		if ok {
			return p, nil
		}
	}
	return BranchProtection{}, nil
}

// matchBranchRule mirrors Forgejo's ProtectedBranch.Match for plain names
// (case-insensitive) and '*'/'?' glob rules ('/' is a separator, so neither '*'
// nor '?' crosses it). Character classes, alternation, and escapes fail closed
// via an error rather than risking selection of the wrong protection rule.
func matchBranchRule(pattern, branch string) (bool, error) {
	if strings.ContainsAny(pattern, `\[]{}`) || strings.Contains(pattern, "**") {
		return false, fmt.Errorf("unsupported special syntax in branch-protection rule %q", pattern)
	}
	glob := strings.ContainsAny(pattern, "*?")
	// During discovery the entire staging prefix must be unshadowed.
	// Only the last component can extend past that prefix.
	if prefix, staging := strings.CutSuffix(branch, "*"); staging {
		if !glob {
			return matchRuneGlob(strings.ToLower(branch), strings.ToLower(pattern), '/'), nil
		}
		last := strings.LastIndexByte(pattern, '/') + 1
		for i := range pattern[last:] {
			if matchRuneGlob(pattern[:last+i], prefix, '/') {
				return true, nil
			}
		}
		branch = prefix
	}
	if glob {
		return matchRuneGlob(pattern, branch, '/'), nil
	}
	return strings.EqualFold(pattern, branch), nil
}

// MatchGlob matches a status-context glob pattern: '*' matches any run of
// characters including '/' and '?' matches one character (any rune).
func MatchGlob(pattern, s string) bool {
	return matchRuneGlob(pattern, s, 0)
}

// matchRuneGlob matches an iterative '*'/'?' pattern over runes. When sep is
// non-zero neither '*' nor '?' may consume it.
func matchRuneGlob(pattern, s string, sep rune) bool {
	p := []rune(pattern)
	str := []rune(s)
	star := -1
	starMatch := 0
	i, j := 0, 0
	for j < len(str) {
		if i < len(p) {
			if p[i] == '?' && (sep == 0 || str[j] != sep) {
				i++
				j++
				continue
			}
			if p[i] != '*' && p[i] == str[j] {
				i++
				j++
				continue
			}
		}
		if i < len(p) && p[i] == '*' {
			star = i
			starMatch = j
			i++
			continue
		}
		if star != -1 && starMatch < len(str) && (sep == 0 || str[starMatch] != sep) {
			starMatch++
			j = starMatch
			i = star + 1
			continue
		}
		return false
	}
	for i < len(p) && p[i] == '*' {
		i++
	}
	return i == len(p)
}

// BranchHead returns the commit SHA at the tip of branch. The merge queue
// pins this once when it opens a bisection root so every staged integration
// and every exact test key is anchored to the same base, and so a later
// external advance of the live branch can be detected as invalidation.
func (c *Client) BranchHead(ctx context.Context, owner, repo, branch string) (string, error) {
	data, err := c.doRaw(ctx, http.MethodGet,
		fmt.Sprintf("/repos/%s/branches/%s", repoPath(owner, repo), url.PathEscape(branch)), nil)
	if err != nil {
		return "", err
	}
	var b struct {
		Commit struct {
			ID string `json:"id"`
		} `json:"commit"`
	}
	if err := json.Unmarshal(data, &b); err != nil {
		return "", err
	}
	if b.Commit.ID == "" {
		return "", fmt.Errorf("branch %q has no commit id", branch)
	}
	return b.Commit.ID, nil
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
	seen := make(map[int64]bool, len(comments))
	for _, comment := range comments {
		if comment.ID <= 0 || seen[comment.ID] {
			return errors.New("missing or duplicate comment ID")
		}
		seen[comment.ID] = true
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
	return listPages[IssueComment](ctx, c, fmt.Sprintf("/repos/%s/issues/%d/comments", repoPath(owner, repo), index))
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

func (c *Client) VerifyMissingRun(ctx context.Context, owner, repo, sha string, id int64) error {
	return c.checkRuns(ctx, owner, repo, "head_sha="+url.QueryEscape(sha), func(run workflowRun) bool {
		return run.ID != id && run.CommitSHA == sha
	})
}

func (c *Client) StageBusy(ctx context.Context, owner, repo, branch, sha string) (bool, error) {
	filter := "branch=" + url.QueryEscape(branch)
	if sha != "" {
		filter = "head_sha=" + url.QueryEscape(sha)
	}
	busy := false
	check := func(ref, head, status string) bool {
		if ref == "" || head == "" {
			return false
		}
		if ref == branch {
			switch status {
			case "success", "failure", "error", "skipped", "cancelled":
			default:
				busy = true
			}
		}
		return true
	}
	err := c.checkRuns(ctx, owner, repo, filter, func(run workflowRun) bool {
		return check(run.PrettyRef, run.CommitSHA, run.Status)
	})
	if !errors.Is(err, ErrNotFound) || c.cfg.Required != nil {
		return busy, err
	}
	next := actionPages[workflowTask](ctx, c, "/repos/"+repoPath(owner, repo)+"/actions/tasks", taskPageLimit)
	tasks, err := listActions(c, next)
	if err != nil {
		return false, err
	}
	for _, task := range tasks {
		if !check(task.HeadBranch, task.HeadSHA, task.Status) {
			return false, ErrIneligibleRun
		}
	}
	return busy, nil
}

func (c *Client) checkRuns(ctx context.Context, owner, repo, filter string, accept func(workflowRun) bool) error {
	path := "/repos/" + repoPath(owner, repo) + "/actions/runs?" + filter
	next := actionPages[workflowRun](ctx, c, path, runPageLimit)
	runs, err := listActions(c, next)
	if err != nil {
		return err
	}
	// A rerun may reuse the ID. Check every attempt, but never combine
	// unnumbered attempts or inconsistent run identities.
	first := make(map[int64]int)
	seen := make(map[[2]int64]bool)
	for i, run := range runs {
		key := [2]int64{run.ID, int64(run.Attempt)}
		if run.ID <= 0 || run.Attempt < 0 || seen[key] || !accept(run) {
			return ErrIneligibleRun
		}
		if j, ok := first[run.ID]; ok {
			prev := runs[j]
			if prev.Attempt == 0 || run.Attempt == 0 || prev.CommitSHA != run.CommitSHA || prev.PrettyRef != run.PrettyRef ||
				prev.IndexInRepo != run.IndexInRepo || prev.WorkflowID != run.WorkflowID || prev.Event != run.Event || prev.TriggerEvent != run.TriggerEvent {
				return ErrIneligibleRun
			}
		} else {
			first[run.ID] = i
		}
		seen[key] = true
	}
	return nil
}

// CancellationResult inspects the selected attempt without repeating a POST.
func (c *Client) CancellationResult(ctx context.Context, owner, repo, branch, sha string, id int64) (string, error) {
	runs, err := c.listActionRuns(ctx, owner, repo, sha)
	if err != nil {
		return "", err
	}
	// A rerun may reuse the ID. It can keep the slot busy, but only the
	// original attempt can confirm the outcome of our cancellation.
	result := "unknown"
	active := false
	seen := make(map[int]bool)
	for _, run := range runs {
		if run.ID != id {
			continue
		}
		if run.CommitSHA != sha || run.PrettyRef != branch || run.Attempt < 0 || seen[run.Attempt] ||
			seen[0] || run.Attempt == 0 && len(seen) != 0 {
			return "unknown", nil
		}
		seen[run.Attempt] = true
		switch run.Status {
		case "cancelled":
			if run.Attempt <= 1 {
				result = "cancelled"
			}
		case "success", "failure", "error", "skipped":
			if run.Attempt <= 1 {
				result = "completed"
			}
		default:
			active = true
		}
	}
	if active {
		return "active", nil
	}
	return result, nil
}

type timingKey struct{}

// WithRunTime reports only observed workflow execution, excluding runner wait.
func WithRunTime(ctx context.Context, d *time.Duration) context.Context {
	return context.WithValue(ctx, timingKey{}, d)
}

func measureRuns(ctx context.Context, runs map[string]workflowRun) {
	if target, ok := ctx.Value(targetKey{}).(*RunTarget); ok {
		target.runs = runs
	}
	collectEvidence(ctx, runs)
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
