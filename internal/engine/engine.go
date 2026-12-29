// Package engine is the merge-queue reconcile loop: rollup batching with
// bisection. It keeps a work queue of candidate batches (lists of PR numbers).
// Each cycle it tests one candidate on a fresh staging branch; on success the
// whole batch lands, on failure a multi-PR batch is split in half (bisection)
// to isolate the culprit while letting the good PRs through. Staging conflicts
// split at the conflict point so earlier PRs keep their place in the queue.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/logging"
	"github.com/rbtr/shunt/internal/metrics"
)

type Config struct {
	Owner         string
	Repo          string
	Base          string
	StatusCtx     string // required commit-status context, e.g. "merge-queue"
	MergeStyle    string // fallback merge style when restoring a consumed schedule
	StagingBranch string // staging branch prefix, e.g. "mq/main/staging"
	InstanceURL   string // used for API/git (may be an in-cluster URL)
	PublicURL     string // used for user-facing links (defaults to InstanceURL)
	MaxBatch      int    // cap the initial rollup size (0 = unlimited)
	BatchLinger   time.Duration
	BatchTarget   int
	BisectFanout  int // max concurrent bisection staging runs (0 = 1)
	QueueComments bool
	BotUser       string
	// ConfigSource describes whether this queue's settings came from a repo-level
	// .shunt.yml file ("repo") or from process-global defaults ("default").
	// Safe to expose in the /status JSON.
	ConfigSource  string
	Metrics       *metrics.Collector
	Checkpoint    CheckpointStore
	Lease         QueueLease
	LeaseHolderID string
	LeaseTTL      time.Duration
	Logger        *slog.Logger
}

type rejection struct {
	schedule forge.AutomergeState
	retry    bool
	timeout  bool
}

type timeoutRecovery struct {
	schedule forge.AutomergeState
	restored bool
}

type activeBatch struct {
	prs           []forge.PullRequest
	stagingBranch string
	stagingSHA    string
	baseSHA       string
	debugURL      string
	baseGen       int
	outcome       string
	rejecting     *rejection
	recovery      *timeoutRecovery
	releasedPR    int
	releasedAt    time.Time
	timeoutLogged bool
	uncertain     bool      // success write returned an error; never proof of a merge
	phase         string    // "waiting_gate", "waiting_merge", or "bisecting"
	phaseSince    time.Time // when the current phase started

	blockPending *forge.CommitStatus // original grant if the timeout write failed
}

// ForgeAPI is the subset of the forge client the engine needs (interface so the
// reconcile/bisection logic is unit-testable with a mock).
type ForgeAPI interface {
	ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error)
	GetPR(ctx context.Context, owner, repo string, index int) (forge.PullRequest, error)
	AutomergeState(ctx context.Context, owner, repo string, index int) (forge.AutomergeState, error)
	ListReviews(ctx context.Context, owner, repo string, index int) ([]forge.Review, error)
	ProtectedBranch(ctx context.Context, owner, repo, branch string) (forge.BranchProtection, error)
	LatestCommitStatus(ctx context.Context, owner, repo, sha, statusContext string) (forge.CommitStatus, bool, error)
	RunStatus(ctx context.Context, owner, repo, sha, branch string) (string, error)
	RunTargetURL(ctx context.Context, owner, repo, sha, branch string) (string, error)
	SetCommitStatus(ctx context.Context, owner, repo, sha, context, state, desc, targetURL string) error
	ScheduleAutomerge(ctx context.Context, owner, repo string, index int, style, headSHA string) (forge.ScheduleAutomergeResult, error)
	CancelAutomerge(ctx context.Context, owner, repo string, index int) (bool, error)
	DeleteBranch(ctx context.Context, owner, repo, branch string) error
	UpsertComment(ctx context.Context, owner, repo string, index int, marker, botUser, body string) error
}

const (
	landingClaimDescription   = "merge queue: preparing passed batch to land"
	landingSuccessDescription = "merge queue: batch passed"
	queueRestoreDescription   = "merge queue: re-queued after incomplete native merge"
	nativeMergeTimeout        = 5 * time.Minute
	// mergeStrikeCap is how many consecutive native-merge failures on the
	// same PR head bounce the PR out of the queue instead of re-queueing it
	// forever. A never-mergeable PR (approval-blocked, changes requested,
	// merge conflict) is observed via the 5-minute native-merge timeout; two
	// consecutive timeouts on the same head terminate it.
	mergeStrikeCap = 2
)

// nativeMergeGrace bounds how long land() waits within one tick for the
// forge to complete a released PR's scheduled merge before yielding to the
// next reconcile tick; nativeMergePoll is the re-check interval while
// waiting. Vars (not consts) so tests can shrink them.
var (
	nativeMergeGrace = 30 * time.Second
	nativeMergePoll  = time.Second
)

// Stager builds an integration ("staging") branch from a base + PR head refs.
type Stager interface {
	BuildStaging(ctx context.Context, base, stagingBranch string, refs []gitops.MergedRef) (gitops.Staging, int, error)
}

type Engine struct {
	cfg     Config
	fc      ForgeAPI
	st      Stager
	logger  *slog.Logger
	pending [][]int // work queue of candidate batches (PR numbers, in order)
	active  []*activeBatch
	now     func() time.Time

	emptyScan      bool // admission confirmed an empty queue this pass
	lingerSince    time.Time
	queueFirstSeen map[int]time.Time
	baseGen        int
	stagingSeq     int

	// bisectOrigins tracks the first PR number of each pending candidate that was
	// produced by bisection. Checked in startNext to set phase = "bisecting".
	bisectOrigins map[int]bool

	queueComments         map[int]string
	terminalQueueComments map[int]string
	requeueStates         map[int]string
	// mergeStrikes counts consecutive native-merge failures per PR head SHA
	// so a never-mergeable PR is bounced instead of re-queued indefinitely.
	mergeStrikes     map[string]int
	checkpointLoaded bool
	checkpointExists bool
	stageNeedsSave   bool
	leaseHeld        bool
	leaseUntil       time.Time
	durableLease     bool
	window           *leaseWindow
}

func New(cfg Config, fc ForgeAPI, st Stager) *Engine {
	durableLease := cfg.Lease != nil
	if cfg.Lease == nil {
		cfg.Lease = alwaysHeldLease{}
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 45 * time.Second
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default().With("component", "engine")
	}
	logger = logger.With("owner", cfg.Owner, "repo", cfg.Repo, "base", cfg.Base)
	return &Engine{
		cfg:                   cfg,
		fc:                    fc,
		st:                    st,
		logger:                logger,
		now:                   time.Now,
		queueFirstSeen:        map[int]time.Time{},
		bisectOrigins:         map[int]bool{},
		queueComments:         map[int]string{},
		terminalQueueComments: map[int]string{},
		requeueStates:         map[int]string{},
		mergeStrikes:          map[string]int{},
		durableLease:          durableLease,
	}
}

// Reconcile advances the queue by one step. Safe to call on a fixed interval.
func (e *Engine) Reconcile(ctx context.Context) error {
	e.emptyScan = false
	if c := e.cfg.Metrics; c != nil {
		c.SetActivityDeadline(e.metricLabels(), time.Time{})
	}
	if e.durableLease {
		// Keep the renewal hook across pages and successive work windows.
		ctx = forge.WithScanWindow(ctx, e.renewWindow)
		e.window = &leaseWindow{parent: ctx}
		ctx, e.window.cancel = context.WithTimeout(ctx, e.cfg.LeaseTTL/2)
		e.window.work = ctx
		defer func() {
			e.window.cancel()
			e.window = nil
		}()
	}
	if err := e.reconcileContextErr(ctx); err != nil {
		return err
	}
	held, err := e.acquireLease(ctx)
	if err != nil || !held {
		if err != nil && e.cfg.Metrics != nil {
			e.cfg.Metrics.IncReconcileError(e.metricLabels())
		}
		e.observeQueue()
		return err
	}
	// Record reconcile duration only for the instance that holds the lease,
	// to avoid standby instances skewing the histogram in HA deployments.
	start := e.now()
	defer func() {
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.ObserveReconcileDuration(e.metricLabels(), e.now().Sub(start))
		}
	}()
	if err := e.reconcileContextErr(ctx); err != nil {
		return err
	}
	// A failed or interrupted save can leave a new staging attempt only
	// in memory. Recovery needs its identity before we grant any release.
	if e.stageNeedsSave {
		err = e.saveCheckpoint(ctx)
	} else {
		err = e.loadCheckpoint(ctx)
	}
	if err != nil {
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.IncReconcileError(e.metricLabels())
		}
		e.observeQueue()
		return err
	}
	ctx = e.currentWindow(ctx)
	if err := e.reconcileContextErr(ctx); err != nil {
		return err
	}
	resolved, err := e.checkActive(ctx)
	ctx = e.currentWindow(ctx)
	if err == nil && !resolved {
		e.freeSlotForEarlierPending(ctx)
		ctx = e.currentWindow(ctx)
		for len(e.active) < e.activeLimit() {
			var started bool
			started, err = e.startNext(ctx)
			ctx = e.currentWindow(ctx)
			if err != nil || !started {
				break
			}
		}
	}
	if ctxErr := e.reconcileContextErr(ctx); ctxErr != nil {
		return errors.Join(err, ctxErr)
	}
	if checkpointErr := e.saveCheckpoint(ctx); checkpointErr != nil {
		if err != nil {
			err = fmt.Errorf("%v; checkpoint: %w", err, checkpointErr)
		} else {
			err = checkpointErr
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		if err == nil {
			err = ctxErr
		} else if !errors.Is(err, ctxErr) {
			err = errors.Join(err, ctxErr)
		}
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.IncReconcileError(e.metricLabels())
		}
		e.observeQueue()
		return err
	}
	if errors.Is(err, forge.ErrUnavailable) {
		e.observeQueue()
		return nil
	}
	if err != nil {
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.IncReconcileError(e.metricLabels())
		}
	}
	if commentErr := e.syncQueueComments(ctx); commentErr != nil {
		if !errors.Is(commentErr, forge.ErrUnavailable) {
			e.logger.Error("queue status comment sync failed", "event", "queue_comment_sync_failed", "error", logging.Error(commentErr))
		}
	}
	ctx = e.currentWindow(ctx)
	e.observeQueue()
	// Resolving a batch skips admission. An empty local list then proves
	// nothing about the next batch until the next scan.
	observed := e.emptyScan || len(e.active)+len(e.pending) > 0 || !e.lingerSince.IsZero()
	if c := e.cfg.Metrics; c != nil && observed && err == nil && ctx.Err() == nil && e.leaseHeld {
		c.SetActivityDeadline(e.metricLabels(), e.leaseUntil)
	}
	return err
}

func (e *Engine) reconcileContextErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.IncReconcileError(e.metricLabels())
		}
		e.observeQueue()
		return err
	}
	return nil
}

func (e *Engine) acquireLease(ctx context.Context) (bool, error) {
	until := e.now().Add(e.cfg.LeaseTTL)
	// An atomic same-holder renewal proves nobody else took the queue,
	// even if the previous lease expired during a long poll interval.
	if lease, ok := e.cfg.Lease.(holderRenewer); ok && e.leaseHeld {
		renewed, err := lease.RenewLeaseIfHolder(ctx, e.queueKey(), e.cfg.LeaseHolderID, e.cfg.LeaseTTL)
		if err == nil && renewed {
			e.leaseUntil = until
			return true, nil
		}
		e.leaseHeld = false
		if err != nil {
			return false, err
		}
	}
	held, err := e.cfg.Lease.AcquireLease(ctx, e.queueKey(), e.cfg.LeaseHolderID, e.cfg.LeaseTTL)
	if err != nil || !held {
		e.leaseHeld = false
		return held, err
	}
	// A different holder may have come and gone between two successful calls.
	// Only reuse state if acquisition finished within the previous lease.
	if e.durableLease && (!e.leaseHeld || !e.now().Before(e.leaseUntil)) {
		e.resetVolatileQueueState()
	}
	e.leaseUntil = until
	e.leaseHeld = true
	return true, nil
}

func (e *Engine) resetVolatileQueueState() {
	e.pending = nil
	e.active = nil
	e.lingerSince = time.Time{}
	e.queueFirstSeen = map[int]time.Time{}
	e.bisectOrigins = map[int]bool{}
	e.baseGen = 0
	e.stagingSeq = 0
	e.queueComments = map[int]string{}
	e.terminalQueueComments = map[int]string{}
	e.requeueStates = map[int]string{}
	e.mergeStrikes = map[string]int{}
	e.checkpointLoaded = false
	e.checkpointExists = false
	e.stageNeedsSave = false
}

// readyNumbers lists open PRs targeting base that currently have auto-merge
// scheduled, ordered FIFO, capped to MaxBatch.
func (e *Engine) readyNumbers(ctx context.Context) ([]int, error) {
	return e.scanReady(ctx, nil)
}

func (e *Engine) scanReady(ctx context.Context, admitted map[int]string) ([]int, error) {
	prs, err := e.openPRs(ctx, "")
	ctx = e.currentWindow(ctx)
	if err != nil {
		return nil, err
	}
	// Statuses are commit-scoped, including PRs aimed at other branches.
	heads := make(map[string]int)
	for _, p := range prs {
		heads[p.Head.Sha]++
	}
	// Fetch the base-branch protection rule once per admission pass. If the
	// rule requires approvals or blocks on reviews, a PR that cannot satisfy
	// it (approval-blocked, changes-requested) must not enter the queue at
	// all — it would otherwise waste a full staging/CI run before the
	// native-merge timeout bounce catches it.
	gate, err := e.admissionGate(ctx)
	if err != nil {
		return nil, err
	}
	// Count shared heads across the whole repository before limiting admission.
	sort.Slice(prs, func(i, j int) bool { return prs[i].Number < prs[j].Number })
	var nums []int
	for _, p := range prs {
		if p.Base.Ref != e.cfg.Base {
			continue
		}
		if p.Head.Sha == "" || heads[p.Head.Sha] != 1 {
			gate.uncertain = true
			continue
		}
		// Quick check: if the PR is not scheduled, it was likely a bounced
		// or cancelled PR — skip without the admission gate.
		ctx, err = e.renewWindow(ctx)
		if err != nil {
			return nil, err
		}
		state, err := e.fc.AutomergeState(ctx, e.cfg.Owner, e.cfg.Repo, p.Number)
		if err != nil {
			return nil, err
		}
		if !state.Scheduled {
			e.logger.Debug("PR not eligible for merge queue", "event", "pr_skipped", "pr", p.Number, "head_sha", p.Head.Sha, "reason", "not scheduled")
			e.observeQueueExit(p.Number, "ineligible")
			continue
		}
		if blocked, reason, err := gate.blocks(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, p.Number, p.Head.Sha, &state); err != nil {
			return nil, err
		} else if blocked {
			e.logger.Info("PR blocked by branch protection", "event", "pr_blocked", "head_sha", p.Head.Sha, "pr", p.Number, "reason", reason)
			e.observeQueueExit(p.Number, "ineligible")
			continue
		}
		// resolve rechecks the live schedule immediately before staging.
		if admitted != nil {
			admitted[p.Number] = p.Head.Sha
		}
		nums = append(nums, p.Number)
		if len(nums) == e.cfg.MaxBatch {
			break
		}
	}
	// A release from a previous attempt can still merge after a restart.
	e.emptyScan = len(nums) == 0 && !gate.uncertain
	return nums, nil
}

// admissionGate replicates the branch-protection status and review policy
// that Forgejo's merge gate applies, so shunt can refuse to queue a PR that
// can never merge. shunt's own status is excluded because it is only written
// after the staged batch passes.
type admissionGate struct {
	protection forge.BranchProtection
	statusCtx  string
	uncertain  bool
}

func (e *Engine) admissionGate(ctx context.Context) (admissionGate, error) {
	p, err := e.fc.ProtectedBranch(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
	if err != nil {
		return admissionGate{}, err
	}
	// Embedded clients may supply only review requirements.
	if _, builtIn := e.fc.(*forge.Client); builtIn &&
		(e.cfg.StatusCtx == "" || !p.EnableStatusCheck || !slices.Contains(p.StatusCheckContexts, e.cfg.StatusCtx)) {
		e.logger.Warn("configure base branch protection to require the queue status", "event", "queue_status_not_required")
		return admissionGate{}, fmt.Errorf("base branch must require queue status %q", e.cfg.StatusCtx)
	}
	return admissionGate{protection: p, statusCtx: e.cfg.StatusCtx}, nil
}

// blocks reports whether the PR is barred from the queue by base-branch
// protection. Required statuses other than shunt's own must be successful.
// Review semantics mirror HasEnoughApprovals, MergeBlockedByRejectedReview,
// and MergeBlockedByOfficialReviewRequests.
func (g *admissionGate) blocks(ctx context.Context, fc ForgeAPI, owner, repo string, num int, sha string, schedule *forge.AutomergeState) (bool, string, error) {
	// Share one fresh scan within this decision, never across releases.
	var statuses map[string]forge.CommitStatus
	read := func(name string) (forge.CommitStatus, bool, error) {
		reader, ok := fc.(interface {
			LatestCommitStatuses(context.Context, string, string, string) (map[string]forge.CommitStatus, error)
		})
		if !ok {
			return fc.LatestCommitStatus(ctx, owner, repo, sha, name)
		}
		if statuses == nil {
			var err error
			statuses, err = reader.LatestCommitStatuses(ctx, owner, repo, sha)
			if err != nil {
				return forge.CommitStatus{}, false, err
			}
		}
		status, found := statuses[name]
		return status, found, nil
	}
	// A failed restoration may leave a stale schedule on the timeline.
	if schedule != nil {
		status, ok, err := read(g.statusCtx)
		if err != nil {
			return false, "", err
		}
		// A previous staging attempt may still merge after a restart.
		// Leave its grant alone and admit unrelated heads.
		if ok && isLandingSuccess(status) && (status.TargetURL != "" || hasStatusTarget(fc)) {
			g.uncertain = true
			return true, "awaiting native merge from an earlier staging attempt", nil
		}
		if ok && (status.Status == "error" || status.Status == "failure") &&
			(status.Description == statusDescription("Merge did not complete") || status.Description == statusDescription("Bounced from merge queue")) &&
			(status.CreatedAt.IsZero() || !schedule.UpdatedAt.After(status.CreatedAt)) {
			return true, "needs a new schedule after a terminal queue status", nil
		}
	}
	p := g.protection
	if p.EnableStatusCheck {
		for _, context := range p.StatusCheckContexts {
			if context == g.statusCtx {
				continue
			}
			status, ok, err := read(context)
			if err != nil {
				return false, "", err
			}
			if !ok || status.Status != "success" || status.Context != "" && status.Context != context {
				return true, fmt.Sprintf("required status check %q is not successful", context), nil
			}
		}
	}
	if p.RequiredApprovals == 0 && !p.BlockOnRejectedReviews && !p.BlockOnOfficialReviewRequests {
		return false, "", nil
	}
	reviews, err := fc.ListReviews(ctx, owner, repo, num)
	if err != nil {
		return false, "", err
	}
	var granted int64
	for _, r := range reviews {
		if r.Dismissed {
			continue
		}
		if r.State == "APPROVED" && r.Official && (!p.IgnoreStaleApprovals || !r.Stale) {
			granted++
		}
		if p.BlockOnRejectedReviews && r.State == "REQUEST_CHANGES" && r.Official {
			return true, "a reviewer requested changes", nil
		}
		if p.BlockOnOfficialReviewRequests && r.State == "REQUEST_REVIEW" && r.Official {
			return true, "an official review was requested", nil
		}
	}
	if p.RequiredApprovals > 0 && granted < p.RequiredApprovals {
		return true, fmt.Sprintf("needs %d more approval(s)", p.RequiredApprovals-granted), nil
	}
	return false, "", nil
}

func (e *Engine) getPR(ctx context.Context, n int) (forge.PullRequest, error) {
	pr, err := e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, n)
	open := pr.State == "open" && !pr.Merged
	if err == nil && (pr.Number != n || pr.State == "" || open && pr.Head.Sha == "") {
		return forge.PullRequest{}, fmt.Errorf("cannot verify identity of PR #%d", n)
	}
	if err == nil && open && pr.Base.Ref == "" {
		return forge.PullRequest{}, fmt.Errorf("cannot verify base branch for PR #%d", n)
	}
	if pr.MergeParentErr != nil {
		e.logger.Warn("merge parent lookup failed", "event", "merge_check_failed", "operation", "merge_parent",
			"pr", n, "head_sha", pr.Head.Sha, "error", logging.Error(pr.MergeParentErr))
	}
	return pr, err
}

// resolve rechecks the current heads, including retries that bypass readyNumbers.
func (e *Engine) resolve(ctx context.Context, nums []int) ([]forge.PullRequest, error) {
	gate, err := e.admissionGate(ctx)
	if err != nil {
		return nil, err
	}
	var out []forge.PullRequest
	var open map[int]bool
	for _, n := range nums {
		ctx, err = e.renewWindow(ctx)
		if err != nil {
			return nil, err
		}
		pr, err := e.getPR(ctx, n)
		if errors.Is(err, forge.ErrNotFound) {
			// Confirm missing PRs with at most one listing per candidate.
			if open == nil {
				prs, err := e.openPRs(ctx, "")
				if err != nil {
					return nil, err
				}
				open = make(map[int]bool, len(prs))
				for _, p := range prs {
					open[p.Number] = true
				}
			}
			if !open[n] {
				e.observeQueueExit(n, "dropped")
				continue
			}
		}
		if err != nil {
			return nil, err
		}
		if pr.State != "open" || pr.Merged || pr.Base.Ref != e.cfg.Base {
			e.observeQueueExit(n, "dropped")
			continue
		}
		state, err := e.fc.AutomergeState(ctx, e.cfg.Owner, e.cfg.Repo, n)
		if err != nil {
			return nil, err
		}
		if !state.Scheduled {
			e.logger.Info("dropping PR in resolve: not scheduled", "event", "pr_skipped", "head_sha", pr.Head.Sha, "reason", "not scheduled", "pr", n)
			e.observeQueueExit(n, "dropped")
			continue
		}
		if blocked, reason, err := gate.blocks(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, n, pr.Head.Sha, &state); err != nil {
			return nil, err
		} else if blocked {
			e.logger.Info("PR blocked before staging", "event", "pr_blocked", "pr", n, "head_sha", pr.Head.Sha, "reason", reason)
			e.observeQueueExit(n, "ineligible")
			continue
		}
		pr.Schedule = state
		out = append(out, pr)
	}
	return out, nil
}

func (e *Engine) startNext(ctx context.Context) (bool, error) {
	var admitted map[int]string
	retry := len(e.pending) > 0
	if !retry {
		if len(e.active) > 0 {
			return false, nil
		}
		admitted = make(map[int]string)
		ready, err := e.scanReady(ctx, admitted)
		ctx = e.currentWindow(ctx)
		if err != nil {
			return false, err
		}
		e.observeReady(ready)
		if len(ready) == 0 {
			e.lingerSince = time.Time{}
			return false, nil
		}
		lingering := e.linger(ready)
		if lingering {
			e.acknowledgeQueued(ctx, ready)
			return false, nil
		}
		e.enqueue(ready)
		if !e.lingerSince.IsZero() {
			if e.cfg.Metrics != nil {
				e.cfg.Metrics.ObserveLingerDuration(e.metricLabels(), e.now().Sub(e.lingerSince))
			}
		}
		e.lingerSince = time.Time{}
	}
	cand := e.pending[0]
	prs, err := e.resolve(ctx, cand)
	ctx = e.currentWindow(ctx)
	if err != nil {
		return false, err
	}
	// A changed head was never checked for uniqueness in this scan.
	// Leave the candidate pending for the normal retry check.
	for _, pr := range prs {
		if admitted != nil && admitted[pr.Number] != pr.Head.Sha {
			return false, nil
		}
	}
	if retry && len(prs) != 0 {
		open, err := e.openPRs(ctx, "")
		ctx = e.currentWindow(ctx)
		if err != nil {
			return false, err
		}
		prs = slices.DeleteFunc(prs, func(pr forge.PullRequest) bool { return !uniqueHead(open, pr) })
	}
	e.pending = e.pending[1:]
	if len(prs) == 0 {
		return false, nil
	}

	refs := make([]gitops.MergedRef, len(prs))
	for i, p := range prs {
		refs[i] = gitops.MergedRef{PR: p.Number, Head: p.Head.Sha, Ref: fmt.Sprintf("refs/pull/%d/head", p.Number)}
	}
	stagingBranch := e.stagingBranch()
	stage, conflictPR, err := e.st.BuildStaging(ctx, e.cfg.Base, stagingBranch, refs)
	if err != nil {
		if conflictPR > 0 {
			if e.cfg.Metrics != nil {
				e.cfg.Metrics.IncStagingConflict(e.metricLabels())
			}
			return false, e.handleStagingConflict(ctx, prs, conflictPR)
		}
		e.enqueue(cand)
		return false, err
	}
	phase := "waiting_gate"
	if e.bisectOrigins[cand[0]] {
		phase = "bisecting"
		delete(e.bisectOrigins, cand[0])
	}
	sha := stage.SHA
	a := &activeBatch{
		prs:           prs,
		stagingBranch: stagingBranch,
		stagingSHA:    sha,
		baseSHA:       stage.Base,
		baseGen:       e.baseGen,
		phase:         phase,
		phaseSince:    e.now(),
	}
	e.active = append(e.active, a)
	e.stageNeedsSave = e.cfg.Checkpoint != nil
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.IncBatchesStarted(e.metricLabels())
	}
	e.batchLogger(a).Info("testing batch", "event", "staged", "prs", numbersOf(prs), "stagingBranch", a.stagingBranch, "sha", short(sha))
	return true, nil
}

func (e *Engine) batchLogger(a *activeBatch) *slog.Logger {
	return e.logger.With("staging_branch", a.stagingBranch, "staging_sha", a.stagingSHA)
}

func (e *Engine) logMergeFailure(a *activeBatch, pr forge.PullRequest, operation string, err error) {
	logger := e.batchLogger(a).With("pr", pr.Number, "head_sha", pr.Head.Sha, "operation", operation, "error", logging.Error(err))
	if operation == "claim" || operation == "release" {
		logger.Error("native merge release failed", "event", "merge_release_failed")
	} else {
		logger.Error("native merge recovery failed", "event", "merge_recovery_failed")
	}
}

func (e *Engine) linger(ready []int) bool {
	if e.cfg.BatchLinger <= 0 {
		return false
	}
	if e.cfg.BatchTarget > 0 && len(ready) >= e.cfg.BatchTarget {
		return false
	}
	now := e.now()
	if e.lingerSince.IsZero() {
		e.lingerSince = now
		e.logger.Info("batch linger started", "event", "batch_lingering", "linger", e.cfg.BatchLinger, "target", e.cfg.BatchTarget, "ready", ready)
		return true
	}
	return now.Sub(e.lingerSince) < e.cfg.BatchLinger
}

// Keep the diagnostic URL tied to the decision without a separate API read.
func (e *Engine) recheckGate(ctx context.Context, a *activeBatch, target *string) (string, error) {
	reader, ok := e.fc.(interface {
		RunStatusWithTarget(context.Context, string, string, string, string) (string, string, error)
	})
	if !ok {
		return e.fc.RunStatus(ctx, e.cfg.Owner, e.cfg.Repo, a.stagingSHA, a.stagingBranch)
	}
	status, link, err := reader.RunStatusWithTarget(ctx, e.cfg.Owner, e.cfg.Repo, a.stagingSHA, a.stagingBranch)
	if err == nil {
		if link == "" {
			*target = e.commitURL(a.stagingSHA)
		} else {
			*target = e.publicRunURL(link, a.stagingSHA)
		}
	}
	return status, err
}

func (e *Engine) checkActive(ctx context.Context) (bool, error) {
	for _, a := range e.active {
		// A rerun can supersede a failure while an earlier batch is active.
		if !e.readyToResolve(a) {
			continue
		}
		if a.outcome == "" {
			changed, err := e.requeueActiveIfHeadChanged(ctx, a)
			ctx = e.currentWindow(ctx)
			if err != nil {
				return false, err
			}
			if changed {
				return false, nil
			}
			reader, combined := e.fc.(interface {
				RunStatusWithTarget(context.Context, string, string, string, string) (string, string, error)
			})
			var status, debugURL string
			if combined {
				status, debugURL, err = reader.RunStatusWithTarget(ctx, e.cfg.Owner, e.cfg.Repo, a.stagingSHA, a.stagingBranch)
			} else {
				status, err = e.fc.RunStatus(ctx, e.cfg.Owner, e.cfg.Repo, a.stagingSHA, a.stagingBranch)
			}
			if err != nil {
				return false, err
			}
			switch status {
			case "success", "failure", "cancelled", "error":
				if !combined {
					if changed, err := e.requeueActiveIfHeadChanged(ctx, a); changed || err != nil {
						return false, err
					}
					debugURL = e.debugURL(ctx, a)
				} else if debugURL == "" {
					debugURL = e.commitURL(a.stagingSHA)
				}
				changed, err = e.requeueActiveIfHeadChanged(ctx, a)
				ctx = e.currentWindow(ctx)
				if err != nil {
					return false, err
				}
				if changed {
					return false, nil
				}
				debugURL = e.publicRunURL(debugURL, a.stagingSHA)
				if status != "success" {
					if stale, err := e.checkBase(ctx, a); stale || err != nil {
						return stale, err
					}
					fresh, err := e.recheckGate(ctx, a, &debugURL)
					if err != nil {
						return false, err
					}
					if fresh != status {
						continue
					}
				}
				a.outcome = status
				e.batchLogger(a).Info("staging gate completed", "event", "gate_"+status, "status", status)
				a.debugURL = debugURL
				if e.cfg.Metrics != nil {
					e.cfg.Metrics.IncGateOutcome(e.metricLabels(), status)
					e.cfg.Metrics.ObserveGateDuration(e.metricLabels(), status, e.now().Sub(a.phaseSince))
				}
				if status == "success" {
					a.rejecting = nil
					a.phase = "waiting_merge"
					a.phaseSince = e.now()
				}
			default: // "", running, waiting, blocked -> keep waiting
				continue
			}
		}
		if a.baseGen != e.baseGen {
			e.requeueStaleActive(ctx, a)
			return true, nil
		}
		switch a.outcome {
		case "success":
			resolved, merged, err := e.land(ctx, a)
			if merged > 0 {
				e.baseGen++
				if !resolved {
					a.baseGen = e.baseGen
				}
				e.requeueStaleActives(e.currentWindow(ctx))
			}
			if err != nil {
				return merged > 0, err
			}
			if !resolved {
				return merged > 0, nil
			}
		case "failure", "cancelled", "error":
			resolved, err := e.bisectOrBounce(ctx, a, a.outcome)
			if err != nil {
				return false, err
			}
			if !resolved {
				return false, nil
			}
		}
		return true, nil
	}
	return false, nil
}

func (e *Engine) requeueActiveIfHeadChanged(ctx context.Context, a *activeBatch) (bool, error) {
	changed, err := e.activeHeadChanged(ctx, a)
	ctx = e.currentWindow(ctx)
	if err != nil || !changed {
		return changed, err
	}
	e.requeueChangedActive(ctx, a)
	return true, nil
}

func (e *Engine) activeHeadChanged(ctx context.Context, a *activeBatch) (bool, error) {
	for _, staged := range a.prs {
		var err error
		ctx, err = e.renewWindow(ctx)
		if err != nil {
			return false, err
		}
		current, err := e.getPR(ctx, staged.Number)
		if err != nil {
			return false, err
		}
		if current.State != "open" || current.Merged {
			continue
		}
		if current.Head.Sha != staged.Head.Sha {
			return true, nil
		}
	}
	return false, nil
}

// land releases one PR at a time to the forge's scheduled auto-merge worker.
// The next PR is not released until the previous one is observed merged.
// After each release it waits within a bounded grace window for the forge to
// complete the merge, so the whole queue can land within one tick; if the
// merge has not completed by the deadline it returns unresolved and the next
// tick re-checks (nativeMergeTimeout recovery still applies across ticks).
func (e *Engine) land(ctx context.Context, a *activeBatch) (resolved bool, merged int, err error) {
	requeue := func(reason string, prs []forge.PullRequest) (bool, int, error) {
		e.requeueActiveRemainder(a, "requeued after "+reason, prs)
		e.cleanupBatch(ctx, a)
		return true, merged, nil
	}
	for len(a.prs) > 0 {
		var err error
		ctx, err = e.renewWindow(ctx)
		if err != nil {
			return false, merged, err
		}
		staged := a.prs[0]
		current, err := e.getPR(ctx, staged.Number)
		if err != nil {
			return false, merged, err
		}
		var releasePRs []forge.PullRequest
		outstanding := a.releasedPR == staged.Number || a.uncertain
		if outstanding && a.recovery == nil && !current.Merged && (current.State != "open" || current.Base.Ref != e.cfg.Base) {
			// The old head may disappear from the open list on close or retarget.
			if err := e.revokeRelease(ctx, staged.Number, staged.Head.Sha, a.stagingSHA); err != nil {
				return false, merged, err
			}
		} else if outstanding && a.recovery == nil {
			releasePRs, err = e.openPRs(ctx, "")
			ctx = e.currentWindow(ctx)
			if err != nil {
				return false, merged, err
			}
			shared, err := e.checkOpenRelease(ctx, releasePRs, staged.Number, staged.Head.Sha, a.stagingSHA)
			if err != nil {
				return false, merged, err
			}
			if shared && !current.Merged && current.Head.Sha == staged.Head.Sha && current.Base.Ref == e.cfg.Base {
				return requeue("released head is shared", a.prs)
			}
		}
		if current.Merged {
			if e.waitForMergeParent(a, current) {
				return false, merged, nil
			}
			merged++
			if !e.confirmMerge(ctx, a, current) {
				return true, merged, nil
			}
			continue
		}
		if current.Base.Ref != e.cfg.Base {
			e.observeQueueExit(staged.Number, "dropped")
			return requeue("PR retargeted", a.prs[1:])
		}
		if current.State != "open" {
			e.skipLand(ctx, staged, current, fmt.Sprintf("state changed to %q", current.State), len(a.prs) > 1, a.debugURL, false)
			return requeue("an earlier PR left the batch", a.prs[1:])
		}
		if a.rejecting != nil {
			if _, err := e.bounceScheduled(ctx, a.rejecting, staged.Number, staged.Head.Sha,
				"the forge did not complete its scheduled merge after repeated attempts", "error", a.debugURL); err != nil {
				return false, merged, err
			}
			return requeue("an earlier PR failed to merge", a.prs[1:])
		}
		if current.Head.Sha != staged.Head.Sha {
			// Only a release we attempted can need withdrawal on the old head.
			// skipLand checks the new head separately after any status write.
			if outstanding && releasePRs == nil {
				releasePRs, err = e.openPRs(ctx, "")
				ctx = e.currentWindow(ctx)
				if err != nil {
					return false, merged, err
				}
			}
			if outstanding && !slices.ContainsFunc(releasePRs, func(p forge.PullRequest) bool { return p.Head.Sha == staged.Head.Sha }) {
				target, err := e.releaseTarget(ctx, staged.Head.Sha)
				if err != nil {
					return false, merged, err
				}
				if target == "" || e.matchesCommitURL(target, a.stagingSHA) {
					if err := e.setQueueStatus(ctx, staged.Head.Sha, "error", "merge queue: PR changed before merge; re-queued", a.debugURL); err != nil {
						e.logMergeFailure(a, staged, "revoke", err)
						return false, merged, err
					}
				}
			}
			e.skipLand(
				ctx,
				staged,
				current,
				fmt.Sprintf("head changed from %s to %s", short(staged.Head.Sha), short(current.Head.Sha)),
				len(a.prs) > 1,
				a.debugURL,
				true,
			)
			return requeue("PR head changed", a.prs)
		}

		cancelled := func() (bool, int, error) {
			if outstanding || a.recovery != nil {
				e.batchLogger(a).Info("PR skipped before merge", "event", "pr_skipped", "head_sha", staged.Head.Sha, "pr", staged.Number, "reason", "auto-merge is no longer scheduled")
				// Never lose an outstanding success to a best-effort notification.
				if a.recovery == nil {
					if err := e.revokeRelease(ctx, staged.Number, staged.Head.Sha, a.stagingSHA); err != nil {
						return false, merged, err
					}
				}
				e.notifyPR(ctx, staged.Number, "", "", "Skipped by merge queue",
					"shunt skipped this PR before landing because auto-merge is no longer scheduled. It will be re-tested if it remains queued.",
					a.debugURL, true, false)
			} else {
				e.skipLand(ctx, staged, current, "auto-merge is no longer scheduled", len(a.prs) > 1, a.debugURL, true)
			}
			return requeue("auto-merge was cancelled", a.prs)
		}
		schedule, err := e.fc.AutomergeState(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
		if err != nil {
			return false, merged, err
		}
		if !schedule.Scheduled {
			return cancelled()
		}
		if r := a.recovery; r != nil && r.restored && !r.schedule.Scheduled {
			// Pin the first successful read after restoration, even on a later tick.
			r.schedule = schedule
		}

		ctx, err = e.renewWindow(ctx)
		if err != nil {
			return false, merged, err
		}
		if a.recovery == nil && staged.Schedule.Scheduled && !sameSchedule(staged.Schedule, schedule) {
			e.clearMergeFailure(staged.Head.Sha)
			if outstanding {
				if err := e.revokeRelease(ctx, staged.Number, staged.Head.Sha, a.stagingSHA); err != nil {
					return false, merged, err
				}
			}
			return requeue("schedule changed", a.prs)
		}
		status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, staged.Head.Sha, e.cfg.StatusCtx)
		if err != nil {
			return false, merged, err
		}
		release := ok && isLandingSuccess(status)
		if a.blockPending != nil {
			if release && !sameRelease(*a.blockPending, status) {
				return requeue("release changed", a.prs)
			}
			if !release {
				a.blockPending = nil
				a.recovery = &timeoutRecovery{schedule: schedule}
			}
		}
		if a.recovery != nil && (!ok || !e.timeoutBlock(status, a.debugURL)) {
			return requeue("timeout block changed", a.prs)
		}
		if release {
			// A late grant we did not issue must not block unrelated heads.
			missing := strings.TrimSpace(status.TargetURL) == ""
			owned := e.matchesCommitURL(status.TargetURL, a.stagingSHA)
			if !missing && !owned || missing && !outstanding && hasStatusTarget(e.fc) {
				return requeue("another attempt released this head", a.prs[1:])
			}
			if !e.nativeMergeTimedOut(a, status.CreatedAt) {
				return false, merged, nil
			}
			if !owned && (status.TargetURL != "" || hasStatusTarget(e.fc)) {
				return false, merged, errors.New("cannot verify timed-out release ownership")
			}
			current, err = e.getPR(ctx, staged.Number)
			if err != nil {
				return false, merged, err
			}
			if current.Merged {
				continue
			}
			if current.State != "open" || current.Base.Ref != e.cfg.Base || current.Head.Sha != staged.Head.Sha {
				continue
			}
			state, err := e.fc.AutomergeState(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
			if err != nil {
				return false, merged, err
			}
			if !state.Scheduled {
				return cancelled()
			}
			if !sameSchedule(schedule, state) {
				if err := e.revokeRelease(ctx, staged.Number, staged.Head.Sha, a.stagingSHA); err != nil {
					return false, merged, err
				}
				e.clearMergeFailure(staged.Head.Sha)
				return requeue("schedule changed", a.prs)
			}
			if !a.timeoutLogged {
				e.batchLogger(a).Error("native auto-merge timed out", "event", "merge_timeout", "pr", staged.Number, "head_sha", staged.Head.Sha)
				a.timeoutLogged = true
			}
			// Keep tracking the outstanding release until its head is unique.
			open, err := e.openPRs(ctx, "")
			ctx = e.currentWindow(ctx)
			if err != nil || !uniqueHead(open, current) {
				return false, merged, err
			}
			latest, found, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, staged.Head.Sha, e.cfg.StatusCtx)
			if err != nil {
				return false, merged, err
			}
			if !found || !sameRelease(status, latest) {
				return requeue("release changed", a.prs)
			}
			if err := e.setQueueStatus(ctx, staged.Head.Sha, "error", statusDescription("Merge did not complete"), a.debugURL); err != nil {
				e.logMergeFailure(a, staged, "block", err)
				a.blockPending = &latest
				return false, merged, fmt.Errorf("block timed-out auto-merge for PR #%d: %w", staged.Number, err)
			}
			// Once blocked, this batch must never grant another success.
			// Resume the interrupted step without counting a second timeout.
			a.blockPending = nil
			a.recovery = &timeoutRecovery{schedule: state}
		}
		if recovery := a.recovery; recovery != nil {
			ctx, err = e.renewWindow(ctx)
			if err != nil {
				return false, merged, err
			}
			fresh, err := e.fc.AutomergeState(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
			if err != nil {
				return false, merged, err
			}
			if fresh.Scheduled && !sameSchedule(recovery.schedule, fresh) {
				e.clearMergeFailure(staged.Head.Sha)
				return requeue("schedule changed", a.prs)
			}
			if !fresh.Scheduled {
				return cancelled()
			}
			if !recovery.restored {
				if e.strikeMergeFailure(staged) {
					e.batchLogger(a).Warn("native merge recovery limit reached", "event", "merge_recovery_exhausted", "head_sha", staged.Head.Sha, "pr", staged.Number, "head", short(staged.Head.Sha))
					a.rejecting = &rejection{schedule: fresh, timeout: true}
					continue
				}
				if err := e.scheduleAutomerge(ctx, current); err != nil {
					e.logMergeFailure(a, staged, "schedule", err)
					e.cleanupBatch(ctx, a)
					e.requeueActiveRemainder(a, "requeued after merge restoration failed", a.prs[1:])
					return false, merged, fmt.Errorf("restore auto-merge for PR #%d: %w", staged.Number, err)
				}
				recovery.restored = true
				// A consumed schedule gets a new event. Pin it for pending retries.
				restored, err := e.fc.AutomergeState(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
				if err != nil {
					recovery.schedule = forge.AutomergeState{}
					return false, merged, err
				}
				if !restored.Scheduled {
					return requeue("auto-merge was cancelled", a.prs[1:])
				}
				recovery.schedule = restored
			}
			open, err := e.openPRs(ctx, "")
			ctx = e.currentWindow(ctx)
			if err != nil || !uniqueHead(open, current) {
				return false, merged, err
			}
			latest, found, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, staged.Head.Sha, e.cfg.StatusCtx)
			if err != nil {
				return false, merged, err
			}
			if !found || !e.timeoutBlock(latest, a.debugURL) {
				return requeue("timeout block changed", a.prs)
			}
			if err := e.setQueueStatus(ctx, current.Head.Sha, "pending", queueRestoreDescription, a.debugURL); err != nil {
				e.logMergeFailure(a, staged, "pending", err)
				return false, merged, fmt.Errorf("block restored auto-merge for PR #%d: %w", staged.Number, err)
			}
			e.cleanupBatch(ctx, a)
			e.requeueActiveRemainder(a, "retrying after forge merge recovery", a.prs)
			e.notifyPR(
				ctx,
				staged.Number,
				staged.Head.Sha,
				"",
				"Merge did not complete",
				"the forge did not complete its scheduled merge; shunt restored the queue entry for a fresh test.",
				a.debugURL,
				true,
				false,
			)
			e.batchLogger(a).Info("queue entry restored for a fresh test", "event", "merge_restored", "head_sha", staged.Head.Sha, "pr", staged.Number)
			return true, merged, nil
		}
		if !ok || status.Status != "pending" || status.Description != landingClaimDescription {
			if stop, err := e.checkLandingHead(ctx, a); stop || err != nil {
				return stop, merged, err
			}
			ctx = e.currentWindow(ctx)
			if err := e.setQueueStatus(ctx, staged.Head.Sha, "pending", landingClaimDescription, e.commitURL(a.stagingSHA)); err != nil {
				e.logMergeFailure(a, staged, "claim", err)
				return false, merged, err
			}
		}
		ctx, err = e.renewWindow(ctx)
		if err != nil {
			return false, merged, err
		}
		gate, err := e.admissionGate(ctx)
		if err != nil {
			return false, merged, err
		}
		if blocked, reason, err := gate.blocks(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, staged.Number, staged.Head.Sha, nil); err != nil {
			return false, merged, err
		} else if blocked {
			e.skipLand(ctx, staged, current, reason, len(a.prs) > 1, a.debugURL, true)
			return requeue("an earlier PR was blocked", a.prs[1:])
		}
		ctx, err = e.renewWindow(ctx)
		if err != nil {
			return false, merged, err
		}
		// A second PR can appear during the gate read, and a rerun can start
		// during the paginated head scan. Bracket one scan with two verdicts.
		for pass := range 2 {
			verdict, err := e.recheckGate(ctx, a, &a.debugURL)
			if err != nil {
				return false, merged, err
			}
			switch verdict {
			case "success":
			case "failure", "cancelled", "error":
				return requeue("staging result changed", a.prs)
			default:
				return false, merged, nil
			}
			ctx, err = e.renewWindow(ctx)
			if err != nil {
				return false, merged, err
			}
			if pass == 0 {
				if stop, err := e.checkLandingHead(ctx, a); stop || err != nil {
					return stop, merged, err
				}
				ctx, err = e.renewWindow(ctx)
				if err != nil {
					return false, merged, err
				}
			}
		}
		current, err = e.getPR(ctx, staged.Number)
		if err != nil {
			return false, merged, err
		}
		if current.Merged {
			continue
		}
		if current.State != "open" || current.Base.Ref != e.cfg.Base || current.Head.Sha != staged.Head.Sha {
			continue
		}
		state, err := e.fc.AutomergeState(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
		if err != nil {
			return false, merged, err
		}
		if !state.Scheduled {
			return cancelled()
		}
		if !sameSchedule(schedule, state) {
			e.clearMergeFailure(staged.Head.Sha)
			return requeue("schedule changed", a.prs)
		}
		ctx, err = e.renewWindow(ctx)
		if err != nil {
			return false, merged, err
		}
		if stale, err := e.checkBase(ctx, a); stale || err != nil {
			return stale, merged, err
		}
		if err := e.setQueueStatus(ctx, staged.Head.Sha, "success", landingSuccessDescription, e.commitURL(a.stagingSHA)); err != nil {
			e.logMergeFailure(a, staged, "release", err)
			a.uncertain = true
			return false, merged, err
		}
		a.uncertain = false
		a.releasedPR = staged.Number
		a.releasedAt = e.now()
		a.timeoutLogged = false
		e.batchLogger(a).Info("PR released to native auto-merge", "event", "merge_released", "head_sha", staged.Head.Sha, "pr", staged.Number)

		// Wait for the forge to complete the scheduled merge so the
		// whole queue can land within this tick. The merge queue must
		// land in order — we cannot set success on PR N+1 until PR N
		// has merged. Poll within a bounded grace window; if the merge
		// has not completed by the deadline, return unresolved and let
		// the next tick re-check (nativeMergeTimeout recovery still
		// applies across ticks). Bail early if the PR left the
		// mergeable state — it is not likely to succeed.
		deadline := e.now().Add(nativeMergeGrace)
		for {
			current, err = e.getPR(ctx, staged.Number)
			if err != nil {
				e.batchLogger(a).Warn("post-merge check failed", "event", "merge_check_failed", "head_sha", staged.Head.Sha, "pr", staged.Number, "error", logging.Error(err))
				return false, merged, nil
			}
			if current.Merged {
				if _, err := e.checkRelease(ctx, staged.Number, staged.Head.Sha, a.stagingSHA); err != nil {
					return false, merged, err
				}
				ctx = e.currentWindow(ctx)
				if e.waitForMergeParent(a, current) {
					return false, merged, nil
				}
				merged++
				if !e.confirmMerge(ctx, a, current) {
					return true, merged, nil
				}
				break
			}
			if current.State != "open" || current.Base.Ref != e.cfg.Base || current.Head.Sha != staged.Head.Sha {
				// PR left the mergeable state while we waited; the
				// next tick's preflight will requeue it.
				return false, merged, nil
			}
			if !e.now().Before(deadline) {
				// Reasonable effort exhausted; next tick picks it up.
				return false, merged, nil
			}
			select {
			case <-e.currentWindow(ctx).Done():
				return false, merged, nil
			case <-time.After(nativeMergePoll):
			}
		}
	}

	e.cleanupBatch(ctx, a)

	return true, merged, nil
}

func (e *Engine) scheduleAutomerge(ctx context.Context, pr forge.PullRequest) error {
	if pr.State != "open" || pr.Merged {
		return nil
	}
	result, err := e.fc.ScheduleAutomerge(ctx, e.cfg.Owner, e.cfg.Repo, pr.Number, e.cfg.MergeStyle, pr.Head.Sha)
	if err != nil {
		return err
	}
	if !result.Eligible {
		return fmt.Errorf("forge rejected auto-merge for PR #%d", pr.Number)
	}
	return nil
}

func sameRelease(a, b forge.CommitStatus) bool {
	return a.ID == b.ID && a.CreatedAt.Equal(b.CreatedAt) && a.Status == b.Status &&
		a.Description == b.Description && a.TargetURL == b.TargetURL
}

func (e *Engine) timeoutBlock(status forge.CommitStatus, target string) bool {
	return status.Status == "error" && status.Description == statusDescription("Merge did not complete") &&
		e.timeoutTargetMatches(status.TargetURL, target)
}

func (e *Engine) timeoutTargetMatches(target, expected string) bool {
	if target != "" {
		return target == expected
	}
	return !hasStatusTarget(e.fc)
}

// Only legacy embedded clients omit the target from their status API.
func hasStatusTarget(fc ForgeAPI) bool {
	if _, builtIn := fc.(*forge.Client); builtIn {
		return true
	}
	reader, ok := fc.(interface{ HasStatusTarget() bool })
	return ok && reader.HasStatusTarget()
}

func (e *Engine) nativeMergeTimedOut(a *activeBatch, statusCreatedAt time.Time) bool {
	releasedAt := statusCreatedAt
	if !a.releasedAt.IsZero() {
		releasedAt = a.releasedAt
	}
	if releasedAt.IsZero() {
		a.releasedAt = e.now()
		return false
	}
	return !e.now().Before(releasedAt.Add(nativeMergeTimeout))
}

// strikeMergeFailure records one more consecutive native-merge timeout for
// the PR's current head SHA and reports whether mergeStrikeCap was reached.
// A successful merge clears the strike via clearMergeFailure, so the counter
// only accumulates across genuinely repeated failures on the same head.
func (e *Engine) strikeMergeFailure(staged forge.PullRequest) bool {
	e.mergeStrikes[staged.Head.Sha]++
	return e.mergeStrikes[staged.Head.Sha] >= mergeStrikeCap
}

// clearMergeFailure forgets native-merge failure tracking for a head SHA
// (called when the PR merges, so a later PR reusing the head isn't penalized).
func (e *Engine) clearMergeFailure(headSHA string) {
	delete(e.mergeStrikes, headSHA)
}

func (e *Engine) recordLanded(ctx context.Context, a *activeBatch, staged forge.PullRequest) {
	if !a.releasedAt.IsZero() {
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.ObserveNativeMergeDuration(e.metricLabels(), e.now().Sub(a.releasedAt))
		}
	}
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.IncPRMerge(e.metricLabels())
	}
	e.clearMergeFailure(staged.Head.Sha)
	e.observeQueueExit(staged.Number, "merged")
	e.notifyPR(
		ctx,
		staged.Number,
		staged.Head.Sha,
		"",
		"Landed via merge queue",
		"shunt tested this PR in a staging batch, then the forge completed its scheduled merge.",
		a.debugURL,
		true,
		true,
	)
	e.batchLogger(a).Info("PR merged", "event", "landed", "head_sha", staged.Head.Sha, "pr", staged.Number)
}

func (e *Engine) checkBase(ctx context.Context, a *activeBatch) (bool, error) {
	if a.baseSHA == "" {
		return false, nil
	}
	reader, ok := e.fc.(branchReader)
	if !ok {
		return false, errors.New("cannot verify staging base")
	}
	tip, err := reader.BranchHead(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
	if err != nil || tip == a.baseSHA {
		return false, err
	}
	e.requeueStaleActive(ctx, a)
	return true, nil
}

// A release belongs to a staging attempt, even though the forge applies it
// to the whole commit. Withdraw only our own grant if another PR inherits it.
func (e *Engine) checkRelease(ctx context.Context, number int, head, staging string) (bool, error) {
	open, err := e.openPRs(ctx, "")
	ctx = e.currentWindow(ctx)
	if err != nil {
		return false, err
	}
	return e.checkOpenRelease(ctx, open, number, head, staging)
}

func (e *Engine) checkOpenRelease(ctx context.Context, open []forge.PullRequest, number int, head, staging string) (bool, error) {
	for _, pr := range open {
		if pr.Head.Sha == head && (pr.Number != number || pr.Base.Ref != e.cfg.Base) {
			return true, e.revokeRelease(ctx, number, head, staging)
		}
	}
	return false, nil
}

func (e *Engine) setQueueStatus(ctx context.Context, sha, state, description, target string) error {
	return e.fc.SetCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, sha, e.cfg.StatusCtx, state, description, target)
}

func isLandingSuccess(status forge.CommitStatus) bool {
	return status.Status == "success" && status.Description == landingSuccessDescription
}

// An empty target without an error means no queue release is present.
func (e *Engine) releaseTarget(ctx context.Context, head string) (string, error) {
	status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, head, e.cfg.StatusCtx)
	if err != nil || !ok || !isLandingSuccess(status) {
		return "", err
	}
	if strings.TrimSpace(status.TargetURL) == "" {
		return "", errors.New("cannot verify release ownership: missing status target URL")
	}
	return status.TargetURL, nil
}

func (e *Engine) revokeRelease(ctx context.Context, number int, head, staging string) error {
	target, err := e.releaseTarget(ctx, head)
	if err != nil || target == "" || !e.matchesCommitURL(target, staging) {
		return err
	}
	err = e.setQueueStatus(ctx, head, "pending", "merge queue: release superseded", target)
	if err != nil {
		e.logger.Error("native merge recovery failed", "event", "merge_recovery_failed", "operation", "revoke",
			"pr", number, "head_sha", head, "staging_sha", staging, "error", logging.Error(err))
	}
	return err
}

func (e *Engine) checkLandingHead(ctx context.Context, a *activeBatch) (stop bool, err error) {
	open, err := e.openPRs(ctx, "")
	if err != nil || uniqueHead(open, a.prs[0]) {
		return false, err
	}
	e.stopLanding(ctx, a, "ambiguous head")
	return true, nil
}

func (e *Engine) stopLanding(ctx context.Context, a *activeBatch, reason string) {
	pr := a.prs[0]
	e.logger.Warn("landing stopped", "event", "landing_stopped", "pr", pr.Number, "head_sha", pr.Head.Sha, "staging_sha", a.stagingSHA, "reason", reason)
	e.requeueActiveRemainder(a, "requeued after "+reason, a.prs[1:])
	e.cleanupBatch(ctx, a)
}

func uniqueHead(open []forge.PullRequest, staged forge.PullRequest) bool {
	found := false
	for _, pr := range open {
		if pr.Head.Sha == "" {
			return false
		}
		if pr.Head.Sha == staged.Head.Sha {
			if found || pr.Number != staged.Number || pr.Base.Ref != staged.Base.Ref {
				return false
			}
			found = true
		}
	}
	return found
}

// The merge can be visible before its commit. Keep checking shared heads
// on every pass, but never extend the original release deadline.
func (e *Engine) waitForMergeParent(a *activeBatch, pr forge.PullRequest) bool {
	return a.baseSHA != "" && a.releasedPR == pr.Number && pr.Head.Sha == a.prs[0].Head.Sha &&
		pr.Base.Ref == e.cfg.Base && pr.MergeCommitSHA != "" && pr.MergeParentSHA == "" &&
		!e.nativeMergeTimedOut(a, time.Time{})
}

// Only this batch's release can advance the tested prefix. A success status
// from another attempt can trigger timeout recovery but cannot prove a merge.
func (e *Engine) confirmMerge(ctx context.Context, a *activeBatch, current forge.PullRequest) bool {
	staged := a.prs[0]
	if a.releasedPR != staged.Number || current.Number != staged.Number ||
		current.Head.Sha != staged.Head.Sha || current.Base.Ref != e.cfg.Base ||
		a.baseSHA != "" && (current.MergeCommitSHA == "" || current.MergeParentSHA != a.baseSHA) {
		e.observeQueueExit(staged.Number, "dropped")
		e.stopLanding(ctx, a, "unexpected merge")
		return false
	}
	e.recordLanded(ctx, a, staged)
	if a.baseSHA != "" {
		a.baseSHA = current.MergeCommitSHA
	}
	a.prs = a.prs[1:]
	a.rejecting = nil
	a.recovery = nil
	a.releasedPR = 0
	a.releasedAt = time.Time{}
	a.timeoutLogged = false
	a.blockPending = nil
	a.uncertain = false
	return true
}

func (e *Engine) requeueActiveRemainder(a *activeBatch, state string, prs []forge.PullRequest) {
	nums := numbersOf(prs)
	if len(nums) > 0 {
		e.enqueueWithState(state, nums)
		e.batchLogger(a).Info("batch requeued", "event", "batch_requeued", "prs", nums, "reason", state)
	}
}

func (e *Engine) handleStagingConflict(ctx context.Context, prs []forge.PullRequest, conflictPR int) error {
	nums := numbersOf(prs)
	idx := indexOfNum(nums, conflictPR)
	if idx < 0 {
		return fmt.Errorf("stager reported conflict on PR #%d outside candidate %v", conflictPR, nums)
	}
	if idx == 0 {
		if _, err := e.bounceScheduled(ctx, &rejection{schedule: prs[idx].Schedule}, conflictPR, prs[idx].Head.Sha, "merge conflict while staging the PR", "error", ""); err != nil {
			e.enqueue(nums)
			return err
		}
		if len(nums) > 1 {
			rest := append([]int(nil), nums[1:]...)
			e.enqueueWithState("retrying after staging conflict; testing a smaller batch", rest)
			e.logger.Info("batch conflict on first PR", "event", "staging_conflict", "prs", nums, "conflictPR", conflictPR, "requeued", rest)
		}
		return nil
	}

	prefix := append([]int(nil), nums[:idx]...)
	suffix := append([]int(nil), nums[idx:]...)
	e.enqueueWithState("retrying after staging conflict; testing a smaller batch", prefix, suffix)
	e.logger.Info("batch conflict split", "event", "staging_conflict", "prs", nums, "conflictPR", conflictPR, "prefix", prefix, "suffix", suffix)
	return nil
}

func (e *Engine) skipLand(ctx context.Context, staged, current forge.PullRequest, reason string, hasRemainder bool, debugURL string, willRetry bool) {
	num := staged.Number
	e.logger.Info("PR skipped before merge", "event", "pr_skipped", "head_sha", staged.Head.Sha, "pr", num, "reason", reason, "hasRemainder", hasRemainder)
	if current.State == "open" && !current.Merged {
		sha := current.Head.Sha
		if open, err := e.openPRs(ctx, ""); err != nil || !uniqueHead(open, current) {
			sha = ""
		} else if target, err := e.releaseTarget(e.currentWindow(ctx), sha); err != nil || target != "" {
			// A best-effort notification must never withdraw a release.
			sha = ""
		}
		ctx = e.currentWindow(ctx)
		e.notifyPR(ctx, num, sha, "error", "Skipped by merge queue", "shunt skipped this PR before landing because "+reason+". It will be re-tested if it remains queued.", debugURL, true, !willRetry)
	}
}

// bisectOrBounce: a size-1 failing batch bounces the culprit; a larger batch is
// split in half, with the first half tested next (the good half lands, the
// recursion isolates the bad PR(s)).
func (e *Engine) bisectOrBounce(ctx context.Context, a *activeBatch, status string) (bool, error) {
	nums := numbersOf(a.prs)

	if len(nums) == 1 {
		if a.rejecting == nil {
			a.rejecting = &rejection{schedule: a.prs[0].Schedule}
		}
		bounced, err := e.bounceScheduled(ctx, a.rejecting, nums[0], a.prs[0].Head.Sha, fmt.Sprintf("merge-queue gate **%s**", status), gateOutcomeStatus(status), a.debugURL)
		if err != nil {
			a.outcome = ""
			return false, err
		}
		e.cleanupBatch(ctx, a)
		return bounced, nil
	}
	e.cleanupBatch(ctx, a)
	mid := len(nums) / 2
	first := append([]int(nil), nums[:mid]...)
	second := append([]int(nil), nums[mid:]...)
	e.markBisectOrigins(first[0], second[0])
	e.enqueueWithState("retrying after gate "+status+"; isolating the batch", first, second)
	e.batchLogger(a).Info("batch failed; bisecting", "event", "bisected", "prs", nums, "status", status, "first", first, "second", second)
	return true, nil
}

// markBisectOrigins records the first PR of each bisection sub-batch so that
// startNext can set phase = "bisecting" when it stages them.
func (e *Engine) markBisectOrigins(firstPRs ...int) {
	if e.bisectOrigins == nil {
		e.bisectOrigins = map[int]bool{}
	}
	for _, n := range firstPRs {
		e.bisectOrigins[n] = true
	}
}

func gateOutcomeStatus(status string) string {
	if status == "failure" {
		return "failure"
	}
	return "error"
}

func sameSchedule(a, b forge.AutomergeState) bool {
	if a.EventID != 0 || b.EventID != 0 {
		return a.EventID == b.EventID
	}
	return a.UpdatedAt.Equal(b.UpdatedAt)
}

func (e *Engine) bounceScheduled(ctx context.Context, reject *rejection, num int, expectedHeadSHA, reason, statusState, debugURL string) (bool, error) {
	pr, err := e.getPR(ctx, num)
	if err != nil || pr.State != "open" || pr.Merged || pr.Base.Ref != e.cfg.Base {
		return false, err
	}
	if expectedHeadSHA != "" && pr.Head.Sha != expectedHeadSHA {
		e.enqueueWithState("requeued after PR head changed", []int{num})
		e.logger.Info("PR requeued instead of bounced after head changed", "event", "pr_requeued", "pr", num, "oldHead", short(expectedHeadSHA), "newHead", short(pr.Head.Sha))
		return false, nil
	}
	open, err := e.openPRs(ctx, "")
	ctx = e.currentWindow(ctx)
	if err != nil || !uniqueHead(open, pr) {
		return false, err
	}
	state, err := e.fc.AutomergeState(ctx, e.cfg.Owner, e.cfg.Repo, num)
	if err != nil {
		return false, err
	}
	if !state.Scheduled || reject.schedule.Scheduled && !sameSchedule(reject.schedule, state) {
		e.clearMergeFailure(pr.Head.Sha)
		return false, nil
	}
	// Another attempt may have released this head during the timeline read.
	status, found, err := e.fc.LatestCommitStatus(e.currentWindow(ctx), e.cfg.Owner, e.cfg.Repo, pr.Head.Sha, e.cfg.StatusCtx)
	if err != nil {
		return false, err
	}
	if reject.timeout && (!found || !e.timeoutBlock(status, debugURL)) {
		e.clearMergeFailure(pr.Head.Sha)
		return false, nil
	}
	if found && isLandingSuccess(status) {
		return false, nil
	}
	reject.schedule = state
	ctx = e.currentWindow(ctx)
	cancelled, err := e.fc.CancelAutomerge(ctx, e.cfg.Owner, e.cfg.Repo, num)
	if err != nil {
		reject.retry = true
		e.logger.Warn("PR rejected but cancellation failed", "event", "cancel_failed", "pr", num, "head_sha", expectedHeadSHA, "reason", reason, "error", logging.Error(err))
		return false, err
	}
	// A retry that finds no schedule cannot establish who withdrew it.
	if !cancelled && reject.retry {
		e.clearMergeFailure(pr.Head.Sha)
		return false, nil
	}
	e.notifyPR(ctx, num, pr.Head.Sha, statusState, "Bounced from merge queue", "shunt rejected this PR from the merge queue: "+reason+".", debugURL, true, true)
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.IncBounce(e.metricLabels())
	}
	e.observeQueueExit(num, "bounced")
	e.logger.Info("PR bounced", "event", "bounced", "head_sha", expectedHeadSHA, "pr", num, "reason", reason, "cancelled", cancelled)
	return true, nil
}

func (e *Engine) activeLimit() int {
	if e.cfg.BisectFanout > 0 {
		return e.cfg.BisectFanout
	}
	return 1
}

func (e *Engine) stagingBranch() string {
	e.stagingSeq++
	return fmt.Sprintf("%s-%d-%d", e.cfg.StagingBranch, e.now().UnixNano(), e.stagingSeq)
}

func (e *Engine) enqueue(cands ...[]int) {
	for _, cand := range cands {
		if len(cand) == 0 {
			continue
		}
		copyCand := append([]int(nil), cand...)
		e.markQueued(copyCand...)
		e.pending = append(e.pending, copyCand)
	}
	e.sortPending()
}

func (e *Engine) sortPending() {
	sort.SliceStable(e.pending, func(i, j int) bool {
		return e.pending[i][0] < e.pending[j][0]
	})
}

func (e *Engine) enqueueWithState(state string, cands ...[]int) {
	if e.requeueStates == nil {
		e.requeueStates = map[int]string{}
	}
	for _, cand := range cands {
		for _, num := range cand {
			e.requeueStates[num] = state
		}
	}
	e.enqueue(cands...)
}

func (e *Engine) readyToResolve(a *activeBatch) bool {
	first := firstPR(a.prs)
	for _, cand := range e.pending {
		if len(cand) > 0 && cand[0] < first {
			return false
		}
	}
	for _, other := range e.active {
		if other != a && firstPR(other.prs) < first {
			return false
		}
	}
	return true
}

func (e *Engine) freeSlotForEarlierPending(ctx context.Context) {
	if len(e.pending) == 0 || len(e.active) < e.activeLimit() {
		return
	}
	earliestPending := e.pending[0][0]
	idx := -1
	latest := -1
	for i, a := range e.active {
		if first := firstPR(a.prs); first > earliestPending && first > latest {
			idx = i
			latest = first
		}
	}
	if idx < 0 {
		return
	}
	a := e.active[idx]
	e.cleanupBatch(ctx, a)
	e.enqueueWithState("requeued; waiting for an earlier queue entry", numbersOf(a.prs))
	e.batchLogger(a).Info("speculative batch requeued for earlier candidate", "event", "batch_requeued", "reason", "earlier_candidate", "prs", numbersOf(a.prs), "earlier", e.pending[0])
}

func (e *Engine) requeueStaleActive(ctx context.Context, a *activeBatch) {
	e.cleanupBatch(ctx, a)
	e.enqueueWithState("requeued after base branch advanced", numbersOf(a.prs))
	e.batchLogger(a).Info("stale speculative batch requeued after base advanced", "event", "batch_requeued", "reason", "base_advanced", "prs", numbersOf(a.prs))
}

func (e *Engine) requeueChangedActive(ctx context.Context, a *activeBatch) {
	e.cleanupBatch(ctx, a)
	e.enqueueWithState("requeued after PR head changed", numbersOf(a.prs))
	e.batchLogger(a).Info("active batch requeued after PR head changed", "event", "batch_requeued", "reason", "head_changed", "prs", numbersOf(a.prs))
}

func (e *Engine) requeueStaleActives(ctx context.Context) {
	for _, a := range append([]*activeBatch(nil), e.active...) {
		if a.baseGen != e.baseGen {
			e.requeueStaleActive(ctx, a)
		}
	}
}

func (e *Engine) removeActive(a *activeBatch) {
	for i, candidate := range e.active {
		if candidate == a {
			e.active = append(e.active[:i], e.active[i+1:]...)
			return
		}
	}
}

// cleanupBatch retires the batch even when the forge protects its staging ref.
func (e *Engine) cleanupBatch(ctx context.Context, a *activeBatch) {
	ctx = e.currentWindow(ctx)
	e.removeActive(a)
	reader, _ := e.fc.(branchReader)
	if err := e.deleteUnprotectedStaging(ctx, reader, a.stagingBranch, a.stagingSHA); err != nil {
		e.batchLogger(a).Warn("staging cleanup failed", "event", "branch_cleanup_failed",
			"branch", a.stagingBranch, "error", logging.Error(err))
	}
}

func firstPR(prs []forge.PullRequest) int {
	if len(prs) == 0 {
		return 0
	}
	return prs[0].Number
}

func (e *Engine) observeQueue() {
	if e.durableLease && !e.leaseHeld {
		if c := e.cfg.Metrics; c != nil {
			c.ObserveQueueStatus(e.metricLabels(), nil, nil, time.Time{}, nil)
			c.ObserveQueueAge(e.metricLabels(), 0)
		}
		return
	}
	pending := make([][]int, 0, len(e.pending))
	for _, cand := range e.pending {
		pending = append(pending, append([]int(nil), cand...))
	}
	active := make([]metrics.ActiveBatchState, 0, len(e.active))
	for _, a := range e.active {
		active = append(active, metrics.ActiveBatchState{
			PRs:        numbersOf(a.prs),
			Phase:      a.phase,
			PhaseSince: a.phaseSince,
		})
	}
	cfg := &metrics.EffectiveConfig{
		ConfigSource: e.cfg.ConfigSource,
		Base:         e.cfg.Base,
		MergeStyle:   e.cfg.MergeStyle,
		MaxBatch:     e.cfg.MaxBatch,
		BatchLinger:  e.cfg.BatchLinger,
		BatchTarget:  e.cfg.BatchTarget,
		BisectFanout: e.cfg.BisectFanout,
	}
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.ObserveQueueStatus(e.metricLabels(), pending, active, e.lingerSince, cfg)
		e.cfg.Metrics.ObserveQueueAge(e.metricLabels(), e.oldestQueueAge())
	}
}

const queueCommentMarker = "<!-- shunt:queue-status -->"
const outcomeCommentMarker = "<!-- shunt:outcome -->"
const queueCommentFooter = "_shunt updates this sticky status comment. It may also post one separate durable outcome comment for a final, skipped, or recovery outcome._"

type queueCommentStatus struct {
	number        int
	position      int
	total         int
	state         string
	activeSummary string
}

func (e *Engine) syncQueueComments(ctx context.Context) error {
	if !e.cfg.QueueComments {
		return nil
	}
	statuses, err := e.queueCommentStatuses(ctx)
	if err != nil {
		return err
	}
	ctx = e.currentWindow(ctx)
	want := make(map[int]string, len(statuses))
	for _, status := range statuses {
		want[status.number] = e.queueCommentBody(status)
	}

	var firstErr error
	for num, body := range want {
		delete(e.terminalQueueComments, num)
		if e.queueComments[num] == body {
			continue
		}
		if err := e.fc.UpsertComment(ctx, e.cfg.Owner, e.cfg.Repo, num, queueCommentMarker, e.cfg.BotUser, body); err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("PR #%d: %w", num, err)
			}
			continue
		}
		e.queueComments[num] = body
	}
	for num := range e.queueComments {
		if _, ok := want[num]; ok {
			continue
		}
		body := e.queueCommentNotQueuedBody()
		if terminal, ok := e.terminalQueueComments[num]; ok {
			body = terminal
		}
		if e.queueComments[num] != body {
			if err := e.fc.UpsertComment(ctx, e.cfg.Owner, e.cfg.Repo, num, queueCommentMarker, e.cfg.BotUser, body); err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("PR #%d: %w", num, err)
				}
				continue
			}
		}
		delete(e.queueComments, num)
		delete(e.terminalQueueComments, num)
	}
	return firstErr
}

func (e *Engine) queueCommentStatuses(ctx context.Context) ([]queueCommentStatus, error) {
	states := map[int]string{}
	for _, cand := range e.pending {
		for _, num := range cand {
			states[num] = e.queuedState(num)
		}
	}
	activeSummary := e.activeSummary()
	for _, a := range e.active {
		state := "testing in active batch"
		if a.outcome != "" {
			state = "gate " + a.outcome + "; resolving"
			if a.releasedPR != 0 || !e.readyToResolve(a) {
				state = "gate " + a.outcome + "; waiting for earlier queue entry"
			}
		}
		for i, pr := range a.prs {
			prState := state
			if i == 0 && a.timeoutLogged {
				prState = "recovering from merge timeout"
			} else if pr.Number == a.releasedPR {
				prState = "released to forge; waiting for merge"
			} else if a.outcome == "" {
				if requeueState, ok := e.requeueStates[pr.Number]; ok {
					prState = requeueState + "; testing in active batch"
				}
			}
			states[pr.Number] = prState
		}
	}
	if len(states) == 0 {
		// A comment scan can invalidate an idle observation, never establish one.
		admissionEmpty := e.emptyScan
		ready, err := e.readyNumbers(ctx)
		e.emptyScan = admissionEmpty && err == nil && e.emptyScan
		if err != nil {
			return nil, err
		}
		for _, num := range ready {
			state := e.queuedState(num)
			if e.cfg.BatchLinger > 0 && !e.lingerSince.IsZero() {
				state += "; waiting for batch linger window"
			}
			states[num] = state
		}
	}
	nums := make([]int, 0, len(states))
	for num := range states {
		nums = append(nums, num)
	}
	sort.Ints(nums)
	out := make([]queueCommentStatus, 0, len(nums))
	for i, num := range nums {
		out = append(out, queueCommentStatus{
			number:        num,
			position:      i + 1,
			total:         len(nums),
			state:         states[num],
			activeSummary: activeSummary,
		})
	}
	return out, nil
}

func (e *Engine) queueCommentBody(status queueCommentStatus) string {
	var b strings.Builder
	fmt.Fprintln(&b, queueCommentMarker)
	fmt.Fprintln(&b, "**Merge queue status**")
	fmt.Fprintln(&b)
	fmt.Fprintf(&b, "- Repository: `%s/%s`\n", e.cfg.Owner, e.cfg.Repo)
	fmt.Fprintf(&b, "- Base: `%s`\n", e.cfg.Base)
	fmt.Fprintf(&b, "- Position: %d/%d\n", status.position, status.total)
	fmt.Fprintf(&b, "- State: %s\n", status.state)
	if status.activeSummary != "" {
		fmt.Fprintf(&b, "- Active batch: %s\n", status.activeSummary)
	} else {
		fmt.Fprintln(&b, "- Active batch: none")
	}
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, queueCommentFooter)
	return strings.TrimRight(b.String(), "\n")
}

func (e *Engine) queueCommentNotQueuedBody() string {
	var b strings.Builder
	fmt.Fprintln(&b, queueCommentMarker)
	fmt.Fprintln(&b, "**Merge queue status**")
	fmt.Fprintln(&b)
	fmt.Fprintf(&b, "- Repository: `%s/%s`\n", e.cfg.Owner, e.cfg.Repo)
	fmt.Fprintf(&b, "- Base: `%s`\n", e.cfg.Base)
	fmt.Fprintln(&b, "- State: not currently queued")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, queueCommentFooter)
	return strings.TrimRight(b.String(), "\n")
}

func (e *Engine) queueCommentTerminalBody(title, detail, debugURL string) string {
	var b strings.Builder
	fmt.Fprintln(&b, queueCommentMarker)
	fmt.Fprintln(&b, "**Merge queue status**")
	fmt.Fprintln(&b)
	fmt.Fprintf(&b, "- Repository: `%s/%s`\n", e.cfg.Owner, e.cfg.Repo)
	fmt.Fprintf(&b, "- Base: `%s`\n", e.cfg.Base)
	fmt.Fprintf(&b, "- State: %s\n", title)
	fmt.Fprintln(&b, "- Outcome: terminal")
	if detail != "" {
		fmt.Fprintf(&b, "- Detail: %s\n", detail)
	}
	if debugURL != "" {
		fmt.Fprintf(&b, "- Debug: [staging run/commit](%s)\n", debugURL)
	}
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, queueCommentFooter)
	return strings.TrimRight(b.String(), "\n")
}

func (e *Engine) notifyPR(ctx context.Context, num int, sha, statusState, title, detail, debugURL string, durableComment, terminal bool) {
	if statusState != "" && sha != "" {
		if err := e.setQueueStatus(ctx, sha, statusState, statusDescription(title), debugURL); err != nil {
			if !errors.Is(err, forge.ErrUnavailable) {
				e.logger.Warn("set source PR status failed", "event", "status_update_failed", "pr", num, "error", logging.Error(err))
			}
		}
	}
	body := terminalCommentBody(title, detail, debugURL)
	if e.cfg.QueueComments && terminal {
		sticky := e.queueCommentTerminalBody(title, detail, debugURL)
		if err := e.fc.UpsertComment(ctx, e.cfg.Owner, e.cfg.Repo, num, queueCommentMarker, e.cfg.BotUser, sticky); err != nil {
			if !errors.Is(err, forge.ErrUnavailable) {
				e.logger.Warn("update sticky PR comment failed", "event", "queue_comment_failed", "pr", num, "error", logging.Error(err))
			}
		} else {
			e.queueComments[num] = sticky
			e.terminalQueueComments[num] = sticky
		}
	} else if !terminal {
		delete(e.terminalQueueComments, num)
	}
	if durableComment {
		if err := e.fc.UpsertComment(ctx, e.cfg.Owner, e.cfg.Repo, num, outcomeCommentMarker, e.cfg.BotUser, body); err != nil {
			if !errors.Is(err, forge.ErrUnavailable) {
				e.logger.Warn("update durable PR comment failed", "event", "outcome_comment_failed", "pr", num, "error", logging.Error(err))
			}
		}
	}
}

func (e *Engine) acknowledgeQueued(ctx context.Context, nums []int) {
	if !e.cfg.QueueComments {
		return
	}
	for i, num := range nums {
		body := e.queueCommentBody(queueCommentStatus{
			number:   num,
			position: i + 1,
			total:    len(nums),
			state:    "queued; acknowledged by shunt; waiting for batch linger window",
		})
		if e.queueComments[num] == body {
			continue
		}
		if err := e.fc.UpsertComment(ctx, e.cfg.Owner, e.cfg.Repo, num, queueCommentMarker, e.cfg.BotUser, body); err != nil {
			if !errors.Is(err, forge.ErrUnavailable) {
				e.logger.Warn("queue acknowledgement failed", "event", "queue_ack_failed", "pr", num, "error", logging.Error(err))
			}
			continue
		}
		e.queueComments[num] = body
	}
}

func (e *Engine) queuedState(num int) string {
	if state, ok := e.requeueStates[num]; ok {
		return state
	}
	return "queued; acknowledged by shunt"
}

func terminalCommentBody(title, detail, debugURL string) string {
	var b strings.Builder
	fmt.Fprintln(&b, outcomeCommentMarker)
	fmt.Fprintf(&b, "**%s**\n", title)
	if detail != "" {
		fmt.Fprintf(&b, "\n%s\n", detail)
	}
	if debugURL != "" {
		fmt.Fprintf(&b, "\nDebug: [staging run/commit](%s)\n", debugURL)
	}
	return strings.TrimRight(b.String(), "\n")
}

func statusDescription(title string) string {
	switch title {
	case "Bounced from merge queue":
		return "merge queue: PR rejected"
	case "Skipped by merge queue":
		return "merge queue: PR skipped; re-queued if still eligible"
	case "Merge did not complete":
		return "merge queue: merge did not complete"
	default:
		return "merge queue: " + strings.ToLower(title)
	}
}

func (e *Engine) activeSummary() string {
	if len(e.active) == 0 {
		return ""
	}
	parts := make([]string, 0, len(e.active))
	for _, a := range e.active {
		state := "running"
		if a.outcome != "" {
			state = a.outcome
		}
		parts = append(parts, fmt.Sprintf("%s on `%s` (`%s`, %s)", formatPRNums(numbersOf(a.prs)), a.stagingBranch, short(a.stagingSHA), state))
	}
	return strings.Join(parts, "; ")
}

func (e *Engine) metricLabels() metrics.Labels {
	return metrics.Labels{Owner: e.cfg.Owner, Repo: e.cfg.Repo, Base: e.cfg.Base}
}

func (e *Engine) markQueued(nums ...int) {
	if e.queueFirstSeen == nil {
		e.queueFirstSeen = map[int]time.Time{}
	}
	now := e.now()
	for _, n := range nums {
		if _, ok := e.queueFirstSeen[n]; !ok {
			e.queueFirstSeen[n] = now
			e.logger.Info("PR added to merge queue", "event", "pr_queued", "pr", n)
		}
	}
}

func (e *Engine) observeReady(nums []int) {
	ready := make(map[int]bool, len(nums))
	for _, n := range nums {
		ready[n] = true
	}
	for n := range e.queueFirstSeen {
		if !ready[n] {
			e.observeQueueExit(n, "dropped")
		}
	}
	e.markQueued(nums...)
}

func (e *Engine) observeQueueExit(num int, outcome string) {
	delete(e.requeueStates, num)
	if e.queueFirstSeen == nil {
		return
	}
	seen, ok := e.queueFirstSeen[num]
	if !ok {
		return
	}
	age := e.now().Sub(seen)
	if age < 0 {
		age = 0
	}
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.ObserveTimeInQueue(e.metricLabels(), outcome, age)
	}
	delete(e.queueFirstSeen, num)
}

func (e *Engine) oldestQueueAge() time.Duration {
	now := e.now()
	var oldest time.Duration
	for _, seen := range e.queueFirstSeen {
		age := now.Sub(seen)
		if age > oldest {
			oldest = age
		}
	}
	if oldest < 0 {
		return 0
	}
	return oldest
}

func (e *Engine) commitURL(sha string) string {
	canonical, _ := e.commitURLs(sha)
	return canonical
}

// Older releases kept the configured trailing slash. Accept only the two
// exact links for this staging commit, without normalizing a forge response.
func (e *Engine) matchesCommitURL(target, sha string) bool {
	canonical, legacy := e.commitURLs(sha)
	return target == canonical || target == legacy
}

func (e *Engine) commitURLs(sha string) (canonical, legacy string) {
	base := e.cfg.PublicURL
	if base == "" {
		base = e.cfg.InstanceURL
	}
	path := fmt.Sprintf("/%s/%s/commit/%s", e.cfg.Owner, e.cfg.Repo, sha)
	return strings.TrimRight(base, "/") + path, base + path
}

// Rewrite forge run links without changing links to external CI providers.
func (e *Engine) publicRunURL(link, sha string) string {
	public := strings.TrimRight(e.cfg.PublicURL, "/")
	instance := strings.TrimRight(e.cfg.InstanceURL, "/")
	run, err := url.Parse(link)
	if err != nil || run.User != nil {
		return e.commitURL(sha)
	}
	// Embedded clients without a forge URL can use relative run links.
	if instance == "" && public == "" && !run.IsAbs() && run.Host == "" {
		return link
	}
	if run.Hostname() == "" || (run.Scheme != "https" && run.Scheme != "http") {
		return e.commitURL(sha)
	}
	if public == "" || public == instance {
		return link
	}
	base, err := url.Parse(instance)
	if err != nil || base.Hostname() == "" {
		return e.commitURL(sha)
	}
	if !strings.EqualFold(strings.TrimSuffix(run.Hostname(), "."), strings.TrimSuffix(base.Hostname(), ".")) {
		return link
	}
	// The public base can add a path prefix on the same host.
	if strings.HasPrefix(link, public+"/") && (!strings.HasPrefix(instance, public+"/") || !strings.HasPrefix(link, instance+"/")) {
		return link
	}
	path, ok := strings.CutPrefix(run.RequestURI(), strings.TrimRight(base.EscapedPath(), "/")+"/")
	if !ok || !strings.EqualFold(run.Host, base.Host) {
		return e.commitURL(sha)
	}
	if run.Fragment != "" {
		path += "#" + run.EscapedFragment()
	}
	return public + "/" + path
}

func (e *Engine) debugURL(ctx context.Context, a *activeBatch) string {
	targetURL, err := e.fc.RunTargetURL(e.currentWindow(ctx), e.cfg.Owner, e.cfg.Repo, a.stagingSHA, a.stagingBranch)
	if err != nil {
		if !errors.Is(err, forge.ErrUnavailable) {
			e.batchLogger(a).Warn("run target lookup failed", "event", "run_target_lookup_failed", "sha", short(a.stagingSHA), "error", logging.Error(err))
		}
	}
	if targetURL != "" {
		return targetURL
	}
	return e.commitURL(a.stagingSHA)
}

func numbersOf(prs []forge.PullRequest) []int {
	out := make([]int, len(prs))
	for i, p := range prs {
		out[i] = p.Number
	}
	return out
}

func removeNum(nums []int, n int) []int {
	var out []int
	for _, x := range nums {
		if x != n {
			out = append(out, x)
		}
	}
	return out
}

func formatPRNums(nums []int) string {
	parts := make([]string, len(nums))
	for i, n := range nums {
		parts[i] = fmt.Sprintf("#%d", n)
	}
	return strings.Join(parts, ", ")
}

func indexOfNum(nums []int, n int) int {
	for i, x := range nums {
		if x == n {
			return i
		}
	}
	return -1
}

func short(s string) string {
	if len(s) > 10 {
		return s[:10]
	}
	return s
}
