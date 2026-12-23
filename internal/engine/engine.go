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
	"sort"
	"strings"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/hold"
	"github.com/rbtr/shunt/internal/metrics"
)

type Config struct {
	RejectBouncedHeads bool
	GateTimeout        time.Duration
	Reports            *Reports
	Holds              *hold.Store
	StaleWorkflows     string
	Dependencies       bool

	QueueLabels *QueueLabels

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

type activeBatch struct {
	traceID       string
	retryBranch   string // wait for this attempt to stop before retrying
	gateRetries   int
	partial       bool // the staging gate includes PRs that have already landed
	prs           []forge.PullRequest
	stagingBranch string
	stagingSHA    string
	testedBase    string
	mergedTip     string
	debugURL      string
	cleanupID     string
	baseGen       int
	outcome       string
	testRuntime   time.Duration
	releasedPR    int
	releasedAt    time.Time
	phase         string    // "waiting_gate", "waiting_merge", or "bisecting"
	phaseSince    time.Time // when the current phase started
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
	BuildStaging(ctx context.Context, base, stagingBranch string, refs []gitops.MergedRef) (sha string, conflictPR int, err error)
}

type Engine struct {
	history journal

	deferredConflict int

	orphanChecks  map[string]time.Time
	capacityDirty bool

	holds      hold.State
	readyHeads map[int]string

	labels  *labelQueue
	cfg     Config
	fc      ForgeAPI
	st      Stager
	logger  *slog.Logger
	pending [][]int // work queue of candidate batches (PR numbers, in order)
	active  []*activeBatch
	retired []retiredStage
	now     func() time.Time

	recovering     []checkpoint.ActiveBatchSnapshot
	lingerSince    time.Time
	queueFirstSeen map[int]time.Time
	waitSince      map[int]time.Time
	baseGen        int
	stagingSeq     int

	// bisectOrigins tracks the first PR number of each pending candidate that was
	// produced by bisection. Checked in startNext to set phase = "bisecting".
	bisectOrigins map[int]bool

	commentScan           *commentScan
	queueComments         map[int]string
	terminalQueueComments map[int]string
	requeueStates         map[int]string
	// mergeStrikes counts consecutive native-merge failures per PR head SHA
	// so a never-mergeable PR is bounced instead of re-queued indefinitely.
	mergeStrikes     map[string]int
	checkpointLoaded bool
	checkpointExists bool
	leaseUntil       time.Time
	durableLease     bool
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
		labels:                newLabelQueue(cfg.QueueLabels, fc),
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
	if e.durableLease {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.cfg.LeaseTTL/2)
		defer cancel()
	}
	if err := e.reconcileContextErr(ctx); err != nil {
		return err
	}
	held, err := e.acquireLease(ctx)
	if err != nil {
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.IncReconcileError(e.metricLabels())
		}
		e.observeQueue()
		return err
	}
	if !held {
		return nil
	}
	if store, ok := e.cfg.Lease.(interface {
		LeaseContext(context.Context, checkpoint.QueueKey) context.Context
	}); ok {
		ctx = store.LeaseContext(ctx, e.queueKey())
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
	if err := e.loadCheckpoint(ctx); err != nil {
		e.logger.Error("checkpoint load failed", "event", "checkpoint_failed", "operation", "load")
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.IncReconcileError(e.metricLabels())
		}
		e.observeQueue()
		return err
	}
	if err := e.reconcileContextErr(ctx); err != nil {
		return err
	}
	if s := e.cfg.Holds; s != nil {
		if s.Dispatch != nil {
			if err := s.Dispatch(ctx, e.holdQueue(), e.publishBatches); err != nil {
				return err
			}
		}
		if err := e.refreshHolds(ctx); err != nil {
			return err
		}
		defer e.publishBatches()
		if s.MaxTests > 0 {
			if err := e.recoverSlots(ctx); err != nil {
				return err
			}
		}
	}
	if e.labels != nil {
		defer e.syncLabels()
	}
	if e.cfg.QueueComments {
		defer func() { e.commentScan = nil }()
	}
	// Keep the original checkpoint until every interrupted stage is idle.
	for len(e.recovering) > 0 {
		a := e.recovering[0]
		if busy, err := e.stageBusy(ctx, a.StagingBranch, a.StagingSHA); busy || err != nil {
			return err
		}
		e.recovering = e.recovering[1:]
	}
	e.retireOne(ctx)
	resolved, err := e.checkActive(ctx)
	if err == nil && !resolved {
		e.freeSlotForEarlierPending(ctx)
		for len(e.active) < e.activeLimit() {
			var started bool
			started, err = e.startNext(ctx)
			if err != nil || !started {
				break
			}
		}
	}
	if err := e.reconcileContextErr(ctx); err != nil {
		return err
	}
	if e.capacityDirty && err == nil {
		_, err = e.capacity(ctx, "", nil, nil)
	}
	e.trimHistory()
	if checkpointErr := e.saveCheckpoint(ctx); checkpointErr != nil {
		e.logger.Error("checkpoint save failed", "event", "checkpoint_failed", "operation", "save")
		if err != nil {
			err = fmt.Errorf("%v; checkpoint: %w", err, checkpointErr)
		} else {
			err = checkpointErr
		}
	} else if s := e.cfg.Holds; s != nil && s.MaxTests == 0 && len(e.holds.Resolved) != 0 {
		// A failed checkpoint must retain the same recovery evidence for the next leader.
		live := make(map[string]bool)
		for _, a := range e.active {
			live[a.stagingBranch] = true
		}
		if o := e.holds.Outage; o != nil && o.Probe != "" {
			live[o.Probe] = true
		}
		batches, _ := s.Batches(e.holdQueue())
		for branch := range batches {
			live[branch] = true
		}
		_, pruneErr := s.WithContext(ctx).Capacity(e.holdQueue(), "", "", live, e.now())
		err = errors.Join(err, pruneErr)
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
	e.publishReport()
	if commentErr := e.syncQueueComments(ctx); commentErr != nil {
		if !errors.Is(commentErr, forge.ErrUnavailable) {
			e.logger.Error("queue status comment sync failed", "error", commentErr)
		}
	}
	e.observeQueue()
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
	start := e.now()
	held, err := e.cfg.Lease.AcquireLease(ctx, e.queueKey(), e.cfg.LeaseHolderID, e.cfg.LeaseTTL)
	if err != nil || !held {
		if s := e.cfg.Holds; s != nil {
			if err == nil && s.Shared() {
				// A managed standby can forward commands without serving owner data.
				s.Publish(e.holdQueue(), nil)
			} else {
				s.Unpublish(e.holdQueue())
			}
		}
		e.StopLabels()
		e.cfg.Reports.Forget(e.metricLabels())
		e.leaseUntil = time.Time{}
		return held, err
	}
	// A different owner may have run between two successful acquisitions.
	if e.durableLease && !e.now().Before(e.leaseUntil) {
		e.resetVolatileQueueState()
	}
	e.leaseUntil = start.Add(e.cfg.LeaseTTL)
	return true, nil
}

func (e *Engine) resetVolatileQueueState() {
	if s := e.cfg.Holds; s != nil {
		s.Unpublish(e.holdQueue())
	}
	e.StopLabels()
	e.labels = newLabelQueue(e.cfg.QueueLabels, e.fc)
	e.history = journal{}
	e.pending = nil
	e.active = nil
	e.deferredConflict = 0
	e.orphanChecks = nil
	e.readyHeads = nil
	e.retired = nil
	e.recovering = nil
	e.lingerSince = time.Time{}
	e.queueFirstSeen = map[int]time.Time{}
	e.waitSince = nil
	e.bisectOrigins = map[int]bool{}
	e.baseGen = 0
	e.stagingSeq = 0
	e.queueComments = map[int]string{}
	e.terminalQueueComments = map[int]string{}
	e.requeueStates = map[int]string{}
	e.mergeStrikes = map[string]int{}
	e.checkpointLoaded = false
	e.checkpointExists = false
}

// Forge statuses belong to a commit, not a PR. When holds are enabled,
// only release a head owned by one open PR across all target branches.
func openHeads(ctx context.Context, fc ForgeAPI, owner, repo, base string, guard bool) ([]forge.PullRequest, map[string]int, error) {
	if !guard {
		prs, err := fc.ListOpenPRs(ctx, owner, repo, base)
		return prs, nil, err
	}
	prs, err := fc.ListOpenPRs(ctx, owner, repo, "")
	if err != nil {
		return nil, nil, err
	}
	heads := make(map[string]int, len(prs))
	local := prs[:0]
	for _, p := range prs {
		if _, found := heads[p.Head.Sha]; found || p.Base.Ref != base || p.Merged || p.State != "open" {
			heads[p.Head.Sha] = 0
		} else {
			heads[p.Head.Sha] = p.Number
		}
		if p.Base.Ref == base {
			local = append(local, p)
		}
	}
	return local, heads, nil
}

// readyNumbers lists open PRs targeting base that currently have auto-merge
// scheduled, ordered FIFO, capped to MaxBatch.
// The second result reports whether admission consumed a valid run-now request.
func (e *Engine) readyNumbers(ctx context.Context, track bool) ([]int, bool, error) {
	var heads map[int]string
	if track && (e.cfg.Holds != nil || e.labels != nil && len(e.cfg.QueueLabels.Queued)+len(e.cfg.QueueLabels.Testing) > 0) {
		heads = make(map[int]string)
		ctx = forge.WithAdmission(ctx)
	}
	prs, owners, err := openHeads(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, e.cfg.Base, e.cfg.Holds != nil)
	if err != nil {
		return nil, false, err
	}
	// Fetch the base-branch protection rule once per admission pass. If the
	// rule requires approvals or blocks on reviews, a PR that cannot satisfy
	// it (approval-blocked, changes-requested) must not enter the queue at
	// all — it would otherwise waste a full staging/CI run before the
	// native-merge timeout bounce catches it.
	protection, err := e.fc.ProtectedBranch(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
	if err != nil {
		return nil, false, err
	}
	gate := admissionGate{protection: protection, statusCtx: e.cfg.StatusCtx, rejectBouncedHeads: e.cfg.RejectBouncedHeads, logger: e.logger}
	var nums []int
	remaining := make(map[string]int)
	for _, p := range prs {
		if p.Head.Sha == "" || p.Base.Ref != e.cfg.Base || owners != nil && owners[p.Head.Sha] != p.Number {
			continue
		}
		if strikes := e.mergeStrikes[p.Head.Sha]; strikes > 0 {
			remaining[p.Head.Sha] = strikes
		}
		if e.holds.Match(p.Number, p.Head.Sha).Held || cancelling(e.holds, p.Number, p.Head.Sha) {
			continue
		}
		// Quick check: if the PR is not scheduled, it was likely a bounced
		// or cancelled PR — skip without the admission gate.
		state, err := schedule(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, e.cfg.Base, p.Number)
		if err != nil {
			return nil, false, err
		}
		if !state.ForHead(p.Head.Sha) {
			e.logger.Debug("PR not eligible for merge queue", "event", "pr_skipped", "pr", p.Number, "head_sha", p.Head.Sha, "reason", "not scheduled")
			e.observeQueueExit(p.Number, "ineligible")
			continue
		}
		// Admission gate: ask Forgejo to accept the PR into the merge queue.
		// For PRs already scheduled, Forgejo returns 409 (already scheduled) → eligible.
		// For new PRs, Forgejo validates merge requirements (e.g. approvals) and
		// returns 422 if the PR doesn't meet them.
		result, err := e.fc.ScheduleAutomerge(ctx, e.cfg.Owner, e.cfg.Repo, p.Number, e.cfg.MergeStyle, p.Head.Sha)
		if err != nil {
			e.logger.Warn("PR admission failed", "event", "pr_blocked", "pr", p.Number, "head_sha", p.Head.Sha, "reason", "schedule lookup failed")
			e.observeQueueExit(p.Number, "ineligible")
			continue
		}
		if !result.Eligible {
			e.logger.Info("PR rejected by forge for merge queue", "event", "pr_blocked", "pr", p.Number, "head_sha", p.Head.Sha, "reason", "forge rejected schedule")
			e.observeQueueExit(p.Number, "ineligible")
			continue
		}
		// For an already-scheduled PR the 409 path skips Forgejo's 422
		// requirement validation, so re-check branch protection ourselves:
		// a PR blocked by a required status or review policy would never merge
		// and must not consume a staging/CI run.
		if blocked, reason, err := gate.blocks(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, p.Number, p.Head.Sha); err != nil {
			return nil, false, err
		} else if blocked {
			gate.logBlock(p, reason, "admission")
			e.observeQueueExit(p.Number, "ineligible")
			continue
		}
		ok, err := e.queueEligibility(ctx, p)
		if err != nil {
			return nil, false, err
		}
		if ok {
			nums = append(nums, p.Number)
			if heads != nil {
				heads[p.Number] = p.Head.Sha
			}
		}
	}
	if len(e.active) == 0 && len(e.pending) == 0 {
		e.mergeStrikes = remaining
	}
	sort.Ints(nums)
	if track {
		e.observeReady(nums, prs)
	}
	var run bool
	if track && e.cfg.Holds != nil {
		e.readyHeads = heads
		// A newly eligible lower PR must not displace an observed window member.
		nums, run, err = e.runNow(ctx, nums)
		if err != nil {
			return nil, false, err
		}
	}
	nums = limitBatch(nums, e.cfg.MaxBatch)
	if heads != nil && e.labels != nil && len(e.cfg.QueueLabels.Queued)+len(e.cfg.QueueLabels.Testing) > 0 {
		e.labels.admitted(heads, prs, e.now())
	}
	return nums, run, nil
}

func limitBatch(nums []int, limit int) []int {
	if limit > 0 && len(nums) > limit {
		return nums[:limit]
	}
	return nums
}

const rejectedHead = "head previously rejected"

// admissionGate replicates the branch-protection status and review policy
// that Forgejo's merge gate applies, so shunt can refuse to queue a PR that
// can never merge. shunt's own status is excluded because it is only written
// after the staged batch passes.
type admissionGate struct {
	rejectBouncedHeads bool
	logger             *slog.Logger
	check, status      string

	protection forge.BranchProtection
	statusCtx  string
}

func (g *admissionGate) rejected(ctx context.Context, fc ForgeAPI, owner, repo, sha string) (bool, error) {
	if !g.rejectBouncedHeads {
		return false, nil
	}
	status, ok, err := fc.LatestCommitStatus(ctx, owner, repo, sha, g.statusCtx)
	return ok && (status.Status == "failure" || status.Status == "error") && status.Description == statusDescription("Bounced from merge queue"), err
}

// blocks reports whether the PR is barred from the queue by base-branch
// protection. Required statuses other than shunt's own must be successful.
// Review semantics mirror HasEnoughApprovals, MergeBlockedByRejectedReview,
// and MergeBlockedByOfficialReviewRequests.
func (g *admissionGate) blocks(ctx context.Context, fc ForgeAPI, owner, repo string, num int, sha string) (bool, string, error) {
	g.check, g.status = "", ""
	if sha == "" {
		return true, "missing head SHA", nil
	}
	if rejected, err := g.rejected(ctx, fc, owner, repo, sha); err != nil {
		return false, "", err
	} else if rejected {
		return true, rejectedHead, nil
	}
	p := g.protection
	if p.EnableStatusCheck {
		for _, context := range p.StatusCheckContexts {
			if context == g.statusCtx {
				continue
			}
			status, ok, err := fc.LatestCommitStatus(ctx, owner, repo, sha, context)
			if err != nil {
				return false, "", err
			}
			if !ok || status.Status != "success" {
				g.check, g.status = context, status.Status
				if !ok {
					g.status = "missing"
				} else if g.status == "" {
					g.status = "unknown"
				}
				return true, fmt.Sprintf("required status check %q is not successful", context), nil
			}
			if g.logger != nil {
				g.logger.Debug("required check passed", "event", "required_check", "pr", num, "head_sha", sha, "check", context, "status", "success")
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

func (g *admissionGate) logBlock(pr forge.PullRequest, reason, phase string) {
	g.logger.Info("PR blocked from merge queue", "event", "pr_blocked", "pr", pr.Number, "head_sha", pr.Head.Sha,
		"phase", phase, "reason", reason, "check", g.check, "status", g.status)
}

// resolve drops PRs from a candidate that are no longer open or no longer have
// auto-merge scheduled (e.g. merged in a prior sub-batch, or bounced).
func (e *Engine) resolve(ctx context.Context, nums []int) ([]forge.PullRequest, error) {
	protection, err := e.fc.ProtectedBranch(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
	if err != nil {
		return nil, err
	}
	gate := admissionGate{protection: protection, statusCtx: e.cfg.StatusCtx, rejectBouncedHeads: e.cfg.RejectBouncedHeads, logger: e.logger}
	var out []forge.PullRequest
	for _, n := range nums {
		pr, err := e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, n)
		if err != nil {
			return nil, err
		}
		if cancelling(e.holds, n, pr.Head.Sha) {
			continue
		}
		if sha := e.readyHeads[n]; sha != pr.Head.Sha && (sha != "" || e.holds.Drain != nil) {
			continue
		}
		if e.holds.Match(n, pr.Head.Sha).Held || pr.State != "open" || pr.Merged || pr.Base.Ref != e.cfg.Base {
			e.observeQueueExit(n, "dropped")
			continue
		}
		ok, err := e.queueEligibility(ctx, pr)
		if err != nil {
			return nil, err
		}
		if ok {
			blocked, reason, err := gate.blocks(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, n, pr.Head.Sha)
			if err != nil {
				return nil, err
			}
			if blocked {
				gate.logBlock(pr, reason, "staging")
			}
			ok = !blocked
		}
		if ok {
			out = append(out, pr)
		} else {
			e.observeQueueExit(n, "dropped")
		}
	}
	return out, nil
}

func (e *Engine) queueEligibility(ctx context.Context, pr forge.PullRequest) (bool, error) {
	state, err := schedule(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, e.cfg.Base, pr.Number)
	if err != nil {
		return false, err
	}
	if !state.ForHead(pr.Head.Sha) {
		return false, nil
	}
	if e.cfg.Dependencies {
		why, err := dependencyBlocker(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, pr)
		return why == "", err
	}
	return true, nil
}

func (e *Engine) startNext(ctx context.Context) (bool, error) {
	admitting := len(e.pending) == 0
	if admitting {
		if len(e.active) > 0 || e.holds.Drain != nil {
			return false, nil
		}
		ready, run, err := e.readyNumbers(ctx, true)
		if e.cfg.QueueComments {
			e.commentScan = &commentScan{ready, err}
		}
		if err != nil {
			return false, err
		}
		linger := len(ready) > 0 && !run && e.linger(ready)
		if s := e.cfg.Holds; s != nil {
			var window map[int]string
			if linger {
				window = e.readyHeads
			}
			s.SetWindow(e.holdQueue(), window)
		}
		if len(ready) == 0 {
			e.lingerSince = time.Time{}
			return false, nil
		}
		if linger {
			e.acknowledgeQueued(ctx, ready)
			return false, nil
		}
		e.commentScan = nil
		e.enqueue(ready)
		if !e.lingerSince.IsZero() {
			if e.cfg.Metrics != nil {
				e.cfg.Metrics.ObserveLingerDuration(e.metricLabels(), e.now().Sub(e.lingerSince))
			}
		}
		e.lingerSince = time.Time{}
	}
	cand := e.pending[0]
	if cand[0] == e.deferredConflict {
		if !e.atFront(cand[0]) {
			return false, nil
		}
		e.deferredConflict = 0
	}
	// Drain cannot readmit heads discarded while a cancellation is pending.
	if e.holds.Drain != nil {
		for _, n := range cand {
			if sha := e.readyHeads[n]; sha != "" && cancelling(e.holds, n, sha) {
				return false, nil
			}
		}
	}
	prs, err := e.resolve(ctx, cand)
	if err != nil {
		return false, err
	}
	if len(prs) == 0 {
		if len(e.history.Pending) > 0 {
			// Let trimHistory discard the origin even on an otherwise idle poll.
			e.history.dirty = true
		}
		e.pending = e.pending[1:]
		return false, nil
	}

	refs := stagingRefs(prs)
	if blocked, err := e.heldInput(ctx, refs, admitting); blocked || err != nil {
		if admitting && blocked {
			e.pending = nil
		}
		return false, err
	}
	if admitting && e.cfg.Holds != nil {
		// A drain may arrive during the push, before the end-of-tick save.
		e.pending[0] = numbersOf(prs)
		if err := e.saveCheckpoint(ctx); err != nil {
			e.pending = nil
			return false, err
		}
	}
	var testedBase string
	ctx, err = e.stageContext(ctx, &testedBase)
	if err != nil {
		return false, err
	}
	stagingBranch := e.stagingBranch()
	if ok, err := e.reserveProbe(ctx, stagingBranch, refs, nil); !ok || err != nil {
		return false, err
	}
	sha, conflictPR, err, id := e.buildAttempt(ctx, stagingBranch, refs, e.history.Pending[cand[0]], nil)
	delete(e.history.Pending, cand[0])
	if err != nil {
		if conflictPR > 0 || errors.Is(err, gitops.ErrBeforePush) {
			if releaseErr := e.releaseUnused(ctx, stagingBranch); releaseErr != nil || conflictPR == 0 {
				e.history.plan(id, "staging_retry", 0, cand)
				return false, errors.Join(err, releaseErr)
			}
			// An earlier merge can resolve this speculative conflict.
			if conflictPR == prs[0].Number && !e.atFront(cand[0]) {
				e.deferredConflict = cand[0]
				e.history.plan(id, "staging_retry", 0, cand)
				return false, nil
			}
			e.pending = e.pending[1:]
			if e.cfg.Metrics != nil {
				e.cfg.Metrics.IncStagingConflict(e.metricLabels())
			}
			return false, e.handleStagingConflict(ctx, prs, conflictPR, id, testedBase)
		}
		// The remote may have accepted the push before the response was lost.
		if e.orphanChecks != nil {
			e.orphanChecks[stagingBranch] = e.now()
		}
		e.history.plan(id, "staging_retry", 0, cand)
		return false, err
	}
	e.pending = e.pending[1:]
	phase := "waiting_gate"
	if e.bisectOrigins[cand[0]] {
		phase = "bisecting"
		delete(e.bisectOrigins, cand[0])
	}
	a := &activeBatch{
		traceID:       id,
		prs:           prs,
		stagingBranch: stagingBranch,
		stagingSHA:    sha,
		testedBase:    testedBase,
		baseGen:       e.baseGen,
		phase:         phase,
		phaseSince:    e.now(),
	}
	e.active = append(e.active, a)
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.IncBatchesStarted(e.metricLabels())
		for _, pr := range prs {
			if at, ok := e.waitSince[pr.Number]; ok {
				e.cfg.Metrics.ObserveCost(e.metricLabels(), "queue", e.now().Sub(at))
				delete(e.waitSince, pr.Number)
			}
		}
	}
	e.batchLogger(a).Info("testing batch", "event", "staged", "prs", numbersOf(prs), "stagingBranch", a.stagingBranch, "sha", short(sha))
	return true, nil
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
		e.logger.Info("batch linger started", "event", "linger_started", "linger", e.cfg.BatchLinger, "target", e.cfg.BatchTarget, "ready", ready)
		return true
	}
	return now.Sub(e.lingerSince) < e.cfg.BatchLinger
}

func (e *Engine) batchLogger(a *activeBatch) *slog.Logger {
	return e.logger.With("staging_branch", a.stagingBranch, "staging_sha", a.stagingSHA)
}

func stagingRefs(prs []forge.PullRequest) []gitops.MergedRef {
	refs := make([]gitops.MergedRef, len(prs))
	for i, p := range prs {
		refs[i] = gitops.MergedRef{PR: p.Number, HeadSHA: p.Head.Sha, Ref: fmt.Sprintf("refs/pull/%d/head", p.Number)}
	}
	return refs
}

// Keep the current attempt until its replacement exists. A missing result
// cannot reject a PR or justify splitting a batch.
func (e *Engine) retryGate(ctx context.Context, a *activeBatch) error {
	prs, err := e.resolve(ctx, numbersOf(a.prs))
	if err != nil {
		return err
	}
	if len(prs) != len(a.prs) {
		e.requeueChangedActive(ctx, a)
		return nil
	}
	for i, pr := range prs {
		if pr.Head.Sha != a.prs[i].Head.Sha {
			e.requeueChangedActive(ctx, a)
			return nil
		}
	}
	if blocked, err := e.heldInput(ctx, stagingRefs(prs), false); blocked || err != nil {
		return err
	}
	var testedBase string
	ctx, err = e.stageContext(ctx, &testedBase)
	if err != nil {
		return err
	}
	branch := e.stagingBranch()
	if ok, err := e.reserveProbe(ctx, branch, stagingRefs(prs), a); !ok || err != nil {
		return err
	}
	sha, conflict, err, id := e.buildAttempt(ctx, branch, stagingRefs(prs), origin{From: a.traceID, Reason: "gate_timeout"}, a)
	if err != nil {
		if conflict > 0 || errors.Is(err, gitops.ErrBeforePush) {
			if releaseErr := e.releaseUnused(ctx, branch); releaseErr != nil || conflict == 0 {
				return errors.Join(err, releaseErr)
			}
			e.cleanupBatch(ctx, a)
			return e.handleStagingConflict(ctx, prs, conflict, id, testedBase)
		}
		if e.orphanChecks != nil {
			e.orphanChecks[branch] = e.now()
		} else {
			a.retryBranch = branch
		}
		return err
	}
	e.history.finish(a.traceID, "superseded", e.now())
	a.traceID = id
	old := retiredStage{Branch: a.stagingBranch, SHA: a.stagingSHA}
	now := e.now()
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.ObserveCost(e.metricLabels(), "retired", now.Sub(a.phaseSince))
	}
	a.stagingBranch, a.stagingSHA, a.phaseSince = branch, sha, now
	a.testedBase, a.mergedTip = testedBase, ""
	a.gateRetries++
	a.partial = false
	e.batchLogger(a).Warn("retrying stalled gate", "event", "gate_retry", "branch", branch, "retry", a.gateRetries)
	e.retireStage(ctx, old)
	return nil
}

func (e *Engine) requeueInfrastructure(ctx context.Context, a *activeBatch) {
	a.outcome = "infrastructure_error"
	e.cleanupBatch(ctx, a)
	e.history.plan(a.traceID, "infrastructure_retry", 0, numbersOf(a.prs))
	e.enqueue(numbersOf(a.prs))
}

func (e *Engine) checkActive(ctx context.Context) (bool, error) {
	var stalled *activeBatch
	for _, a := range e.active {
		if a.retryBranch != "" {
			sha := ""
			if a.retryBranch == a.stagingBranch {
				sha = a.stagingSHA
			}
			if busy, err := e.stageBusy(ctx, a.retryBranch, sha); busy || err != nil {
				if err != nil {
					e.batchLogger(a).Warn("waiting for retry evidence", "branch", a.retryBranch)
				}
				continue
			}
			if a.retryBranch == a.stagingBranch {
				e.requeueInfrastructure(ctx, a)
				return true, nil
			}
			a.retryBranch = ""
			if a.baseGen != e.baseGen {
				e.requeueStaleActive(ctx, a)
				return true, nil
			}
		}
		decision := e.heldBatch(a)
		if decision.Cancel && e.cfg.StaleWorkflows != "" && a.releasedPR == 0 && a.outcome == "" {
			if err := e.cancelUnused(ctx, a); errors.Is(err, forge.ErrIneligibleRun) {
				// An empty Actions page does not prove the staging run stopped.
				continue
			} else if err != nil {
				return false, err
			}
			e.requeueChangedActive(ctx, a)
			return true, nil
		}
		cached := a.outcome != ""
		if a.outcome == "" {
			changed, err := e.requeueActiveIfHeadChanged(ctx, a)
			if err != nil {
				return false, err
			}
			if changed {
				return false, nil
			}
			var runtime time.Duration
			runCtx := ctx
			if e.cfg.Metrics != nil {
				runCtx = forge.WithRunTime(ctx, &runtime)
			}
			status, err := e.runStatus(runCtx, a)
			if err != nil {
				return false, err
			}
			// A gate can resolve before all workflows stop. Reuse the recovery
			// path for remaining runs even when the batch leaves the queue.
			if e.orphanChecks != nil {
				switch status {
				case "success", "failure", "error", "cancelled", "infrastructure_error":
					if busy, err := e.stageBusy(ctx, a.stagingBranch, a.stagingSHA); busy || err != nil {
						e.orphanChecks[a.stagingBranch] = e.now()
					}
				}
			}
			if s := e.cfg.Holds; s != nil && s.InfraThreshold > 0 && (status == "infrastructure_error" || status == "success" && e.holds.Outage != nil) {
				if _, err := s.WithContext(ctx).GroupBudget(e.holdQueue(), e.gatePolicy(), a.stagingBranch, groupID(stagingRefs(a.prs)), status, e.now()); err != nil {
					return false, err
				}
				if status == "infrastructure_error" {
					if runtime > 0 && e.cfg.Metrics != nil {
						e.cfg.Metrics.ObserveCost(e.metricLabels(), "test", runtime)
					}
					if s.MaxTests == 0 {
						if busy, err := e.stageBusy(ctx, a.stagingBranch, a.stagingSHA); busy || err != nil {
							a.retryBranch = a.stagingBranch
							continue
						}
					}
					e.requeueInfrastructure(ctx, a)
					return true, nil
				}
			}
			switch status {
			case "success", "failure", "cancelled", "error":
				changed, err := e.requeueActiveIfHeadChanged(ctx, a)
				if err != nil {
					return false, err
				}
				if changed {
					return false, nil
				}
				debugURL := e.debugURL(ctx, a)
				changed, err = e.requeueActiveIfHeadChanged(ctx, a)
				if err != nil {
					return false, err
				}
				if changed {
					return false, nil
				}
				a.outcome = status
				a.testRuntime = runtime
				e.capacityDirty = true
				if runtime > 0 && e.cfg.Metrics != nil {
					e.cfg.Metrics.ObserveCost(e.metricLabels(), "test", runtime)
				}
				a.debugURL = debugURL
				e.batchLogger(a).Info("gate completed", "event", "gate_"+status, "prs", numbersOf(a.prs), "duration_ms", e.now().Sub(a.phaseSince).Milliseconds())
				if e.cfg.Metrics != nil {
					e.cfg.Metrics.IncGateOutcome(e.metricLabels(), status)
					e.cfg.Metrics.ObserveGateDuration(e.metricLabels(), status, e.now().Sub(a.phaseSince))
				}
				if status == "success" {
					a.phase = "waiting_merge"
					a.phaseSince = e.now()
				}
			default:
				if !decision.Held && e.cfg.GateTimeout > 0 && a.gateRetries < 3 && e.now().Sub(a.phaseSince) >= e.cfg.GateTimeout && e.readyToResolve(a) {
					stalled = a
				}
				continue
			}
		}
		if a.releasedPR == 0 && (decision.Held || e.cfg.Holds != nil && a.outcome == "cancelled") {
			e.requeueChangedActive(ctx, a)
			return true, nil
		}
		if !e.readyToResolve(a) {
			continue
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
				e.requeueStaleActives(ctx)
			}
			if err != nil {
				return merged > 0, err
			}
			if !resolved {
				return merged > 0, nil
			}
		case "failure", "cancelled", "error":
			if a.partial {
				// A rerun of the original group cannot isolate the remaining PRs.
				e.requeueStaleActive(ctx, a)
				return true, nil
			}
			// A speculative failure can be superseded while earlier PRs run.
			// Resolve changes through the normal gate path on the next tick.
			if cached {
				changed, err := e.requeueActiveIfHeadChanged(ctx, a)
				if err != nil || changed {
					return changed, err
				}
				status, err := e.runStatus(ctx, a)
				if err != nil {
					return false, err
				}
				if status != a.outcome {
					a.outcome = ""
					return true, nil
				}
			}
			match, err := e.baseMatches(ctx, a)
			if err != nil {
				return false, err
			}
			if !match {
				e.baseGen++
				e.requeueStaleActives(ctx)
				return true, nil
			}
			if held, err := e.quarantine(ctx, a, a.outcome); err != nil {
				return false, err
			} else if held {
				e.cleanupBatch(ctx, a)
				return true, nil
			}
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
	if stalled != nil {
		// Release completed siblings before a retry lookup can fail.
		if e.capacityDirty {
			if _, err := e.capacity(ctx, "", nil, nil); err != nil {
				return true, err
			}
		}
		return true, e.retryGate(ctx, stalled)
	}
	return false, nil
}

func (e *Engine) requeueActiveIfHeadChanged(ctx context.Context, a *activeBatch) (bool, error) {
	for _, staged := range a.prs {
		current, err := e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
		if err != nil {
			return false, err
		}
		if current.Merged {
			// No PR has been released while this batch is awaiting its gate.
			e.baseGen++
			e.requeueStaleActives(ctx)
			return true, nil
		}
		if current.Head.Sha != staged.Head.Sha || current.Base.Ref != e.cfg.Base {
			e.requeueChangedActive(ctx, a)
			return true, nil
		}
	}
	return false, nil
}

// A release can span ticks. Check for outside merges in every active group.
// A fresh unique head in the open list already proves that sibling is open.
func (e *Engine) checkSiblings(ctx context.Context, number int, owners map[string]int) (merged, refresh bool, err error) {
	for _, batch := range e.active {
		for _, pr := range batch.prs {
			if pr.Number == number || owners[pr.Head.Sha] == pr.Number {
				continue
			}
			refresh = true
			other, err := e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, pr.Number)
			if err != nil || other.Merged {
				return other.Merged, refresh, err
			}
		}
	}
	return false, refresh, nil
}

// land releases one PR at a time to the forge's scheduled auto-merge worker.
// The next PR is not released until the previous one is observed merged.
// After each release it waits within a bounded grace window for the forge to
// complete the merge, so the whole queue can land within one tick; if the
// merge has not completed by the deadline it returns unresolved and the next
// tick re-checks (nativeMergeTimeout recovery still applies across ticks).
func (e *Engine) land(ctx context.Context, a *activeBatch) (resolved bool, merged int, err error) {
	for len(a.prs) > 0 {
		staged := a.prs[0]
		current, err := e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
		if err != nil {
			return false, merged, err
		}
		if current.Base.Ref != e.cfg.Base && !current.Merged {
			if a.releasedPR == staged.Number {
				if err := e.fc.SetCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, staged.Head.Sha, e.cfg.StatusCtx, "error", "merge queue: target branch changed before merge", a.debugURL); err != nil {
					return false, merged, err
				}
			}
			e.requeueChangedActive(ctx, a)
			return true, merged, nil
		}
		if current.Merged {
			if a.releasedPR != staged.Number || current.Base.Ref != e.cfg.Base || current.Head.Sha != staged.Head.Sha {
				e.requeueStaleActive(ctx, a)
				return true, merged + 1, nil
			}
			e.recordLanded(ctx, a, current)
			a.prs = a.prs[1:]
			a.releasedPR = 0
			a.releasedAt = time.Time{}
			merged++
			continue
		}
		if current.State != "open" {
			e.skipLand(ctx, staged, current, fmt.Sprintf("state changed to %q", current.State), len(a.prs) > 1, a.debugURL, false)
			e.requeueActiveRemainder(a, "requeued after an earlier PR left the batch", a.prs[1:])
			e.cleanupBatch(ctx, a)
			return true, merged, nil
		}
		if current.Head.Sha != staged.Head.Sha {
			if statusErr := e.fc.SetCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, staged.Head.Sha, e.cfg.StatusCtx, "error", "merge queue: PR changed before merge; re-queued", a.debugURL); statusErr != nil {
				return false, merged, statusErr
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
			e.requeueActiveRemainder(a, "requeued after PR head changed", a.prs)
			e.cleanupBatch(ctx, a)
			return true, merged, nil
		}

		queued, err := e.queueEligibility(ctx, current)
		if err != nil {
			return false, merged, err
		}
		if !queued {
			e.skipLand(ctx, staged, current, "auto-merge is no longer scheduled", len(a.prs) > 1, a.debugURL, true)
			e.requeueActiveRemainder(a, "requeued after auto-merge was cancelled", a.prs)
			e.cleanupBatch(ctx, a)
			return true, merged, nil
		}

		status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, staged.Head.Sha, e.cfg.StatusCtx)
		if err != nil {
			return false, merged, err
		}
		if ok && status.Status == "success" && status.Description == landingSuccessDescription {
			if !e.nativeMergeTimedOut(a, staged.Number, status.CreatedAt) {
				return false, merged, nil
			}
			e.batchLogger(a).Warn("native auto-merge timed out", "event", "merge_timeout", "pr", staged.Number, "head_sha", staged.Head.Sha, "timeout_ms", nativeMergeTimeout.Milliseconds())
			current, err = e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
			if err != nil {
				return false, merged, err
			}
			if current.Merged {
				continue
			}
			if current.State != "open" || current.Head.Sha != staged.Head.Sha || current.Base.Ref != e.cfg.Base {
				continue
			}
			state, err := schedule(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, e.cfg.Base, staged.Number)
			if err != nil {
				return false, merged, err
			}
			if !state.ForHead(staged.Head.Sha) {
				e.skipLand(ctx, staged, current, "auto-merge is no longer scheduled", len(a.prs) > 1, a.debugURL, true)
				e.requeueActiveRemainder(a, "requeued after auto-merge was cancelled", a.prs)
				e.cleanupBatch(ctx, a)
				return true, merged, nil
			}
			if err := e.fc.SetCommitStatus(
				ctx,
				e.cfg.Owner,
				e.cfg.Repo,
				staged.Head.Sha,
				e.cfg.StatusCtx,
				"error",
				statusDescription("Merge did not complete"),
				a.debugURL,
			); err != nil {
				e.batchLogger(a).Error("merge recovery failed", "event", "merge_recovery_failed", "pr", staged.Number, "operation", "block")
				return false, merged, fmt.Errorf("block timed-out auto-merge for PR #%d: %w", staged.Number, err)
			}
			state, err = schedule(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, e.cfg.Base, staged.Number)
			if err != nil {
				e.batchLogger(a).Error("merge recovery failed", "event", "merge_recovery_failed", "pr", staged.Number, "operation", "check_schedule")
				return false, merged, err
			}
			if !state.ForHead(staged.Head.Sha) {
				e.batchLogger(a).Info("PR skipped during native merge recovery", "event", "pr_skipped", "head_sha", staged.Head.Sha, "pr", staged.Number, "reason", "auto-merge is no longer scheduled")
				e.notifyPR(
					ctx,
					staged.Number,
					"",
					"",
					"Skipped by merge queue",
					"shunt skipped this PR before landing because auto-merge is no longer scheduled. It will be re-tested if it remains queued.",
					a.debugURL,
					true,
					false,
				)
				e.requeueActiveRemainder(a, "requeued after auto-merge was cancelled", a.prs)
				e.cleanupBatch(ctx, a)
				return true, merged, nil
			}
			// The forge has had a full nativeMergeTimeout to complete the
			// scheduled merge and has not. A PR whose merge repeatedly times
			// out on the same head SHA will never complete on its own
			// (approval-blocked, changes requested, or conflict) — after
			// mergeStrikeCap consecutive timeouts, bounce it instead of
			// re-queueing it forever.
			if e.strikeMergeFailure(staged) {
				e.batchLogger(a).Warn("PR bounced: native merge repeatedly did not complete", "event", "merge_recovery_exhausted", "head_sha", staged.Head.Sha, "pr", staged.Number, "head", short(staged.Head.Sha))
				e.requeueActiveRemainder(a, "requeued after an earlier PR failed to merge", a.prs[1:])
				e.cleanupBatch(ctx, a)
				e.bounce(ctx, staged.Number, staged.Head.Sha,
					"the forge did not complete its scheduled merge after repeated attempts", "error", a.debugURL)
				return true, merged, nil
			}
			e.requeueActiveRemainder(a, "retrying after forge merge recovery", a.prs)
			e.cleanupBatch(ctx, a)
			if err := e.scheduleAutomerge(ctx, current); err != nil {
				e.batchLogger(a).Error("merge recovery failed", "event", "merge_recovery_failed", "pr", staged.Number, "operation", "schedule")
				return false, merged, fmt.Errorf("restore auto-merge for PR #%d: %w", staged.Number, err)
			}
			if err := e.fc.SetCommitStatus(
				ctx,
				e.cfg.Owner,
				e.cfg.Repo,
				current.Head.Sha,
				e.cfg.StatusCtx,
				"pending",
				queueRestoreDescription,
				a.debugURL,
			); err != nil {
				e.batchLogger(a).Error("merge recovery failed", "event", "merge_recovery_failed", "pr", staged.Number, "operation", "pending")
				return false, merged, fmt.Errorf("block restored auto-merge for PR #%d: %w", staged.Number, err)
			}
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
			e.batchLogger(a).Info("auto-merge restored", "event", "merge_restored", "pr", staged.Number, "head_sha", staged.Head.Sha)
			return true, merged, nil
		}
		if err := e.fc.SetCommitStatus(
			ctx,
			e.cfg.Owner,
			e.cfg.Repo,
			staged.Head.Sha,
			e.cfg.StatusCtx,
			"pending",
			landingClaimDescription,
			e.commitURL(a.stagingSHA),
		); err != nil {
			return false, merged, err
		}
		current, err = e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
		if err != nil {
			return false, merged, err
		}
		if current.Merged {
			continue
		}
		if current.State != "open" || current.Head.Sha != staged.Head.Sha || current.Base.Ref != e.cfg.Base {
			continue
		}
		if e.cfg.Holds == nil {
			if changed, _, err := e.checkSiblings(ctx, staged.Number, nil); err != nil {
				return false, merged, err
			} else if changed {
				e.requeueStaleActive(ctx, a)
				return true, merged + 1, nil
			}
		}
		result, err := e.runStatus(ctx, a)
		if err != nil {
			return false, merged, err
		}
		if result != "success" {
			a.outcome = ""
			return false, merged, nil
		}
		match, err := e.baseMatches(ctx, a)
		if err != nil {
			return false, merged, err
		}
		if !match {
			e.requeueStaleActive(ctx, a)
			return true, merged + 1, nil
		}
		current, err = e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
		if err != nil {
			return false, merged, err
		}
		if current.Merged {
			continue
		}
		if current.State != "open" || current.Head.Sha != staged.Head.Sha || current.Base.Ref != e.cfg.Base {
			continue
		}
		state, err := schedule(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, e.cfg.Base, staged.Number)
		if err != nil {
			return false, merged, err
		}
		if !state.ForHead(staged.Head.Sha) {
			e.skipLand(ctx, staged, current, "auto-merge is no longer scheduled", len(a.prs) > 1, a.debugURL, true)
			e.requeueActiveRemainder(a, "requeued after auto-merge was cancelled", a.prs)
			e.cleanupBatch(ctx, a)
			return true, merged, nil
		}
		if e.cfg.Dependencies {
			why, err := dependencyBlocker(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, current)
			if err != nil {
				return false, merged, err
			}
			if why != "" {
				e.requeueChangedActive(ctx, a)
				return true, merged, nil
			}
		}
		var finish func() error
		if s := e.cfg.Holds; s != nil {
			scan := forge.WithReleaseHead(ctx, staged)
			_, owners, err := openHeads(scan, e.fc, e.cfg.Owner, e.cfg.Repo, e.cfg.Base, true)
			if err != nil && !errors.Is(err, forge.ErrSharedHead) {
				return false, merged, err
			}
			if changed, refresh, err := e.checkSiblings(ctx, staged.Number, owners); err != nil {
				return false, merged, err
			} else if changed {
				e.requeueStaleActive(ctx, a)
				return true, merged + 1, nil
			} else if refresh && owners[staged.Head.Sha] == staged.Number {
				// A fallback lookup may have waited on the API budget.
				_, owners, err = openHeads(scan, e.fc, e.cfg.Owner, e.cfg.Repo, e.cfg.Base, true)
				if err != nil && !errors.Is(err, forge.ErrSharedHead) {
					return false, merged, err
				}
			}
			if owners[staged.Head.Sha] != staged.Number {
				e.cleanupBatch(ctx, a)
				e.enqueueWithState("requeued after shared head", numbersOf(a.prs[1:]))
				return true, merged, nil
			}
			if len(a.prs) == 1 {
				if err := s.WithContext(ctx).Success(e.holdQueue(), staged.Number, staged.Head.Sha); err != nil {
					return false, merged, err
				}
			}
			finish, err = s.WithContext(ctx).BeginRelease(e.holdQueue(), staged.Number, staged.Head.Sha)
			if err != nil || finish == nil {
				return false, merged, err
			}
		}
		if err := e.fc.SetCommitStatus(
			ctx,
			e.cfg.Owner,
			e.cfg.Repo,
			staged.Head.Sha,
			e.cfg.StatusCtx,
			"success",
			landingSuccessDescription,
			e.commitURL(a.stagingSHA),
		); err != nil {
			e.batchLogger(a).Error("release failed", "event", "merge_release_failed", "pr", staged.Number, "head_sha", staged.Head.Sha)
			return false, merged, err
		}
		a.releasedPR = staged.Number
		a.releasedAt = e.now()
		e.history.mark(a.traceID, staged, false, a.releasedAt)
		if finish != nil {
			if err := finish(); err != nil {
				return false, merged, err
			}
		}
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
			current, err = e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
			if err != nil {
				e.logger.Warn("post-merge check failed", "pr", staged.Number, "error", err)
				return false, merged, nil
			}
			if current.Merged {
				if current.Head.Sha != staged.Head.Sha || current.Base.Ref != e.cfg.Base {
					e.requeueChangedActive(ctx, a)
					return true, merged + 1, nil
				}
				e.recordLanded(ctx, a, current)
				a.prs = a.prs[1:]
				a.releasedPR = 0
				a.releasedAt = time.Time{}
				merged++
				// Merged — continue to the next PR in the batch.
				break
			}
			if current.State != "open" || current.Head.Sha != staged.Head.Sha || current.Base.Ref != e.cfg.Base {
				// PR left the mergeable state while we waited; the
				// next tick's preflight will requeue it.
				return false, merged, nil
			}
			if !e.now().Before(deadline) {
				// Reasonable effort exhausted; next tick picks it up.
				return false, merged, nil
			}
			select {
			case <-ctx.Done():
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

func (e *Engine) nativeMergeTimedOut(a *activeBatch, pr int, statusCreatedAt time.Time) bool {
	releasedAt := statusCreatedAt
	if a.releasedPR == pr && !a.releasedAt.IsZero() {
		releasedAt = a.releasedAt
	}
	if releasedAt.IsZero() {
		a.releasedPR = pr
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
	if a.partial {
		a.testedBase = a.mergedTip
	}
	a.mergedTip = staged.MergeCommitSHA
	a.partial = true
	e.history.mark(a.traceID, staged, true, e.now())
	if e.labels != nil {
		e.labels.confirm(staged.Number, staged.Head.Sha)
	}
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
	logger := e.batchLogger(a)
	if !a.releasedAt.IsZero() {
		logger = logger.With("duration_ms", e.now().Sub(a.releasedAt).Milliseconds())
	}
	logger.Info("PR merged", "event", "landed", "pr", staged.Number, "head_sha", staged.Head.Sha)
}

func (e *Engine) requeueActiveRemainder(a *activeBatch, state string, prs []forge.PullRequest) {
	nums := numbersOf(prs)
	if len(nums) > 0 {
		e.history.plan(a.traceID, "landing_recovery", 0, nums)
		e.enqueueWithState(state, nums)
	}
}

func (e *Engine) handleStagingConflict(ctx context.Context, prs []forge.PullRequest, conflictPR int, id, testedBase string) error {
	nums := numbersOf(prs)
	idx := indexOfNum(nums, conflictPR)
	if idx < 0 {
		return fmt.Errorf("stager reported conflict on PR #%d outside candidate %v", conflictPR, nums)
	}
	if idx == 0 {
		if match, err := e.baseMatches(ctx, &activeBatch{testedBase: testedBase}); err != nil || !match {
			e.enqueue(nums)
			return err
		}
		e.bounce(ctx, conflictPR, prs[idx].Head.Sha, "merge conflict while staging the PR", "error", "")
		if len(nums) > 1 {
			rest := append([]int(nil), nums[1:]...)
			e.history.plan(id, "conflict", 2, rest)
			e.enqueueWithState("retrying after staging conflict; testing a smaller batch", rest)
			e.logger.Info("batch conflict on first PR", "event", "staging_conflict", "conflict_pr", conflictPR, "prs", nums, "conflictPR", conflictPR, "requeued", rest)
		}
		return nil
	}

	prefix := append([]int(nil), nums[:idx]...)
	suffix := append([]int(nil), nums[idx:]...)
	e.history.plan(id, "conflict", 1, prefix)
	e.history.plan(id, "conflict", 2, suffix)
	e.enqueueWithState("retrying after staging conflict; testing a smaller batch", prefix, suffix)
	e.logger.Info("batch conflict split", "event", "staging_conflict", "conflict_pr", conflictPR, "prs", nums, "conflictPR", conflictPR, "prefix", prefix, "suffix", suffix)
	return nil
}

func (e *Engine) skipLand(ctx context.Context, staged, current forge.PullRequest, reason string, hasRemainder bool, debugURL string, willRetry bool) {
	num := staged.Number
	e.logger.Info("PR skipped before merge", "event", "pr_skipped", "head_sha", staged.Head.Sha, "pr", num, "reason", reason, "hasRemainder", hasRemainder)
	if current.State == "open" && !current.Merged {
		sha := current.Head.Sha
		if sha == "" {
			sha = staged.Head.Sha
		}
		e.notifyPR(ctx, num, sha, "error", "Skipped by merge queue", "shunt skipped this PR before landing because "+reason+". It will be re-tested if it remains queued.", debugURL, true, !willRetry)
	}
}

// bisectOrBounce: a size-1 failing batch bounces the culprit; a larger batch is
// split in half, with the first half tested next (the good half lands, the
// recursion isolates the bad PR(s)).
func (e *Engine) bisectOrBounce(ctx context.Context, a *activeBatch, status string) (bool, error) {
	nums := numbersOf(a.prs)
	if len(nums) > 1 {
		e.history.finish(a.traceID, "split", e.now())
	} else {
		e.history.finish(a.traceID, "gate_failed", e.now())
	}
	e.cleanupBatch(ctx, a)

	if len(nums) == 1 {
		bounced := e.bounce(ctx, nums[0], a.prs[0].Head.Sha, fmt.Sprintf("merge-queue gate **%s**", status), gateOutcomeStatus(status), a.debugURL)
		return bounced, nil
	}
	mid := len(nums) / 2
	first := append([]int(nil), nums[:mid]...)
	second := append([]int(nil), nums[mid:]...)
	e.history.plan(a.traceID, "split", 1, first)
	e.history.plan(a.traceID, "split", 2, second)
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

func (e *Engine) bounce(ctx context.Context, num int, expectedHeadSHA, reason, statusState, debugURL string) bool {
	pr, err := e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, num)
	if err != nil {
		e.enqueue([]int{num})
		return false
	}
	if pr.State != "open" || pr.Merged || pr.Base.Ref != e.cfg.Base {
		return false
	}
	if expectedHeadSHA == "" || pr.Head.Sha != expectedHeadSHA {
		e.enqueueWithState("requeued after PR head changed", []int{num})
		e.logger.Info("PR requeued instead of bounced after head changed", "pr", num, "oldHead", short(expectedHeadSHA), "newHead", short(pr.Head.Sha))
		return false
	}
	if err := e.fc.SetCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, expectedHeadSHA, e.cfg.StatusCtx, statusState, statusDescription("Bounced from merge queue"), debugURL); err != nil {
		e.enqueue([]int{num})
		return false
	}
	pr, err = e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, num)
	if err != nil || pr.Merged || pr.State != "open" || pr.Head.Sha != expectedHeadSHA || pr.Base.Ref != e.cfg.Base {
		return false
	}
	// Cancellation targets a PR number. Keep it next to the head check.
	if _, err := e.fc.CancelAutomerge(ctx, e.cfg.Owner, e.cfg.Repo, num); err != nil {
		if !errors.Is(err, forge.ErrUnavailable) {
			e.logger.Warn("cancel auto-merge failed", "pr", num, "error", err)
		}
	}
	if e.labels != nil {
		e.labels.mu.Lock()
		delete(e.labels.waiting, num)
		e.labels.mu.Unlock()
	}
	e.clearMergeFailure(expectedHeadSHA)
	e.notifyPR(ctx, num, pr.Head.Sha, "", "Bounced from merge queue", "shunt rejected this PR from the merge queue: "+reason+".", debugURL, true, true)
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.IncBounce(e.metricLabels())
	}
	e.observeQueueExit(num, "bounced")
	e.logger.Info("PR bounced", "event", "bounced", "head_sha", expectedHeadSHA, "pr", num, "reason", reason)
	return true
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
	sort.SliceStable(e.pending, func(i, j int) bool {
		return e.pending[i][0] < e.pending[j][0]
	})
}

func (e *Engine) enqueueWithState(state string, cands ...[]int) {
	if e.requeueStates == nil {
		e.requeueStates = map[int]string{}
	}
	for _, cand := range cands {
		e.logger.Info("batch requeued", "event", "batch_requeued", "prs", cand, "reason", state)
		for _, num := range cand {
			e.requeueStates[num] = state
		}
	}
	e.enqueue(cands...)
}

func (e *Engine) readyToResolve(a *activeBatch) bool {
	return e.atFront(firstPR(a.prs))
}

func (e *Engine) atFront(first int) bool {
	for _, cand := range e.pending {
		if len(cand) > 0 && cand[0] < first {
			return false
		}
	}
	for _, other := range e.active {
		if firstPR(other.prs) < first {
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
		if a.retryBranch != "" {
			continue
		}
		if first := firstPR(a.prs); first > earliestPending && first > latest {
			idx = i
			latest = first
		}
	}
	if idx < 0 {
		return
	}
	a := e.active[idx]
	e.history.plan(a.traceID, "queue_order", 0, numbersOf(a.prs))
	e.cleanupBatch(ctx, a)
	e.enqueueWithState("requeued; waiting for an earlier queue entry", numbersOf(a.prs))
}

func (e *Engine) requeueStaleActive(ctx context.Context, a *activeBatch) {
	e.history.plan(a.traceID, "base_changed", 0, numbersOf(a.prs))
	e.cleanupBatch(ctx, a)
	e.enqueueWithState("requeued after base branch advanced", numbersOf(a.prs))
}

func (e *Engine) requeueChangedActive(ctx context.Context, a *activeBatch) {
	state := "requeued for revalidation"
	if e.heldBatch(a).Held {
		state = "requeued after hold"
	} else if a.outcome == "cancelled" {
		state = "requeued after test cancellation"
	}
	e.history.plan(a.traceID, "revalidation", 0, numbersOf(a.prs))
	e.cleanupBatch(ctx, a)
	e.enqueueWithState(state, numbersOf(a.prs))
}

func (e *Engine) requeueStaleActives(ctx context.Context) {
	for _, a := range append([]*activeBatch(nil), e.active...) {
		if a.baseGen != e.baseGen && a.retryBranch == "" {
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

// cleanupBatch removes the batch from the active list and deletes its staging
// branch. Called on every path that finishes with a batch (land, skip, bounce).
func (e *Engine) cleanupBatch(ctx context.Context, a *activeBatch) {
	if a.traceID != "" {
		decision := "retired"
		switch {
		case len(a.prs) == 0:
			decision = "merged"
		case a.outcome == "infrastructure_error", a.outcome == "cancelled":
			decision = a.outcome
		case e.heldBatch(a).Held:
			decision = "held"
		}
		e.history.finish(a.traceID, decision, e.now())
	}
	e.removeActive(a)
	// A passed gate that never released a member contributed no merge.
	// Count only observed execution, never queue time or partial landings.
	if e.cfg.Metrics != nil && a.outcome == "success" && !a.partial && a.releasedAt.IsZero() && len(a.prs) > 0 && a.testRuntime > 0 {
		e.cfg.Metrics.ObserveCost(e.metricLabels(), "wasted", a.testRuntime)
	}
	if e.cfg.Metrics != nil && a.outcome == "" {
		e.cfg.Metrics.ObserveCost(e.metricLabels(), "retired", e.now().Sub(a.phaseSince))
	}
	if s := e.cfg.Holds; s != nil {
		s.Retire(e.holdQueue(), a.stagingBranch)
		if s.MaxTests > 0 {
			e.capacityDirty = true
			if a.outcome == "" && e.orphanChecks != nil {
				e.orphanChecks[a.stagingBranch] = e.now()
			}
		}
	}
	e.retireStage(ctx, retiredStage{Branch: a.stagingBranch, SHA: a.stagingSHA})
}

func firstPR(prs []forge.PullRequest) int {
	if len(prs) == 0 {
		return 0
	}
	return prs[0].Number
}

func (e *Engine) observeQueue() {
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

// Only idle and lingering admissions can supply the same tick's comments.
type commentScan struct {
	ready []int
	err   error
}

func (e *Engine) syncQueueComments(ctx context.Context) error {
	if !e.cfg.QueueComments {
		return nil
	}
	statuses, err := e.queueCommentStatuses(ctx)
	if err != nil {
		return err
	}
	want := make(map[int]string, len(statuses))
	for _, status := range statuses {
		want[status.number] = e.queueCommentBody(status)
	}

	var firstErr error
	for num, body := range want {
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
		if _, terminal := e.terminalQueueComments[num]; !terminal {
			delete(e.queueComments, num)
		}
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
			if !e.readyToResolve(a) {
				state = "gate " + a.outcome + "; waiting for earlier queue entry"
			} else if a.releasedPR != 0 {
				state = "released to forge; waiting for merge"
			}
		}
		for _, pr := range a.prs {
			prState := state
			if a.outcome == "" {
				if requeueState, ok := e.requeueStates[pr.Number]; ok {
					prState = requeueState + "; testing in active batch"
				}
			}
			if attempt := e.history.find(a.traceID); attempt != nil {
				hint := fmt.Sprintf("MQ-%.10s, attempt %d", attempt.Batch, attempt.Number)
				if root := repositoryURL(e.cfg.PublicURL, e.metricLabels()); root != "" && validRevision(attempt.StagingSHA) {
					hint = fmt.Sprintf("[%s](<%s/commit/%s>)", hint, root, attempt.StagingSHA)
				}
				prState += " (" + hint + ")"
			}
			states[pr.Number] = prState
		}
	}
	if len(states) == 0 && e.holds.Drain == nil {
		var ready []int
		var err error
		if scan := e.commentScan; scan != nil {
			ready, err = scan.ready, scan.err
		} else {
			ready, _, err = e.readyNumbers(ctx, false)
		}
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
		if err := e.fc.SetCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, sha, e.cfg.StatusCtx, statusState, statusDescription(title), debugURL); err != nil {
			if !errors.Is(err, forge.ErrUnavailable) {
				e.logger.Warn("set source PR status failed", "pr", num, "error", err)
			}
		}
	}
	body := terminalCommentBody(title, detail, debugURL)
	if e.cfg.QueueComments && terminal {
		sticky := e.queueCommentTerminalBody(title, detail, debugURL)
		if err := e.fc.UpsertComment(ctx, e.cfg.Owner, e.cfg.Repo, num, queueCommentMarker, e.cfg.BotUser, sticky); err != nil {
			if !errors.Is(err, forge.ErrUnavailable) {
				e.logger.Warn("update sticky PR comment failed", "pr", num, "error", err)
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
				e.logger.Warn("update durable PR comment failed", "pr", num, "error", err)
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
				e.logger.Warn("queue acknowledgement failed", "pr", num, "error", err)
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
	if e.cfg.Metrics != nil && e.waitSince == nil {
		e.waitSince = make(map[int]time.Time)
	}
	now := e.now()
	for _, n := range nums {
		if _, ok := e.waitSince[n]; !ok && e.waitSince != nil {
			e.waitSince[n] = now
		}
		if _, ok := e.queueFirstSeen[n]; !ok {
			e.queueFirstSeen[n] = now
		}
	}
}

func (e *Engine) observeReady(nums []int, prs []forge.PullRequest) {
	ready := make(map[int]bool, len(nums))
	for _, n := range nums {
		ready[n] = true
	}
	for n := range e.queueFirstSeen {
		if !ready[n] {
			e.observeQueueExit(n, "dropped")
		}
	}
	for _, pr := range prs {
		if _, known := e.queueFirstSeen[pr.Number]; ready[pr.Number] && !known {
			e.logger.Info("PR queued", "event", "pr_queued", "pr", pr.Number, "head_sha", pr.Head.Sha)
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
	delete(e.waitSince, num)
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
	base := e.cfg.PublicURL
	if base == "" {
		base = e.cfg.InstanceURL
	}
	return fmt.Sprintf("%s/%s/%s/commit/%s", base, e.cfg.Owner, e.cfg.Repo, sha)
}

func (e *Engine) debugURL(ctx context.Context, a *activeBatch) string {
	targetURL, err := e.fc.RunTargetURL(ctx, e.cfg.Owner, e.cfg.Repo, a.stagingSHA, a.stagingBranch)
	if err != nil {
		if !errors.Is(err, forge.ErrUnavailable) {
			e.logger.Warn("run target lookup failed", "sha", short(a.stagingSHA), "error", err)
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
