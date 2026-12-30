// Package engine is the merge-queue reconcile loop: rollup batching with
// bisection. It keeps a work queue of candidate batches (lists of PR numbers).
// Each cycle it tests one candidate on a fresh staging branch; on success the
// whole batch lands, on failure a multi-PR batch is split in half (bisection)
// to isolate the culprit while letting the good PRs through. Staging conflicts
// split at the conflict point so earlier PRs keep their place in the queue.
package engine

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/hold"
	"github.com/rbtr/shunt/internal/logging"
	"github.com/rbtr/shunt/internal/metrics"
)

// Policy holds optional queue safeguards.
type Policy struct {
	Holds              *hold.Store
	RejectBouncedHeads bool
	ExternalMerger     bool
	Dependencies       bool
	StaleWorkflows     string
	RequeueCancelled   bool
	VerifyMergeTrees   bool
	UnscheduledTTL     time.Duration
	ScheduleVersion    *atomic.Uint64
	builtInForge       bool
}

// QueueLabels lists the label names configured for each PR state.
type QueueLabels struct {
	Queued, Testing, Merged []string
}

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
	GateTimeout   time.Duration // maximum wait per nonterminal gate attempt (0 disables)
	BatchTarget   int
	BisectFanout  int // max concurrent bisection staging runs (0 = 1)
	Policy        Policy
	Reports       *Reports
	QueueComments bool
	QueueLabels   *QueueLabels // immutable, shared across queues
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

type heldLeaf struct {
	batch   *activeBatch
	outcome string
}

type bisectionTree struct {
	accepted []forge.PullRequest
	results  map[string]string
	gateSHAs map[string]string
	held     []heldLeaf
	waitFor  int // conflicted candidate waiting for earlier nodes to finish
	cursor   int
}

type activeBatch struct {
	traceID            string
	testRuntime        time.Duration
	prs                []forge.PullRequest
	stagingBranch      string
	stagingSHA         string
	savedStage         string
	restoredSince      time.Time // snapshot phase before a renewed gate poll
	testedTrees        map[int]string
	debugURL           string
	baseGen            int
	outcome            string
	releaseTree        string // tested prefix for the first PR, not proof of release
	releasedPR         int
	releasedAt         time.Time
	timeoutLogged      bool
	phase              string    // "waiting_gate", "waiting_merge", or "bisecting"
	phaseSince         time.Time // when the current phase started
	nextEligibility    time.Time
	eligibilityDue     bool
	missingGateRetries int
	exactKey           string
	runID              string // the root batch this was bisected out of
	lineagePath        string // "r", "r0", "r01", … ; parent is this minus one char
	// speculative marks a batch staged ahead of the authoritative frontier.
	speculative bool
}

// ForgeAPI is the subset of the forge client the engine needs (interface so the
// reconcile/bisection logic is unit-testable with a mock).
type ForgeAPI interface {
	ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error)
	GetPR(ctx context.Context, owner, repo string, index int) (forge.PullRequest, error)
	AutomergeState(ctx context.Context, owner, repo string, index int) (forge.AutomergeState, error)
	ListReviews(ctx context.Context, owner, repo string, index int) ([]forge.Review, error)
	ProtectedBranch(ctx context.Context, owner, repo, branch string) (forge.BranchProtection, error)
	BranchHead(ctx context.Context, owner, repo, branch string) (string, error)
	LatestCommitStatus(ctx context.Context, owner, repo, sha, statusContext string) (forge.CommitStatus, bool, error)
	CommitStatuses(ctx context.Context, owner, repo, sha string) ([]forge.CommitStatus, error)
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
	queueBlockedDescription   = "merge queue: blocked by branch-protection policy on PR head"
	nativeMergeTimeout        = 5 * time.Minute
	missingGateMaxRetries     = 3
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

// Stager builds a staging branch from a base and PR head references.
// baseAnchor selects a fixed base commit when it is not empty.
type Stager interface {
	BuildStaging(ctx context.Context, base, baseAnchor, stagingBranch string, refs []gitops.MergedRef) (sha string, conflictPR int, err error)
}

type Engine struct {
	capacityDirty bool
	orphanChecks  map[string]time.Time
	waitRecorded  map[int]bool

	manualStage string
	manualHeads map[int]string

	holds     hold.State
	controls  uint64
	treeHold  string
	history   journal
	uncertain *activeBatch // native status write returned an error

	cfg     Config
	fc      ForgeAPI
	st      Stager
	logger  *slog.Logger
	labels  *labelQueue
	pending [][]int // work queue of candidate batches (PR numbers, in order)
	active  []*activeBatch
	now     func() time.Time

	lingerSince    time.Time
	queueFirstSeen map[int]time.Time
	baseGen        int
	stagingSeq     int

	// A staging branch records its position in one bisection tree.
	//
	//   <prefix>-<runID>-r      root batch
	//   <prefix>-<runID>-r0     first child
	//   <prefix>-<runID>-r01    second child of the first child
	//
	// The path identifies the parent and the child order.
	// runID identifies one root batch and its child batches.
	// lineage records the path for each pending candidate.
	runID        string
	lineage      map[int]string
	lineageRunID map[int]string
	gateRetries  map[int]checkpoint.PendingNodeSnapshot
	trees        map[string]*bisectionTree
	// rootAnchor pins the base-branch commit SHA read when each root runID was
	// opened. Every staged integration and every exact test key under that root
	// is anchored to it, so main moving between two nodes cannot silently
	// change what a cached outcome means. During landing it advances only
	// to verified merge commits, never to an arbitrary observed tip.
	rootAnchor map[string]string

	reportClient *forge.Client

	staleMu     sync.Mutex
	staleClient *forge.Client
	staleRuns   map[string]staleRequest
	staleSlots  chan struct{}

	// bisectOrigins tracks the first PR number of each pending candidate that was
	// produced by bisection. Checked in startNext to set phase = "bisecting".
	bisectOrigins map[int]bool

	lastOpen              int // admission size hint for batch reads
	openPrefix            []int
	unscheduled           map[int]scheduleMiss
	scheduleVersion       uint64
	commentReady          []int // non-nil after an idle or lingering admission this tick
	unresolvedHead        bool  // an empty admission cannot establish idle
	queueComments         map[int]string
	terminalQueueComments map[int]string
	requeueStates         map[int]string
	pendingRejections     map[string]string
	rejectionStatusIDs    map[string]int64
	supersededHeads       map[int]string
	// mergeStrikes counts consecutive native-merge failures per PR head SHA
	// so a never-mergeable PR is bounced instead of re-queued indefinitely.
	mergeStrikes     map[int]mergeStrike
	checkpointLoaded bool
	checkpointExists bool
	leaseHeld        bool
	durableLease     bool

	// transitions accumulates single-shot lifecycle records for the current
	// Reconcile call; see transitions.go.
	transitions []Transition
	// outbox holds terminal transitions (those with an EventID, driving an
	// irreversible side effect) until they have been re-sent enough times to
	// survive a dropped reconcile response. It is checkpointed, so it also
	// survives a restart. Redelivery is safe because the consumer de-dups by
	// EventID.
	outbox []outboxEntry
	// pendingAcks are EventIDs the consumer confirmed on the reconcile request
	// but that could not be applied yet because the outbox is loaded from the
	// checkpoint inside Reconcile. Applied right after loadCheckpoint.
	pendingAcks []string
}

type outboxEntry struct {
	t        Transition
	attempts int
}

// outboxMaxAttempts bounds how many reconcile responses re-carry a terminal
// transition. Seven gives generous coverage for a dropped response without
// letting the outbox grow without bound.
const outboxMaxAttempts = 7

func New(cfg Config, fc ForgeAPI, st Stager) *Engine {
	_, cfg.Policy.builtInForge = fc.(*forge.Client)
	durableLease := cfg.Lease != nil
	if cfg.Lease == nil {
		cfg.Lease = alwaysHeldLease{}
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 45 * time.Second
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("component", "engine", "owner", cfg.Owner, "repo", cfg.Repo, "base", cfg.Base)
	return &Engine{
		cfg:                   cfg,
		fc:                    fc,
		st:                    st,
		logger:                logger,
		labels:                newLabelQueue(cfg.QueueLabels, fc),
		now:                   time.Now,
		queueFirstSeen:        map[int]time.Time{},
		bisectOrigins:         map[int]bool{},
		queueComments:         map[int]string{},
		terminalQueueComments: map[int]string{},
		requeueStates:         map[int]string{},
		mergeStrikes:          map[int]mergeStrike{},
		lineage:               map[int]string{},
		lineageRunID:          map[int]string{},
		gateRetries:           map[int]checkpoint.PendingNodeSnapshot{},
		trees:                 map[string]*bisectionTree{},
		rootAnchor:            map[string]string{},
		durableLease:          durableLease,
	}
}

// Reconcile advances the queue by one step. Safe to call on a fixed interval.
func (e *Engine) Reconcile(ctx context.Context) error {
	if c := e.cfg.Metrics; c != nil {
		c.BeginReconcile(e.metricLabels(), e.cfg.LeaseTTL)
	}
	e.transitions = nil
	e.commentReady = nil
	e.unresolvedHead = false
	parent := ctx
	renewer, renewable := e.cfg.Lease.(leaseRenewer)
	if e.durableLease {
		var cancel context.CancelFunc
		budget := e.cfg.LeaseTTL / 2
		if renewable {
			budget = e.cfg.LeaseTTL / 4
		}
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	if err := e.reconcileContextErr(ctx); err != nil {
		return err
	}
	held, err := e.acquireLease(ctx)
	if !held || err != nil {
		e.leaseLost()
	}
	if err != nil {
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.IncReconcileError(e.metricLabels())
		}
		return err
	}
	if !held {
		if s := e.cfg.Policy.Holds; s != nil && s.Shared() {
			s.Publish(e.holdQueue(), nil)
		}
		return nil
	}
	if renewable {
		var stop func()
		ctx, stop = e.keepLease(parent, renewer, false)
		defer stop()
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
	if !e.checkpointLoaded {
		e.capacityDirty = true
		if s := e.cfg.Policy.Holds; s != nil && s.MaxTests > 0 {
			slots, err := s.WithContext(ctx).Reservations(e.holdQueue())
			if err != nil {
				return err
			}
			e.orphanChecks = slots
			for branch, at := range slots {
				slots[branch] = at.Add(missingGateGrace(0))
			}
		}
	}
	if err := e.loadCheckpoint(ctx); err != nil {
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.IncReconcileError(e.metricLabels())
		}
		e.observeQueueResult(err)
		return err
	}
	if len(e.orphanChecks) > 0 {
		for _, a := range e.active {
			delete(e.orphanChecks, a.stagingBranch)
		}
		for branch, after := range e.orphanChecks {
			if e.now().Before(after) {
				continue
			}
			busy, err := e.stageBusy(ctx, branch, "")
			if err != nil || busy {
				e.orphanChecks[branch] = e.now().Add(30 * time.Second)
				if err != nil {
					e.logger.Warn("cannot verify staging reservation", "branch", branch, "error", logging.Error(err))
				}
				continue
			}
			delete(e.orphanChecks, branch)
			e.capacityDirty = true
		}
	}
	if e.treeHold != "" {
		defer e.observeQueue()
		if e.cfg.Policy.Holds != nil {
			defer e.publishBatches()
			if err := e.dispatchControls(ctx); err != nil {
				return err
			}
			if err := e.refreshHolds(ctx); err != nil {
				return err
			}
			if e.capacityDirty {
				_, err := e.capacity(ctx, "", nil, nil)
				return err
			}
		} else if e.cfg.Reports != nil {
			e.publishReport()
		}
		return nil
	}
	if e.labels != nil {
		defer e.syncLabels()
	}
	// The outbox only exists once the checkpoint is loaded, so consumer acks
	// and the retransmit-attempt count are applied here, not at the top of the
	// call — otherwise a fresh process would drop neither and redeliver every
	// terminal transition forever.
	e.applyPendingAcks()
	e.ageOutbox()
	e.retryRejections(ctx)
	if err := e.reconcileContextErr(ctx); err != nil {
		return err
	}
	if e.cfg.Policy.Holds != nil {
		defer e.publishBatches()
	} else if e.cfg.Reports != nil {
		defer e.publishReport()
	}
	resolved, err := e.checkHolds(ctx)
	if e.treeHold != "" {
		// Save the green batch but do not admit more work.
		resolved, err = true, nil
	}
	// A requeued prefix cannot preempt an outstanding native merge.
	if err == nil && !resolved && e.outstandingRelease() == nil {
		e.freeSlotForEarlierPending(ctx)
		for e.runningBatches() < e.activeLimit() {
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
	e.trimHistory()
	if checkpointErr := e.saveCheckpoint(ctx); checkpointErr != nil {
		if err != nil {
			err = fmt.Errorf("%v; checkpoint: %w", err, checkpointErr)
		} else {
			err = checkpointErr
		}
	} else {
		if err == nil && len(e.holds.Manual) > 0 && len(e.active) == 0 && len(e.pending) == 0 && len(e.trees) == 0 {
			err = e.cfg.Policy.Holds.WithContext(ctx).NarrowRunNow(e.holdQueue(), nil)
		}
		if e.capacityDirty {
			if _, capacityErr := e.capacity(ctx, "", nil, nil); capacityErr != nil {
				err = errors.Join(err, capacityErr)
			}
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
		e.observeQueueResult(err)
		return err
	}
	if errors.Is(err, forge.ErrUnavailable) {
		e.observeQueueResult(err)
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
	e.observeQueueResult(err)
	return err
}

func (e *Engine) reconcileContextErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.IncReconcileError(e.metricLabels())
		}
		e.observeQueueResult(err)
		return err
	}
	return nil
}

func (e *Engine) acquireLease(ctx context.Context) (bool, error) {
	// A successful upsert alone cannot prove uninterrupted ownership.
	if lease, ok := e.cfg.Lease.(leaseRenewer); ok && e.leaseHeld {
		held, err := lease.RenewLease(ctx, e.queueKey(), e.cfg.LeaseHolderID, e.cfg.LeaseTTL)
		if held || err != nil {
			e.leaseHeld = held && err == nil
			return held, err
		}
		e.leaseHeld = false
	}
	held, err := e.cfg.Lease.AcquireLease(ctx, e.queueKey(), e.cfg.LeaseHolderID, e.cfg.LeaseTTL)
	if err != nil || !held {
		e.leaseHeld = false
		return held, err
	}
	if !e.leaseHeld && e.durableLease {
		if guard, ok := e.cfg.Lease.(interface {
			CheckUnmanaged(context.Context, checkpoint.QueueKey, string) error
		}); ok && e.cfg.Policy.Holds == nil {
			if err := guard.CheckUnmanaged(ctx, e.queueKey(), e.cfg.LeaseHolderID); err != nil {
				return false, err
			}
		}
		e.resetVolatileQueueState()
	}
	e.leaseHeld = true
	return true, nil
}

func (e *Engine) resetVolatileQueueState() {
	e.unscheduled = nil
	e.StopLabels()
	e.labels = newLabelQueue(e.cfg.QueueLabels, e.fc)
	e.pending = nil
	clear(e.gateRetries)
	e.active = nil
	e.lingerSince = time.Time{}
	if s := e.cfg.Policy.Holds; s != nil {
		s.SetWindow(e.holdQueue(), nil)
	}
	e.queueFirstSeen = map[int]time.Time{}
	e.waitRecorded = nil
	e.bisectOrigins = map[int]bool{}
	e.baseGen = 0
	e.stagingSeq = 0
	e.runID = ""
	e.lineage = map[int]string{}
	e.lineageRunID = map[int]string{}
	e.trees = map[string]*bisectionTree{}
	e.rootAnchor = map[string]string{}
	e.queueComments = map[int]string{}
	e.terminalQueueComments = map[int]string{}
	e.requeueStates = map[int]string{}
	e.pendingRejections = nil
	e.rejectionStatusIDs = nil
	e.supersededHeads = nil
	e.mergeStrikes = map[int]mergeStrike{}
	e.outbox = nil
	e.treeHold = ""
	e.uncertain = nil
	e.manualStage, e.manualHeads = "", nil
	e.history = journal{}
	e.checkpointLoaded = false
	e.checkpointExists = false
}

// Retry only failed writes. A lost response may have hidden a successful write.
func (e *Engine) retryRejections(ctx context.Context) {
	if len(e.pendingRejections) == 0 {
		return
	}
	prs, err := e.fc.ListOpenPRs(forge.WithHeadCheck(ctx, 0, ""), e.cfg.Owner, e.cfg.Repo, "")
	if err != nil {
		return
	}
	owners := headOwners(prs)
	for _, pr := range prs {
		if pr.Base.Ref != e.cfg.Base {
			delete(owners, pr.Head.Sha)
		}
	}
	forget := func(sha string) {
		delete(e.pendingRejections, sha)
		delete(e.rejectionStatusIDs, sha)
	}
	for sha, state := range e.pendingRejections {
		if owners[sha] == 0 {
			forget(sha)
			continue
		}
		status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, sha, e.cfg.StatusCtx)
		if err != nil {
			continue
		}
		// Old checkpoints only distinguish an admission annotation from a decision.
		unchanged := !ok || status.Status == "pending" && status.Description == queueBlockedDescription && status.TargetURL == ""
		if id, pinned := e.rejectionStatusIDs[sha]; pinned {
			unchanged = !ok && id == 0 || ok && id > 0 && status.ID == id && !isRejection(status)
		}
		if !unchanged {
			forget(sha)
			continue
		}
		if err := e.fc.SetCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, sha, e.cfg.StatusCtx, state, rejectedHead, ""); err == nil {
			forget(sha)
		} else if !errors.Is(err, forge.ErrUnavailable) {
			e.logger.Warn("retry rejection failed", "event", "status_update_failed", "head_sha", sha, "error", logging.Error(err))
		}
	}
}

func isRejection(status forge.CommitStatus) bool {
	return (status.Status == "error" || status.Status == "failure") && status.Description == rejectedHead
}

func (e *Engine) schedule(ctx context.Context, number int) (forge.AutomergeState, error) {
	if c, ok := e.fc.(*forge.Client); ok {
		return c.ScheduleForBase(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base, number)
	}
	return e.fc.AutomergeState(ctx, e.cfg.Owner, e.cfg.Repo, number)
}

func sameSchedule(a, b forge.AutomergeState) bool {
	if a.EventID != 0 || b.EventID != 0 {
		return a.EventID == b.EventID
	}
	return a.UpdatedAt.Equal(b.UpdatedAt)
}

func (p Policy) guardHeads() bool {
	return p.builtInForge || p.Holds != nil || p.ExternalMerger || p.RejectBouncedHeads
}

// Commit statuses are shared across target branches. A zero owner means
// another open PR could also be released by the same status.
func headOwners(prs []forge.PullRequest) map[string]int {
	owners := make(map[string]int, len(prs))
	for _, p := range prs {
		if _, exists := owners[p.Head.Sha]; exists || p.Head.Sha == "" || p.Merged || p.State != "open" {
			owners[p.Head.Sha] = 0
		} else {
			owners[p.Head.Sha] = p.Number
		}
	}
	return owners
}

func (e *Engine) controlsChanged() bool {
	s := e.cfg.Policy.Holds
	return s != nil && s.Changes(e.holdQueue()) != e.controls
}

// readyPRs is read-only. A scheduling request here could undo a user's cancellation.
func (e *Engine) readyPRs(ctx context.Context, logger *slog.Logger) ([]forge.PullRequest, error) {
	return e.scanReady(ctx, logger, nil)
}

type scheduleMiss struct {
	head           string
	updated, until time.Time
}

// Keep all heads for ownership checks, but only read selected histories.
func (e *Engine) scanReady(ctx context.Context, logger *slog.Logger, selected map[int]string) ([]forge.PullRequest, error) {
	// Only negative admission reads may be reused. Explicit selections and
	// release checks always need fresh schedule evidence.
	previous := e.unscheduled
	e.unscheduled = nil
	if selected == nil && e.cfg.Policy.UnscheduledTTL > 0 {
		if v := e.cfg.Policy.ScheduleVersion; v != nil {
			if version := v.Load(); version != e.scheduleVersion {
				previous = nil
				e.scheduleVersion = version
			}
		}
		e.unscheduled = make(map[int]scheduleMiss, len(previous))
	}
	admission := ctx
	var prs []forge.PullRequest
	var err error
	var scan bool
	var seen map[int]string
	if q := e.labels; q != nil {
		q.mu.Lock()
		labels := e.cfg.QueueLabels
		seen = q.seen
		scan = e.cfg.MaxBatch > 0 && len(labels.Queued) > 0 ||
			!q.running && !e.now().Before(q.nextScan) && len(labels.Queued)+len(labels.Testing) > 0
		if len(q.landed) > 0 {
			admission = forge.WithAdmission(ctx)
		}
		q.mu.Unlock()
	}
	base := e.cfg.Base
	if e.cfg.Policy.guardHeads() {
		base = ""
		ctx = forge.WithHeadCheck(ctx, 0, "")
	}
	if c, ok := e.fc.(*forge.Client); ok && scan {
		var listed []forge.LabelPR
		listed, err = c.OpenLabelPRs(ctx, e.cfg.Owner, e.cfg.Repo)
		e.labels.scan.prs = listed
		for _, p := range listed {
			if base == "" || p.Base.Ref == base {
				prs = append(prs, p.PullRequest)
			}
		}
	} else {
		prs, err = e.fc.ListOpenPRs(ctx, e.cfg.Owner, e.cfg.Repo, base)
	}
	if err != nil {
		return nil, err
	}
	e.lastOpen = len(prs)
	// Keep the extra status lookup local to open, previously superseded heads.
	if len(e.supersededHeads) != 0 {
		live := make(map[int]string)
		for _, p := range prs {
			if p.Base.Ref == e.cfg.Base && p.Head.Sha != "" && e.supersededHeads[p.Number] == p.Head.Sha {
				live[p.Number] = p.Head.Sha
			}
		}
		e.supersededHeads = live
	}
	if len(prs) == 0 {
		return nil, nil
	}
	var owners map[string]int
	if e.cfg.Policy.guardHeads() {
		owners = headOwners(prs)
	}
	// Fetch the base-branch protection rule once per admission pass. A PR
	// that cannot satisfy its review policy or required status checks must
	// not enter the queue at all — it would otherwise waste a full staging/CI
	// run before the native-merge timeout bounce catches it.
	protection, err := e.fc.ProtectedBranch(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
	if err != nil {
		return nil, err
	}
	gate := e.admissionGate(protection, logger)
	gate.stateless = e.cfg.Checkpoint == nil
	if err := gate.checkProtection(); err != nil {
		return nil, err
	}
	var ready []forge.PullRequest
	if e.labels != nil && len(e.cfg.QueueLabels.Queued) > 0 {
		e.labels.scan.unscheduled = make(map[int]string)
	}
	var reserved map[int]bool
	for _, a := range e.active {
		if a.phase == "gate_exhausted" {
			reserved = e.reservedPRs()
			break
		}
	}
	sort.Slice(prs, func(i, j int) bool { return prs[i].Number < prs[j].Number })
	for i, p := range prs {
		if reserved[p.Number] {
			continue
		}
		if e.controlsChanged() {
			return nil, nil
		}
		if selected != nil && selected[p.Number] != p.Head.Sha {
			continue
		}
		if p.State != "open" || p.Merged || p.Base.Ref != e.cfg.Base || e.holds.Match(p.Number, p.Head.Sha).Held {
			continue
		}
		if owners != nil && owners[p.Head.Sha] != p.Number {
			e.unresolvedHead = true
			logger.Info("PR blocked by shared commit", "event", "pr_blocked", "pr", p.Number, "head_sha", p.Head.Sha, "reason", "shared_head")
			continue
		}
		// Quick check: if the PR is not scheduled, it was likely a bounced
		// or cancelled PR — skip without the admission gate.
		var state forge.AutomergeState
		if miss, ok := previous[p.Number]; ok && e.unscheduled != nil && miss.head == p.Head.Sha &&
			miss.updated.Equal(p.UpdatedAt) && e.now().Before(miss.until) {
			e.unscheduled[p.Number] = miss
		} else {
			state, err = e.schedule(admission, p.Number)
			if err != nil {
				return nil, err
			}
			if e.unscheduled != nil && !state.Scheduled && !p.UpdatedAt.IsZero() && p.Head.Sha != "" {
				e.unscheduled[p.Number] = scheduleMiss{p.Head.Sha, p.UpdatedAt, e.now().Add(e.cfg.Policy.UnscheduledTTL)}
			}
		}
		if !state.ForHead(p.Head.Sha) {
			if e.labels != nil && e.labels.scan.unscheduled != nil {
				e.labels.scan.unscheduled[p.Number] = p.Head.Sha
			}
			logger.Debug("PR not eligible for merge queue", "event", "pr_skipped", "pr", p.Number, "head_sha", p.Head.Sha, "reason", "not scheduled")
			e.observeQueueExit(p.Number, "ineligible")
			continue
		}
		if blocked, reason, err := gate.blocks(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, p); err != nil {
			return nil, err
		} else if blocked {
			if reason == unverifiedRelease || reason == supersededHead {
				e.unresolvedHead = true
			}
			e.observeQueueExit(p.Number, "ineligible")
			continue
		}
		delete(e.supersededHeads, p.Number)
		p.Schedule = state
		ready = append(ready, p)
		if e.cfg.MaxBatch > 0 && len(ready) == e.cfg.MaxBatch {
			if q := e.labels; q != nil && q.scan.prs != nil && q.scan.unscheduled != nil {
				for _, waiting := range prs[i+1:] {
					if seen[waiting.Number] != waiting.Head.Sha {
						q.scan.after = p.Number
						break
					}
				}
			}
			break
		}
	}
	// Only the PR numbers guide page sizing. Always read current heads.
	e.openPrefix = nil
	if len(ready) > 0 && len(ready) < len(prs) && ready[len(ready)-1].Number == prs[len(ready)-1].Number {
		e.openPrefix = numbersOf(ready)
	}
	return ready, nil
}

// admissionGate replicates the branch-protection review and status-check policy
// that Forgejo's merge gate applies, so shunt can refuse to queue a PR that
// cannot merge on its current head. The rule only blocks when it actually
// requires something; a repo with no protection rule admits freely.
type admissionGate struct {
	row *Explanation

	// A release also needs the status to detect an outstanding native merge.
	release *forge.CommitStatus

	stateless  bool
	pending    map[string]string
	superseded map[int]string
	policy     Policy
	protection forge.BranchProtection
	statusCtx  string // shunt's own status context, never required before shunt runs
	logger     *slog.Logger
}

func (e *Engine) admissionGate(protection forge.BranchProtection, logger *slog.Logger) admissionGate {
	return admissionGate{pending: e.pendingRejections, superseded: e.supersededHeads, policy: e.cfg.Policy, protection: protection, statusCtx: e.cfg.StatusCtx, logger: logger}
}

// DiagnoseBaseProtection reports single-repo setup errors at startup. Admission
// always checks again so administrators can restore protection without a restart.
func (e *Engine) DiagnoseBaseProtection(ctx context.Context) {
	protection, err := e.fc.ProtectedBranch(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
	if err != nil {
		e.logger.Warn("Cannot verify base branch protection", "event", "base_protection_unavailable", "error", logging.Error(err))
		return
	}
	_ = e.admissionGate(protection, e.logger).checkProtection()
}

// A wildcard can be satisfied by other statuses before shunt posts its own.
// Embedded clients manage their own protection policy.
func (g admissionGate) checkProtection() error {
	if g.policy.builtInForge && g.statusCtx != "" &&
		(!g.protection.EnableStatusCheck || !slices.Contains(g.protection.StatusCheckContexts, g.statusCtx)) {
		g.logger.Error("Base branch must require the queue status", "event", "base_protection_missing", "check", g.statusCtx)
		return fmt.Errorf("base branch must require queue status %q", g.statusCtx)
	}
	return nil
}

// requiredContexts lists the branch-protection status contexts other than
// shunt's own context (requiring shunt's context before staging would deadlock).
func (g admissionGate) requiredContexts() []string {
	if !g.protection.EnableStatusCheck {
		return nil
	}
	var out []string
	for _, c := range g.protection.StatusCheckContexts {
		if c != "" && c != g.statusCtx {
			out = append(out, c)
		}
	}
	return out
}

// blocks reports whether the PR head is barred from the queue by the base-branch
// review or status-check policy, and why. The review part mirrors
// HasEnoughApprovals, MergeBlockedByRejectedReview, and
// MergeBlockedByOfficialReviewRequests: approvals must be official,
// non-dismissed, and (when IgnoreStaleApprovals) non-stale; a live
// REQUEST_CHANGES blocks when BlockOnRejectedReviews; an outstanding official
// review request blocks when BlockOnOfficialReviewRequests.
func (g admissionGate) blocks(ctx context.Context, fc ForgeAPI, owner, repo string, pr forge.PullRequest) (bool, string, error) {
	num, headSHA := pr.Number, pr.Head.Sha
	blocked := func(reason, check, status string) (bool, string, error) {
		if g.row != nil {
			g.row.Check, g.row.Status = check, status
		}
		logger := g.logger
		if check != "" {
			logger = logger.With("check", check, "status", status)
		}
		logger.Info("PR blocked by branch protection", "event", "pr_blocked", "pr", num, "head_sha", headSHA, "reason", reason)
		return true, reason, nil
	}
	if err := g.checkProtection(); err != nil {
		if g.row != nil {
			return blocked(err.Error(), g.statusCtx, "not required")
		}
		return false, "", err
	}
	if g.pending[headSHA] != "" {
		return blocked(rejectedHead, "", "")
	}
	contexts := g.requiredContexts()
	var statuses []forge.CommitStatus
	var err error
	if len(contexts) > 0 {
		statuses, err = fc.CommitStatuses(ctx, owner, repo, headSHA)
		if err != nil {
			return false, "", err
		}
	}
	guard := g.policy.RejectBouncedHeads || g.policy.ExternalMerger
	deferred := g.release == nil && headSHA != "" && g.superseded[num] == headSHA
	stateless := g.stateless && g.policy.builtInForge && g.statusCtx != ""
	if g.release != nil || guard || deferred || stateless {
		var status forge.CommitStatus
		var ok bool
		if len(contexts) == 0 {
			status, ok, err = fc.LatestCommitStatus(ctx, owner, repo, headSHA, g.statusCtx)
		} else {
			for _, entry := range statuses {
				if entry.Context == g.statusCtx {
					status, ok = entry, true
					break
				}
			}
		}
		if err != nil {
			return false, "", err
		}
		if ok && g.release != nil {
			*g.release = status
		}
		if ok && deferred && isLandingSuccess(status) {
			return blocked(supersededHead, g.statusCtx, status.Status)
		}
		// Without a checkpoint a prior grant may still trigger a native
		// merge. Neither stage over it nor assume we own it and revoke it.
		if ok && stateless && isLandingSuccess(status) {
			return blocked(unverifiedRelease, g.statusCtx, status.Status)
		}
		if ok && guard && isRejection(status) {
			return blocked(rejectedHead, "", "")
		}
	}
	if g.policy.Dependencies && g.release == nil {
		if reason, err := dependencyBlocker(ctx, fc, owner, repo, pr); err != nil {
			return false, "", err
		} else if reason != "" {
			return blocked(reason, "", "")
		}
	}
	p := g.protection
	reviewGates := p.RequiredApprovals > 0 || p.BlockOnRejectedReviews || p.BlockOnOfficialReviewRequests
	if !reviewGates && len(contexts) == 0 {
		return false, "", nil
	}
	if reviewGates {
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
				return blocked("a reviewer requested changes", "", "")
			}
			if p.BlockOnOfficialReviewRequests && r.State == "REQUEST_REVIEW" && r.Official {
				return blocked("an official review was requested", "", "")
			}
		}
		if p.RequiredApprovals > 0 && granted < p.RequiredApprovals {
			return blocked(fmt.Sprintf("needs %d more approval(s)", p.RequiredApprovals-granted), "", "")
		}
	}
	if len(contexts) > 0 {
		for _, pattern := range contexts {
			anyMatch := false
			matched := false
			for _, s := range statuses {
				if !forge.MatchGlob(pattern, s.Context) {
					continue
				}
				anyMatch = true
				if s.Context == g.statusCtx {
					continue
				}
				matched = true
				if s.Status != "success" {
					if s.Status == "" {
						return blocked(fmt.Sprintf("required status check %q has no reported state", s.Context), s.Context, "unknown")
					}
					return blocked(fmt.Sprintf("required status check %q is %s on the PR head", pattern, s.Status), s.Context, s.Status)
				}
				if g.logger.Enabled(ctx, slog.LevelDebug) {
					g.logger.Debug("Required check passed", "event", "required_check", "pr", num, "head_sha", headSHA, "check", s.Context, "status", s.Status)
				}
			}
			if !matched {
				if anyMatch {
					// The pattern matched only shunt's own status context.
					continue
				}
				return blocked(fmt.Sprintf("required status check %q has not reported on the PR head", pattern), pattern, "missing")
			}
		}
	}
	return false, "", nil
}

func (e *Engine) getPR(ctx context.Context, n int) (forge.PullRequest, error) {
	pr, err := e.fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, n)
	return e.checkPR(n, pr, err)
}

func (e *Engine) checkPR(n int, pr forge.PullRequest, err error) (forge.PullRequest, error) {
	if lookup, ok := err.(*forge.MergeParentError); ok {
		pr, err = lookup.PR, nil
		e.logger.Warn("merge parent lookup failed", "event", "merge_check_failed", "operation", "merge_parent",
			"pr", n, "head_sha", pr.Head.Sha, "error", logging.Error(lookup.Err))
	}
	if err == nil && (pr.Number != n || pr.State == "" || pr.State == "open" && !pr.Merged && (pr.Head.Sha == "" || pr.Base.Ref == "")) {
		return forge.PullRequest{}, fmt.Errorf("cannot verify identity of PR #%d", n)
	}
	return pr, err
}

// resolve drops PRs from a candidate that are no longer open, no longer have
// auto-merge scheduled (e.g. merged in a prior sub-batch, or bounced), or fail
// the base-branch admission gate on their current head. Requeued candidates go
// through here, so review or status failures cannot bypass admission.
func (e *Engine) resolve(ctx context.Context, nums []int) ([]forge.PullRequest, error) {
	if len(nums) == 0 {
		return nil, nil
	}
	protection, err := e.fc.ProtectedBranch(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
	if err != nil {
		return nil, err
	}
	gate := e.admissionGate(protection, e.logger.With("phase", "requeue"))
	gate.stateless = e.cfg.Checkpoint == nil
	var owners map[string]int
	var listed map[int]bool
	var out []forge.PullRequest
	for _, n := range nums {
		pr, err := e.getPR(ctx, n)
		if errors.Is(err, forge.ErrNotFound) {
			// A single 404 cannot prove that a PR left the queue.
			if listed == nil {
				open, err := e.fc.ListOpenPRs(forge.WithHeadCheck(ctx, 0, ""), e.cfg.Owner, e.cfg.Repo, "")
				if err != nil {
					return nil, err
				}
				listed = make(map[int]bool, len(open))
				for _, p := range open {
					listed[p.Number] = true
				}
				if e.cfg.Policy.guardHeads() {
					owners = headOwners(open)
				}
			}
			if !listed[n] {
				e.observeQueueExit(n, "dropped")
				continue
			}
		}
		if err != nil {
			return nil, err
		}
		if len(e.holds.Manual) > 0 && e.holds.Manual[n] != pr.Head.Sha {
			continue
		}
		if pr.State != "open" || pr.Merged || pr.Head.Sha == "" || pr.Base.Ref != e.cfg.Base || e.holds.Match(n, pr.Head.Sha).Held {
			e.observeQueueExit(n, "dropped")
			continue
		}
		if e.cfg.Policy.guardHeads() && owners == nil {
			prs, err := e.fc.ListOpenPRs(forge.WithHeadCheck(ctx, 0, ""), e.cfg.Owner, e.cfg.Repo, "")
			if err != nil {
				return nil, err
			}
			owners = headOwners(prs)
		}
		if owners != nil && owners[pr.Head.Sha] != n {
			e.logger.Info("PR blocked by shared commit", "event", "pr_blocked", "pr", n, "head_sha", pr.Head.Sha, "reason", "shared_head", "phase", "requeue")
			e.observeQueueExit(n, "dropped")
			continue
		}
		state, err := e.schedule(ctx, n)
		if err != nil {
			return nil, err
		}
		if !state.ForHead(pr.Head.Sha) {
			e.logger.Info("dropping PR in resolve: not scheduled", "event", "pr_skipped", "pr", n, "head_sha", pr.Head.Sha, "reason", "not scheduled", "phase", "requeue")
			e.observeQueueExit(n, "dropped")
			continue
		}
		if blocked, reason, err := gate.blocks(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, pr); err != nil {
			return nil, err
		} else if blocked {
			if reason == rejectedHead || reason == supersededHead || reason == unverifiedRelease {
				e.observeQueueExit(n, "dropped")
				continue
			}
			// Best-effort annotation: never hold the queue hostage to a status POST.
			if err := e.fc.SetCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, pr.Head.Sha, e.cfg.StatusCtx, "pending", queueBlockedDescription, ""); err != nil && !errors.Is(err, forge.ErrUnavailable) {
				e.logger.Warn("set admission-blocked status failed", "event", "status_update_failed", "pr", n, "error", logging.Error(err))
			}
			e.observeQueueExit(n, "dropped")
			continue
		}
		pr.Schedule = state
		out = append(out, pr)
	}
	return out, nil
}

func (e *Engine) stageBusy(ctx context.Context, branch, sha string) (bool, error) {
	f, ok := e.fc.(interface {
		StageBusy(context.Context, string, string, string, string) (bool, error)
	})
	if !ok {
		return false, errors.New("test capacity requires run lookup")
	}
	return f.StageBusy(ctx, e.cfg.Owner, e.cfg.Repo, branch, sha)
}

func (e *Engine) capacity(ctx context.Context, branch string, refs []gitops.MergedRef, replacing *activeBatch) (bool, error) {
	s := e.cfg.Policy.Holds
	if s == nil || s.MaxTests == 0 {
		e.capacityDirty = false
		return true, nil
	}
	if branch != "" && len(e.orphanChecks) > 0 {
		return false, nil
	}
	live := make(map[string]bool)
	for name := range e.orphanChecks {
		live[name] = true
	}
	for _, a := range e.active {
		if a != replacing && (a.outcome == "" || len(e.holds.Holds) > 0 && e.heldAttempt(a).Held) {
			live[a.stagingBranch] = true
		}
	}
	e.staleMu.Lock()
	for name := range e.staleRuns {
		live[name] = true
	}
	e.staleMu.Unlock()
	key := ""
	if branch != "" && s.RetryBudget > 0 {
		key = fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprint(e.holdQueue(), refs))))
	}
	ok, err := s.WithContext(ctx).Capacity(e.holdQueue(), branch, key, live, e.now())
	e.capacityDirty = err != nil || ok || len(live) > len(e.active)
	return ok, err
}

func (e *Engine) reserveProbe(ctx context.Context, branch string, refs []gitops.MergedRef, replacing *activeBatch) (bool, error) {
	if ok, err := e.capacity(ctx, branch, refs, replacing); err != nil || !ok {
		return false, err
	}
	if o := e.holds.Outage; o != nil && !o.Until.IsZero() {
		return e.cfg.Policy.Holds.WithContext(ctx).Budget(e.holdQueue(), e.gatePolicy(), branch, "", e.now())
	}
	return true, nil
}

func (e *Engine) startNext(ctx context.Context) (bool, error) {
	if o := e.holds.Outage; o != nil && !o.Until.IsZero() && (e.now().Before(o.Until) || len(e.active) != 0) {
		return false, nil
	}
	var prs []forge.PullRequest
	var err error
	fresh := !e.nextRunnable()
	if fresh {
		// Finish the previous manual window after checkpointing its withdrawal.
		if e.hasRunnableRoot() || e.holds.Drain != nil || len(e.holds.Manual) > 0 {
			return false, nil
		}
		// Discard a scan interrupted by a command. Retry once, then
		// leave further changes to the next wake rather than spinning.
		var now bool
		for attempt := 0; ; attempt++ {
			var selected map[int]string
			for _, request := range e.holds.Pending {
				if request.Action == "run_now" && e.inWindow(request) {
					selected = request.Members
					break
				}
			}
			prs, err = e.scanReady(ctx, e.logger.With("phase", "admission"), selected)
			if err != nil {
				return false, err
			}
			if !e.controlsChanged() {
				prs, now, err = e.runNow(ctx, prs)
				if err != nil {
					return false, err
				}
				if now || selected == nil {
					break
				}
				// An expired or denied shortcut cannot define normal queue order.
			}
			if attempt != 0 {
				return false, nil
			}
			if err := e.refreshHolds(ctx); err != nil || e.holds.Drain != nil || e.holds.Match(0, "").Held {
				return false, err
			}
		}
		ready := numbersOf(prs)
		e.observeReady(ready)
		wait := len(ready) == 0 || !now && e.linger(ready)
		if s := e.cfg.Policy.Holds; s != nil {
			var heads map[int]string
			if wait && len(prs) > 0 {
				heads = make(map[int]string, len(prs))
				for _, pr := range prs {
					heads[pr.Number] = pr.Head.Sha
				}
			}
			if !now && !s.PublishWindow(e.holdQueue(), heads, e.controls) {
				return false, nil
			}
		}
		if wait {
			if len(ready) == 0 {
				e.lingerSince = time.Time{}
			}
			e.commentReady = ready
			return false, nil
		}
		// Linearize new admissions after the forge scan. Previously admitted
		// retries and split children already belong to the draining queue.
		if s := e.cfg.Policy.Holds; s != nil {
			state, err := s.WithContext(ctx).ReadOwned(e.holdQueue())
			if err != nil || state.Drain != nil {
				return false, err
			}
		}
		e.enqueue(ready)
		e.nextRunnable()
		for _, pr := range prs {
			e.logger.Info("PR added to merge queue", "event", "pr_queued", "pr", pr.Number, "head_sha", pr.Head.Sha)
		}
		if !e.lingerSince.IsZero() {
			if e.cfg.Metrics != nil {
				e.cfg.Metrics.ObserveLingerDuration(e.metricLabels(), e.now().Sub(e.lingerSince))
			}
		}
		e.lingerSince = time.Time{}
	}
	cand := e.pending[0]
	if len(cand) > 0 {
		id := e.lineageRunID[cand[0]]
		if tree := e.trees[id]; tree != nil && len(e.holds.Holds) > 0 {
			for _, leaf := range tree.held[tree.cursor:] {
				if e.heldBatch(leaf.batch).Held {
					return false, nil
				}
			}
			for _, a := range e.active {
				if a.runID == id && e.heldAttempt(a).Held {
					return false, nil
				}
			}
		}
		if tree := e.trees[id]; tree != nil && tree.waitFor == cand[0] && len(e.unresolvedEarlier(id, cand[0])) > 0 {
			return false, nil
		}
	}
	// Fresh admissions already have a checked head. Git verifies it again
	// on fetch. Only previously queued work needs a new admission pass.
	if prs == nil {
		prs, err = e.resolve(ctx, cand)
	}
	if err != nil {
		// Keep the candidate in e.pending so a transient API error cannot
		// drop a requeued batch from state that is checkpointed on error.
		return false, err
	}
	if len(prs) == 0 {
		delete(e.gateRetries, cand[0])
		e.pending = e.pending[1:]
		// Remove lineage when all PRs leave a candidate before staging.
		// This lets its root continue finalization.
		if len(cand) > 0 {
			if runID := e.lineageRunID[cand[0]]; runID != "" {
				path := e.lineage[cand[0]]
				delete(e.lineage, cand[0])
				delete(e.lineageRunID, cand[0])
				delete(e.bisectOrigins, cand[0])
				e.recordTransition(Transition{Kind: "bisected", RunID: runID, LineagePath: path})
				e.logger.Info("bisection node dropped: all its candidates withdrew before staging", "event", "node_dropped", "run_id", runID, "lineage_path", path, "prs", cand, "runID", runID)
			}
		}
		return false, nil
	}

	runID, lineagePath := e.lineageFor(cand)
	anchor, err := e.ensureRootAnchor(ctx, runID)
	if err != nil {
		return false, err
	}
	refs, exactKey, speculative := e.stagingInputs(runID, anchor, prs)
	if held, err := e.heldInput(ctx, refs); held || err != nil {
		if e.trees[runID] == nil {
			delete(e.rootAnchor, runID)
		}
		return false, err
	}
	if tree, ok := e.trees[runID]; ok {
		if outcome, cached := tree.results[exactKey]; cached && tree.gateSHAs[exactKey] != "" {
			e.dequeueCandidate()
			e.active = append(e.active, &activeBatch{
				prs: prs, stagingBranch: e.stagingBranchFor(runID, lineagePath), stagingSHA: tree.gateSHAs[exactKey],
				outcome: outcome, phase: phaseForOutcome(outcome), phaseSince: e.now(), baseGen: e.baseGen,
				runID: runID, lineagePath: lineagePath, exactKey: exactKey, speculative: speculative,
			})
			return true, nil
		}
	}
	stagingBranch := e.stagingBranchFor(runID, lineagePath)
	if ok, err := e.reserveProbe(ctx, stagingBranch, refs, nil); err != nil || !ok {
		if e.trees[runID] == nil {
			delete(e.rootAnchor, runID)
		}
		return false, err
	}
	// A manual root may have waited for capacity. Retire its saved retry
	// before pushing so a crash leaves the durable Run now guard in charge.
	manual := len(e.holds.Manual) > 0
	if manual && !fresh {
		if err := e.prepareManualRetry(ctx, stagingBranch, prs); err != nil {
			return false, err
		}
	}
	// Build each root child on the root's fixed base anchor.
	sha, conflictPR, err, id := e.buildAttempt(ctx, anchor, stagingBranch, refs, e.history.Pending[cand[0]])
	delete(e.history.Pending, cand[0])
	if e.manualStage != "" {
		if errors.Is(err, gitops.ErrPush) {
			return false, errors.Join(err, e.holdManualChild(ctx))
		}
		e.manualStage, e.manualHeads = "", nil
	}
	if err != nil && conflictPR == 0 {
		if manual && errors.Is(err, gitops.ErrPush) {
			e.dequeueCandidate()
			delete(e.rootAnchor, runID)
			return false, errors.Join(err, e.holdUnknownPush(ctx, stagingBranch))
		}
		e.history.plan(id, "staging_retry", 0, cand)
	}
	if err != nil {
		if e.trees[runID] == nil {
			delete(e.rootAnchor, runID)
		}
		if conflictPR > 0 {
			if speculative {
				// The conflicting prefix may fail its own gate.
				e.trees[runID].waitFor = cand[0]
				e.history.plan(id, "speculative_conflict", 0, cand)
				return false, nil
			}
			if indexOfNum(numbersOf(prs), conflictPR) < 0 {
				return false, err
			}
			if held, err := e.holdManualFailure(ctx, stagingBranch, prs, "Manual staging conflict"); err != nil {
				return false, err
			} else if held {
				e.dequeueCandidate()
				return false, nil
			}
			e.dequeueCandidate()
			if e.cfg.Metrics != nil {
				e.cfg.Metrics.IncStagingConflict(e.metricLabels())
			}
			return false, e.handleStagingConflict(ctx, runID, lineagePath, prs, conflictPR, id, stagingBranch)
		}
		return false, err
	}
	retry := e.gateRetries[cand[0]]
	e.dequeueCandidate()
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
		baseGen:       e.baseGen,
		phase:         phase,
		phaseSince:    e.now(),
		runID:         runID,
		lineagePath:   lineagePath,
		exactKey:      exactKey,
		speculative:   speculative,
	}
	if retry.RetryKey == exactKey {
		a.missingGateRetries = retry.GateRetries
	}
	e.active = append(e.active, a)
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.IncBatchesStarted(e.metricLabels())
		if speculative {
			e.cfg.Metrics.IncSpeculativeStarted(e.metricLabels())
		}
	}
	e.batchLogger(a).Info("testing batch", "event", "staged", "attempt", a.missingGateRetries+1, "prs", numbersOf(prs), "stagingBranch", a.stagingBranch, "sha", short(sha))
	e.recordStaged(a)
	return true, nil
}

func (e *Engine) batchLogger(a *activeBatch) *slog.Logger {
	return e.logger.With("run_id", a.runID, "lineage_path", a.lineagePath,
		"staging_branch", a.stagingBranch, "staging_sha", a.stagingSHA)
}

func (e *Engine) recordStaged(a *activeBatch) {
	if e.cfg.Metrics != nil && a.missingGateRetries == 0 {
		if e.waitRecorded == nil {
			e.waitRecorded = make(map[int]bool)
		}
		for _, pr := range a.prs {
			if at, ok := e.queueFirstSeen[pr.Number]; ok && !e.waitRecorded[pr.Number] {
				e.waitRecorded[pr.Number] = true
				e.cfg.Metrics.ObserveCost(e.metricLabels(), "queue", e.now().Sub(at))
			}
		}
	}
	if e.cfg.Policy.StaleWorkflows != "" {
		e.staleMu.Lock()
		if req := e.staleRuns[a.stagingBranch]; req.cancel != nil {
			req.cancel()
		}
		e.staleMu.Unlock()
	}
	e.recordTransition(Transition{
		Kind: "staged", PRs: numbersOf(a.prs), StagingBranch: a.stagingBranch,
		RunID: a.runID, LineagePath: a.lineagePath,
	})
}

// stagingInputs keeps first attempts and missing-gate retries on the same
// ordered baseline. The key must describe every PR passed to the stager.
func (e *Engine) stagingInputs(runID, anchor string, prs []forge.PullRequest) ([]gitops.MergedRef, string, bool) {
	stagedPRs := prs
	speculative := false
	if tree, ok := e.trees[runID]; ok {
		baseline := append([]forge.PullRequest(nil), tree.accepted...)
		// Include unresolved earlier nodes in a speculative staging attempt.
		// checkActive replaces this attempt when its baseline is not valid.
		if earlier := e.unresolvedEarlier(runID, prs[0].Number); len(earlier) > 0 {
			baseline = append(baseline, earlier...)
			speculative = true
		}
		stagedPRs = append(baseline, prs...)
	}
	refs := make([]gitops.MergedRef, len(stagedPRs))
	for i, p := range stagedPRs {
		refs[i] = gitops.MergedRef{PR: p.Number, ExpectedSHA: p.Head.Sha, Ref: fmt.Sprintf("refs/pull/%d/head", p.Number)}
	}
	return refs, e.exactKey(anchor, stagedPRs), speculative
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
	}
	if now.Sub(e.lingerSince) < e.cfg.BatchLinger {
		// Log every tick so the host's backoff scheduler treats a lingering
		// repo as active (it must keep polling until the batch builds).
		e.logger.Info("batch linger active", "event", "batch_lingering", "linger", e.cfg.BatchLinger, "elapsed", now.Sub(e.lingerSince), "ready", ready)
		return true
	}
	return false
}

func missingGateGrace(retries int) time.Duration {
	// retries is the number of fresh staging refs already attempted.
	switch retries {
	case 0:
		return 10 * time.Minute
	case 1:
		return 20 * time.Minute
	case 2:
		return 40 * time.Minute
	default:
		return 60 * time.Minute
	}
}

func (e *Engine) observeGate(ctx context.Context, a *activeBatch, status string) error {
	if s := e.cfg.Policy.Holds; s != nil && status == "success" && len(a.prs) == 1 {
		pr := a.prs[0]
		if err := s.WithContext(ctx).Success(e.holdQueue(), pr.Number, pr.Head.Sha); err != nil {
			e.batchLogger(a).Warn("could not reset failure count", "event", "quarantine_reset_failed", "pr", pr.Number, "error", logging.Error(err))
			return err
		}
	}
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.IncGateOutcome(e.metricLabels(), status)
		e.cfg.Metrics.ObserveGateDuration(e.metricLabels(), status, e.now().Sub(a.phaseSince))
	}
	if e.logger.Enabled(ctx, slog.LevelInfo) {
		e.batchLogger(a).Info("staging gate completed", "event", "gate_"+status, "status", status, "prs", numbersOf(a.prs))
	}
	a.outcome = status
	return nil
}

// Without operator storage, keep watching this ref for a manual rerun.
func (e *Engine) pauseGate(ctx context.Context, a *activeBatch) (bool, error) {
	const reason = "staging gate missing, unreadable or cancelled after retries"
	e.batchLogger(a).Error(reason, "event", "gate_exhausted", "prs", numbersOf(a.prs))
	s := e.cfg.Policy.Holds
	if s == nil {
		a.phase, a.outcome = "gate_exhausted", ""
		return true, nil
	}
	members := make(map[int]string, len(a.prs))
	for _, pr := range a.prs {
		members[pr.Number] = pr.Head.Sha
	}
	h, err := s.WithContext(ctx).HoldGate(e.holdQueue(), a.stagingBranch, members, reason)
	if err != nil {
		return false, err
	}
	e.holds.Holds = append(e.holds.Holds, h)
	_, err = e.reconcileHolds(ctx)
	return true, err
}

func (e *Engine) retryGate(ctx context.Context, a *activeBatch, reason, decision string) (bool, error) {
	tree := e.trees[a.runID]
	if tree != nil {
		delete(tree.results, a.exactKey)
		delete(tree.gateSHAs, a.exactKey)
	}
	if a.missingGateRetries >= missingGateMaxRetries {
		return e.pauseGate(ctx, a)
	}
	nums := numbersOf(a.prs)
	if tree != nil {
		e.lineage[nums[0]], e.lineageRunID[nums[0]] = a.lineagePath, a.runID
	}
	e.gateRetries[nums[0]] = checkpoint.PendingNodeSnapshot{RetryKey: a.exactKey, GateRetries: a.missingGateRetries + 1}
	e.markBatchSuperseded(a, reason)
	e.cleanupBatch(ctx, a)
	e.history.plan(a.traceID, decision, 0, nums)
	e.requeue(e.batchLogger(a), reason, nums)
	return true, nil
}

func (e *Engine) requeueCancelled() bool {
	return e.cfg.Policy.RequeueCancelled || e.cfg.Policy.StaleWorkflows != "" || e.cfg.Policy.Holds != nil
}

func (e *Engine) checkActive(ctx context.Context) (bool, error) {
	if resolved, err := e.invalidateAdvancedRoots(ctx); resolved || err != nil {
		return resolved, err
	}
	if resolved, err := e.invalidateRootsOnCandidateChange(ctx); resolved || err != nil {
		return resolved, err
	}
	if resolved, err := e.finalizeReadyTree(ctx); resolved || err != nil {
		return resolved, err
	}
	for _, a := range e.active {
		if len(e.holds.Holds) > 0 && a.releasedPR == 0 && e.heldAttempt(a).Held {
			continue
		}
		checks := releaseChecks{freshGate: a.outcome == ""}
		if checks.freshGate {
			var runtime time.Duration
			gateCtx := ctx
			if e.cfg.Metrics != nil {
				gateCtx = forge.WithRunTime(ctx, &runtime)
			}
			var target forge.RunTarget
			gateCtx = forge.WithRunTarget(gateCtx, &target)
			status, err := e.runStatus(gateCtx, a)
			timedOut := a.phase != "gate_exhausted" && e.cfg.GateTimeout > 0 && e.now().Sub(a.phaseSince) >= e.cfg.GateTimeout
			if err != nil {
				// Successful polls check heads below. On errors, still let a
				// push supersede the attempt. Tree nodes had a root sweep.
				if !timedOut && e.trees[a.runID] == nil {
					if changed, headErr := e.requeueActiveIfHeadChanged(ctx, a); changed || headErr != nil {
						return false, headErr
					}
				}
				if a.phase == "gate_exhausted" && ctx.Err() == nil {
					e.batchLogger(a).Warn("unable to read paused gate", "error", logging.Error(err))
					continue
				}
				if timedOut && ctx.Err() == nil && (e.cfg.Policy.Holds != nil || e.cfg.Policy.StaleWorkflows != "") {
					if busy, lookupErr := e.stageBusy(ctx, a.stagingBranch, a.stagingSHA); busy || lookupErr != nil {
						return false, errors.Join(err, lookupErr)
					}
				}
				if timedOut && ctx.Err() == nil {
					_, retryErr := e.retryGate(ctx, a, "gate unreadable at staging deadline", "gate_timeout")
					return false, errors.Join(err, retryErr)
				}
				return false, err
			}
			// A terminal failure or cancellation can precede the last sibling.
			if (status == "cancelled" || status == "failure" || status == "error" || status == "infrastructure_error") && e.requeueCancelled() {
				busy, err := e.stageBusy(ctx, a.stagingBranch, a.stagingSHA)
				if err != nil {
					return false, err
				}
				if busy {
					continue
				}
			}
			if a.phase == "gate_exhausted" {
				if status == "success" || status == "failure" || status == "error" {
					// Recheck the base before consuming a manual rerun. Another
					// batch may still be waiting for the forge to merge.
					if !e.hasRunnableRoot() {
						a.phase = "waiting_gate"
						return true, nil
					}
					continue
				}
				if changed, err := e.invalidateStaleActive(ctx, a); changed || err != nil {
					return changed, err
				}
				continue
			}
			if status == "infrastructure_error" || status == "success" && e.holds.Outage != nil {
				s := e.cfg.Policy.Holds
				if s == nil {
					return false, errors.New("infrastructure signal requires operator storage")
				}
				if _, err := s.WithContext(ctx).Budget(e.holdQueue(), e.gatePolicy(), a.stagingBranch, status, e.now()); err != nil {
					return false, err
				}
				if status == "infrastructure_error" {
					const reason = "infrastructure workflow error"
					e.batchLogger(a).Warn(reason, "event", "infrastructure_error")
					if tree := e.trees[a.runID]; tree != nil {
						first := a.prs[0].Number
						e.lineage[first], e.lineageRunID[first] = a.lineagePath, a.runID
					}
					e.markBatchSuperseded(a, reason)
					e.cleanupBatch(ctx, a)
					nums := numbersOf(a.prs)
					e.history.plan(a.traceID, "infrastructure_retry", 0, nums)
					e.requeue(e.batchLogger(a), reason, nums)
					return true, nil
				}
			}
			switch status {
			case "success", "failure", "cancelled", "error":
				// Terminal results win even on the deadline.
			default:
				if timedOut {
					status = ""
				}
			}
			switch status {
			case "":
				changed, err := e.invalidateStaleActive(ctx, a)
				if err != nil {
					return false, err
				}
				if changed {
					return false, nil
				}
				// Back off before retrying a ref without a gate result.
				if !e.readyToResolve(a) || (!timedOut && e.now().Sub(a.phaseSince) < missingGateGrace(a.missingGateRetries)) {
					continue
				}
				if e.cfg.Policy.Holds != nil || e.cfg.Policy.StaleWorkflows != "" {
					if busy, err := e.stageBusy(ctx, a.stagingBranch, a.stagingSHA); busy || err != nil {
						return false, err
					}
				}
				if a.missingGateRetries >= missingGateMaxRetries {
					if held, err := e.holdManualFailure(ctx, a.stagingBranch, a.prs, "Manual staging gate produced no result after retries"); err != nil {
						return false, err
					} else if held {
						e.cleanupBatch(ctx, a)
						return true, nil
					}
					// Only a standalone singleton retains legacy missing-gate handling.
					if len(a.prs) > 1 || e.trees[a.runID] != nil {
						return e.pauseGate(ctx, a)
					}
					e.cleanupBatch(ctx, a)
					for _, staged := range a.prs {
						e.bounceScheduled(ctx, staged.Schedule, a.runID, a.stagingBranch, staged.Number, staged.Head.Sha, "no terminal CI result after 3 retries", "error", "")
					}
					e.batchLogger(a).Error("staging batch abandoned after missing gate retries", "event", "staging_abandoned", "prs", numbersOf(a.prs))
					return true, nil
				}

				prs := a.prs
				refs, key, speculative := e.stagingInputs(a.runID, e.rootAnchor[a.runID], prs)
				if held, err := e.heldInput(ctx, refs); held || err != nil {
					return true, err
				}
				if a.exactKey != "" && key != a.exactKey {
					e.supersedeSpeculative(ctx, a)
					return true, nil
				}
				// The old ref may be protected. Keep the attempt live until its
				// replacement exists, and keep the same logical run and path.
				branch := e.stagingBranchFor(a.runID, a.lineagePath)
				if ok, err := e.reserveProbe(ctx, branch, refs, a); err != nil || !ok {
					return false, err
				}
				manual := len(e.holds.Manual) > 0
				if manual {
					if err := e.prepareManualRetry(ctx, branch, prs); err != nil {
						return false, err
					}
				}
				sha, conflictPR, err, id := e.buildAttempt(ctx, e.rootAnchor[a.runID], branch, refs, origin{From: a.traceID, Reason: "gate_timeout"})
				if e.manualStage != "" {
					if errors.Is(err, gitops.ErrPush) {
						return false, errors.Join(err, e.holdManualChild(ctx))
					}
					e.manualStage, e.manualHeads = "", nil
				}
				if err != nil && conflictPR == 0 {
					if manual && errors.Is(err, gitops.ErrPush) {
						e.cleanupBatch(ctx, a)
						err = errors.Join(err, e.holdUnknownPush(ctx, branch))
					}
					return false, err
				}
				e.markBatchSuperseded(a, "staging gate produced no result")
				if err != nil {
					if held, holdErr := e.holdManualFailure(ctx, branch, prs, "Manual staging conflict"); holdErr != nil {
						return false, holdErr
					} else if held {
						e.cleanupBatch(ctx, a)
						return true, nil
					}
					e.cleanupBatch(ctx, a)
					return false, e.handleStagingConflict(ctx, a.runID, a.lineagePath, prs, conflictPR, id, branch)
				}
				e.withdrawAttempt(a)
				e.cancelStaleRuns(ctx, a)
				e.deleteStagingBranch(ctx, a.stagingBranch, a.stagingSHA)
				a.traceID = id
				a.stagingBranch, a.stagingSHA = branch, sha
				a.restoredSince = time.Time{}
				a.phase, a.phaseSince = "waiting_gate", e.now()
				a.nextEligibility = time.Time{}
				a.exactKey, a.speculative = key, speculative
				a.missingGateRetries++
				e.recordStaged(a)
				e.batchLogger(a).Warn("staging batch re-staged after no gate result", "event", "staged",
					"prs", numbersOf(prs), "stagingBranch", branch, "attempt", a.missingGateRetries+1, "retry", a.missingGateRetries)
				return true, nil
			case "success", "failure", "cancelled", "error":
				// A fast poll may defer eligibility, never a decision to land or split.
				if a.eligibilityDue {
					if changed, err := e.invalidateStaleActive(ctx, a); changed || err != nil {
						return false, err
					}
				}
				// A push can race the gate or an adapter's fallback lookup.
				debugURL := e.debugURL(ctx, a, target, status)
				var first *releaseChecks
				if status == "success" && len(a.prs) > 1 && e.cfg.Policy.guardHeads() &&
					e.trees[a.runID] == nil && e.readyToResolve(a) {
					// Read immutable Git objects before the final ownership scan.
					// Discard the result if this batch changed during the fetch.
					if e.cfg.Policy.VerifyMergeTrees && a.testedTrees == nil {
						checks.trees = e.stagingTrees(ctx, a.runID, a)
					}
					first = &checks
				}
				changed, err := e.checkBatchHeads(ctx, a, first)
				if err != nil {
					return false, err
				}
				if changed {
					return false, nil
				}
				if err := e.observeGate(ctx, a, status); err != nil {
					return false, err
				}
				if runtime > 0 {
					a.testRuntime = runtime
					e.cfg.Metrics.ObserveCost(e.metricLabels(), "test", runtime)
				}
				e.withdrawAttempt(a)
				a.debugURL = debugURL
				if tree, ok := e.trees[a.runID]; ok {
					tree.results[a.exactKey] = status
					tree.gateSHAs[a.exactKey] = a.stagingSHA
				}
				if status == "success" {
					a.phase = "waiting_merge"
					a.phaseSince = e.now()
					e.recordTransition(Transition{
						Kind: "gate_success", PRs: numbersOf(a.prs), StagingBranch: a.stagingBranch,
						RunID: a.runID, LineagePath: a.lineagePath,
					})
				}
			default: // running, waiting, blocked -> keep waiting
				changed, err := e.refreshActive(ctx, a, e.now().Before(a.nextEligibility))
				if err != nil {
					return false, err
				}
				if changed {
					return false, nil
				}
				continue
			}
		}
		// A hold can arrive during the gate or debug URL lookup. Keep the
		// recorded outcome, but do not use it to split or reject held work.
		if store := e.cfg.Policy.Holds; store != nil && a.releasedPR == 0 {
			state, err := store.WithContext(ctx).ReadOwned(e.holdQueue())
			if err != nil {
				return false, err
			}
			e.holds = state
			if len(state.Holds) > 0 && e.heldAttempt(a).Held {
				_, err := e.reconcileHolds(ctx)
				return true, err
			}
		}
		if !e.readyToResolve(a) {
			continue
		}
		if a.baseGen != e.baseGen {
			e.requeueStaleActive(ctx, a)
			return true, nil
		}
		// A speculative result is valid only when its exact key still matches
		// the resolved frontier. Re-stage the node when the keys differ.
		if a.exactKey != "" {
			if tree, ok := e.trees[a.runID]; ok {
				staged := append(append([]forge.PullRequest(nil), tree.accepted...), a.prs...)
				if want := e.exactKey(e.rootAnchor[a.runID], staged); want != a.exactKey {
					e.supersedeSpeculative(ctx, a)
					return true, nil
				}
				if a.speculative && a.outcome != "" && e.cfg.Metrics != nil {
					e.cfg.Metrics.IncSpeculativePromoted(e.metricLabels())
				}
			}
		}
		switch a.outcome {
		case "success":
			if e.holdTreeLeaf(ctx, a, "success") {
				return true, nil
			}
			// A green batch may have waited behind another group. Its earlier
			// head scan cannot cover changes during a deferred Git fetch.
			if !checks.freshGate && a.releasedPR == 0 && len(a.prs) > 1 && e.cfg.Policy.guardHeads() &&
				e.cfg.Policy.VerifyMergeTrees && a.testedTrees == nil && e.trees[a.runID] == nil {
				checks.trees = e.stagingTrees(ctx, a.runID, a)
				if changed, err := e.checkBatchHeads(ctx, a, &checks); changed || err != nil {
					return changed, err
				}
			}
			resolved, merged, err := e.land(ctx, a.runID, a, checks)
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
			if a.outcome == "cancelled" && e.requeueCancelled() {
				return e.retryGate(ctx, a, "staging run cancelled", "cancelled")
			}
			if held, err := e.holdManualFailure(ctx, a.stagingBranch, a.prs, "Manual staging check failed"); err != nil {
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
	return false, nil
}

// For an immediate guarded release, use the required all-base scan to
// validate the batch too. Otherwise only list dense batches.
func (e *Engine) batchReader(ctx context.Context, prs []forge.PullRequest, first *releaseChecks) (func(int) (forge.PullRequest, error), error) {
	var open map[int]forge.PullRequest
	// A guarded scan counts all bases. Two standard pages cost less than
	// four individual reads. Keep the existing heuristic for larger batches.
	small := len(prs) >= 4 && e.cfg.Policy.guardHeads() && e.lastOpen > 0 && e.lastOpen <= 100
	if first != nil || small || len(prs) >= 8 && e.lastOpen <= 10*len(prs) {
		base := e.cfg.Base
		var oldest bool
		if first != nil {
			ctx = forge.WithHeadCheck(ctx, 0, "")
			base = ""
		} else {
			numbers := numbersOf(prs)
			oldest = slices.Equal(numbers, e.openPrefix)
			ctx = forge.WithBatchLookup(ctx, numbers, oldest)
		}
		list, err := e.fc.ListOpenPRs(ctx, e.cfg.Owner, e.cfg.Repo, base)
		if err != nil {
			return nil, err
		}
		if first != nil {
			e.lastOpen = len(list)
			first.checked = true
		} else if oldest && (forge.BatchSortRejected(ctx) || len(list) == 0 || list[0].Number != prs[0].Number) {
			// The order changed or the forge ignored or rejected the sort. Do not retry
			// the hint on every poll before the next admission.
			e.openPrefix = nil
		}
		open = make(map[int]forge.PullRequest, len(list))
		for _, pr := range list {
			if _, duplicate := open[pr.Number]; duplicate {
				return nil, fmt.Errorf("duplicate PR #%d in open list", pr.Number)
			}
			if first != nil && pr.Head.Sha == prs[0].Head.Sha && pr.Number != prs[0].Number {
				first.shared = true
			}
			open[pr.Number] = pr
		}
	}
	return func(n int) (forge.PullRequest, error) {
		if pr, ok := open[n]; ok && pr.Head.Sha != "" && pr.Base.Ref != "" && pr.State == "open" && !pr.Merged {
			return pr, nil
		}
		// A fallback read can outlive the scan.
		if first != nil {
			first.checked = false
		}
		return e.getPR(ctx, n)
	}, nil
}

// invalidateStaleActive discards a staged batch whose PR changed or is no
// longer eligible. A head change is re-queued; cancellation or a review-policy
// change is not, so it cannot recreate the batch until the PR becomes ready.
func (e *Engine) invalidateStaleActive(ctx context.Context, a *activeBatch) (bool, error) {
	return e.refreshActive(ctx, a, false)
}

func (e *Engine) refreshActive(ctx context.Context, a *activeBatch, quick bool) (bool, error) {
	a.eligibilityDue = true
	start := e.now()
	var gate admissionGate
	if !quick {
		protection, err := e.fc.ProtectedBranch(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
		if err != nil {
			return false, err
		}
		gate = e.admissionGate(protection, e.logger.With("phase", "staging"))
	}
	get, err := e.batchReader(ctx, a.prs, nil)
	if err != nil {
		return false, err
	}
	for _, staged := range a.prs {
		current, err := get(staged.Number)
		if err != nil {
			return false, err
		}
		if current.State != "open" || current.Base.Ref != e.cfg.Base || current.Merged {
			e.discardIneligibleActive(ctx, a, staged.Number, "closed")
			return true, nil
		}
		if current.Head.Sha != staged.Head.Sha {
			e.requeueChangedActive(ctx, a)
			return true, nil
		}
		if quick {
			continue
		}
		state, err := e.schedule(ctx, current.Number)
		if err != nil {
			return false, err
		}
		if !state.ForHead(current.Head.Sha) {
			e.discardIneligibleActive(ctx, a, staged.Number, "auto-merge cancelled")
			return true, nil
		}
		blocked, reason, err := gate.blocks(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, current)
		if err != nil {
			return false, err
		}
		if blocked {
			e.discardIneligibleActive(ctx, a, staged.Number, reason)
			return true, nil
		}
	}
	a.eligibilityDue = quick
	if !quick {
		a.nextEligibility = start.Add(5 * time.Second)
	}
	return false, nil
}

func (e *Engine) discardIneligibleActive(ctx context.Context, a *activeBatch, pr int, reason string) {
	if e.requeuedTreeNode(ctx, a, "a pinned candidate became ineligible", "re-queued: a pinned candidate became ineligible mid-test") {
		e.observeQueueExit(pr, "ineligible")
		e.batchLogger(a).Info("bisection root torn down after a candidate became ineligible", "event", "root_discarded", "pr", pr, "reason", reason)
		return
	}
	remaining := removeNum(numbersOf(a.prs), pr)
	e.markBatchSuperseded(a, "a candidate became ineligible")
	e.cleanupBatch(ctx, a)
	e.requeue(e.batchLogger(a), "requeued after another PR became ineligible", remaining)
	e.observeQueueExit(pr, "ineligible")
	e.batchLogger(a).Info("active batch discarded after PR became ineligible", "event", "batch_discarded",
		"pr", pr, "reason", reason, "prs", numbersOf(a.prs), "requeued", remaining)
}

func (e *Engine) requeueActiveIfHeadChanged(ctx context.Context, a *activeBatch) (bool, error) {
	return e.checkBatchHeads(ctx, a, nil)
}

func (e *Engine) checkBatchHeads(ctx context.Context, a *activeBatch, first *releaseChecks) (bool, error) {
	get, err := e.batchReader(ctx, a.prs, first)
	if err != nil {
		return false, err
	}
	for _, staged := range a.prs {
		current, err := get(staged.Number)
		if err != nil {
			return false, err
		}
		if current.State == "open" && !current.Merged && (current.Base.Ref != e.cfg.Base || current.Head.Sha != staged.Head.Sha) {
			e.requeueChangedActive(ctx, a)
			return true, nil
		}
	}
	return false, nil
}

func (e *Engine) handleMergeCancellation(ctx context.Context, a *activeBatch, reason string) {
	staged := a.prs[0]
	logger := e.batchLogger(a)
	if e.strikeMergeFailure(staged) {
		logger.Warn("auto-merge repeatedly cancelled", "event", "merge_cancelled", "pr", staged.Number, "head", short(staged.Head.Sha), "head_sha", staged.Head.Sha)
		e.requeue(logger, "requeued after an earlier PR failed to merge", numbersOf(a.prs[1:]))
		e.cleanupBatch(ctx, a)
		e.bounceScheduled(ctx, staged.Schedule, a.runID, a.stagingBranch, staged.Number, staged.Head.Sha, "auto-merge was repeatedly cancelled before the merge completed", "error", a.debugURL)
		return
	}
	e.skipLand(ctx, a, "auto-merge is no longer scheduled")
	e.requeue(logger, "requeued after auto-merge was cancelled", numbersOf(a.prs))
	e.markBatchSuperseded(a, reason)
	e.cleanupBatch(ctx, a)
}

func (e *Engine) readTrees(ctx context.Context, sha string, heads []string) []string {
	reader, ok := e.st.(interface {
		CommitTrees(context.Context, string, []string) ([]string, error)
	})
	if !ok || sha == "" {
		return nil
	}
	trees, err := reader.CommitTrees(ctx, sha, heads)
	if err != nil || len(trees) != len(heads)+1 {
		return nil
	}
	for _, tree := range trees {
		if tree == "" || tree == sha {
			return nil
		}
	}
	return trees
}

func (e *Engine) holdTrees(a *activeBatch, event, reason string, fields ...any) error {
	e.treeHold = fmt.Sprintf("%s: PR #%d: %s", event, a.prs[0].Number, reason)
	e.batchLogger(a).With("event", event, "pr", a.prs[0].Number, "reason", reason).Error("queue held", fields...)
	return errors.New(e.treeHold)
}

// A second PR can inherit a commit-wide success after release. Only
// withdraw a grant linked to this staging attempt, never a legacy status.
func (e *Engine) withdrawShared(ctx context.Context, staged forge.PullRequest, stage string) (bool, error) {
	if !e.cfg.Policy.guardHeads() {
		return false, nil
	}
	if unique, err := e.uniqueHead(ctx, staged, true); err != nil || unique {
		return false, err
	}
	return true, e.withdrawGrant(ctx, staged, stage)
}

func (e *Engine) withdrawGrant(ctx context.Context, staged forge.PullRequest, stage string) error {
	status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, staged.Head.Sha, e.cfg.StatusCtx)
	if err != nil || !ok || !isLandingSuccess(status) || stage == "" || !e.matchesCommitURL(status.TargetURL, stage) {
		return err
	}
	return e.writeWithdrawal(ctx, staged, stage, "pending", "merge queue: release superseded", status.TargetURL)
}

func (e *Engine) writeWithdrawal(ctx context.Context, pr forge.PullRequest, stage, state, desc, target string) error {
	err := e.fc.SetCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, pr.Head.Sha, e.cfg.StatusCtx, state, desc, target)
	if err != nil {
		e.logRevocation(pr, stage, err)
	}
	return err
}

func (e *Engine) logRevocation(pr forge.PullRequest, stage string, err error) {
	e.logger.Error("native merge recovery failed", "event", "merge_recovery_failed", "operation", "revoke",
		"pr", pr.Number, "head_sha", pr.Head.Sha, "staging_sha", stage, "error", logging.Error(err))
}

// uniqueHead checks all targets because commit statuses apply to the SHA.
func (e *Engine) uniqueHead(ctx context.Context, staged forge.PullRequest, detached bool) (bool, error) {
	scan := forge.WithHeadCheck(ctx, staged.Number, staged.Head.Sha)
	open, err := e.fc.ListOpenPRs(scan, e.cfg.Owner, e.cfg.Repo, "")
	if errors.Is(err, forge.ErrSharedHead) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	found := false
	for _, pr := range open {
		if pr.Head.Sha != staged.Head.Sha {
			continue
		}
		// Withdrawal can follow a retarget or closure of the original PR.
		if found || pr.Number != staged.Number || !detached && pr.Base.Ref != e.cfg.Base || pr.Merged || pr.State != "open" {
			return false, nil
		}
		found = true
	}
	return found || detached, nil
}

// Evidence is local to one gate poll. Never carry ownership across merges.
type releaseChecks struct {
	freshGate bool
	checked   bool
	shared    bool
	trees     map[int]string
}

func (e *Engine) stagingTrees(ctx context.Context, rootID string, a *activeBatch) map[int]string {
	heads := make([]string, len(a.prs))
	for i, pr := range a.prs {
		heads[i] = pr.Head.Sha
	}
	trees := e.readTrees(ctx, a.stagingSHA, heads)
	base := e.readTrees(ctx, e.rootAnchor[rootID], nil)
	if trees == nil || base == nil || trees[0] != base[0] {
		// An empty result records a failed lookup. Only nil means untried.
		return map[int]string{}
	}
	tested := make(map[int]string, len(heads))
	for i, pr := range a.prs {
		tested[pr.Number] = trees[i+1]
	}
	return tested
}

// land releases one PR at a time to the forge's scheduled auto-merge worker.
// The next PR is not released until the previous one is observed merged.
// After each release it waits within a bounded grace window for the forge to
// complete the merge, so the whole queue can land within one tick; if the
// merge has not completed by the deadline it returns unresolved and the next
// tick re-checks (nativeMergeTimeout recovery still applies across ticks).
// rootID owns the current base. Inherited leaves keep their original run ID
// for events even after their old root has been retired.
func (e *Engine) land(ctx context.Context, rootID string, a *activeBatch, checks releaseChecks) (resolved bool, merged int, err error) {
	if e.cfg.Policy.VerifyMergeTrees && a.testedTrees == nil && len(a.prs) > 0 {
		if checks.trees == nil {
			checks.trees = e.stagingTrees(ctx, rootID, a)
		}
		if len(checks.trees) == 0 {
			return false, 0, e.holdTrees(a, "merge_tree_unavailable", "cannot verify staging history or base commit with Git")
		}
		a.testedTrees = checks.trees
	}
	var gate admissionGate
	if q := e.labels; q != nil {
		defer q.landing.Store(false)
	}
	for len(a.prs) > 0 {
		if merged > 0 && e.holds.Match(0, "").Held {
			return false, merged, nil
		}
		staged := a.prs[0]
		// Later PRs can still receive their testing labels while this one lands.
		if q := e.labels; q != nil {
			q.mu.Lock()
			q.landing.Store(merged > 0)
			q.supersede(staged.Number)
			if target, ok := q.previous[staged.Number]; ok {
				target.landing = true
				q.previous[staged.Number] = target
			}
			q.mu.Unlock()
		}
		// A full ownership scan can outlive a green attempt or an approval.
		scan := e.cfg.Policy.guardHeads() && a.releasedPR == 0
		shared := checks.shared
		if scan && !checks.checked {
			unique, err := e.uniqueHead(ctx, staged, false)
			if err != nil {
				return false, merged, err
			}
			shared = !unique
		}
		checks.checked, checks.shared = false, false
		// Confirm a completed handoff without rereading its admission rules.
		// If still open, reread after the checks in case it merged meanwhile.
		if a.releasedPR == staged.Number {
			current, err := e.getPR(ctx, staged.Number)
			if err != nil {
				return false, merged, err
			}
			if current.Merged {
				ok, err := e.confirmMerge(ctx, rootID, a, current)
				if err != nil || !ok {
					return stopLanding(merged, err)
				}
				merged++
				continue
			}
			if inherited, err := e.withdrawShared(ctx, staged, a.stagingSHA); err != nil {
				return false, merged, err
			} else if inherited {
				e.retireRelease(ctx, a)
				return true, merged, nil
			}
		}
		if gate.logger == nil || scan {
			protection, err := e.fc.ProtectedBranch(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
			if err != nil {
				return false, merged, err
			}
			gate = e.admissionGate(protection, e.logger.With("phase", "release"))
		}
		var status forge.CommitStatus
		gate.release = &status
		blocked, reason, gateErr := gate.blocks(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, staged)
		// The last checkpoint may predate both delivery and revocation.
		// A fresh test can produce the same staging SHA as a prior timeout.
		since := orNow(a.releasedAt, a.restoredSince).Truncate(time.Second)
		interrupted := !since.IsZero() && e.matchesRevocation(status, a.stagingSHA) &&
			(status.CreatedAt.IsZero() || !status.CreatedAt.Before(since))
		released := interrupted || a.releasedPR == staged.Number || e.releaseStatus(status, a.stagingSHA, a.phaseSince)
		rerun := !blocked && gateErr == nil && !released && (scan || !checks.freshGate || merged > 0)
		var result string
		var runErr error
		if rerun {
			var target forge.RunTarget
			result, runErr = e.runStatus(forge.WithRunTarget(ctx, &target), a)
			if runErr == nil && result == "success" {
				if link, observed := target.URL(result); observed {
					a.debugURL = e.publicRunURL(link, a.stagingSHA)
				}
			}
		}
		// The ownership scan already matched this PR, base and head.
		// Bracket one fresh PR read with both schedule checks, so a
		// retarget or withdrawal during the first lookup still stops release.
		bracket := scan && !shared && merged > 0 && !checks.freshGate && rerun &&
			runErr == nil && result == "success" && !e.cfg.Policy.Dependencies && !isLandingSuccess(status)
		var schedule forge.AutomergeState
		if bracket {
			schedule, err = e.schedule(ctx, staged.Number)
			if err != nil {
				return false, merged, err
			}
		}
		current, err := e.getPR(ctx, staged.Number)
		if err != nil {
			return false, merged, err
		}
		if current.Merged {
			ok, err := e.confirmMerge(ctx, rootID, a, current)
			if err != nil || !ok {
				return stopLanding(merged, err)
			}
			merged++
			continue
		}
		if shared && !released {
			e.requeue(e.batchLogger(a), "requeued after shared head", numbersOf(a.prs))
			e.markBatchSuperseded(a, "head ownership changed before release")
			e.cleanupBatch(ctx, a)
			return true, merged, nil
		}
		if current.State != "open" || current.Base.Ref != e.cfg.Base {
			if released {
				if _, err := e.revokeRelease(ctx, staged, a.stagingSHA, a.phaseSince, true); err != nil {
					return false, merged, err
				}
			}
			e.requeue(e.batchLogger(a), "requeued after an earlier PR left the batch", numbersOf(a.prs[1:]))
			e.markBatchSuperseded(a, "a PR left the batch before landing")
			e.cleanupBatch(ctx, a)
			return true, merged, nil
		}
		if current.Head.Sha != staged.Head.Sha {
			// A decision on the new head must not prevent revocation on the old one.
			ok, err := e.canSkip(ctx, a, staged, true)
			if err != nil {
				return false, merged, err
			}
			if ok {
				if err := e.writeWithdrawal(ctx, staged, a.stagingSHA, "error", "merge queue: PR changed before merge; re-queued", a.debugURL); err != nil {
					return false, merged, err
				}
			}
			if stop, err := e.blockSkipped(ctx, a, current); stop || err != nil {
				return stop, merged, err
			}
			e.skipLand(ctx, a, fmt.Sprintf("head changed from %s to %s", short(staged.Head.Sha), short(current.Head.Sha)))
			nums := numbersOf(a.prs)
			e.history.plan(a.traceID, "revalidation", 0, nums)
			e.requeue(e.batchLogger(a), "requeued after PR head changed", nums)
			e.markBatchSuperseded(a, "a PR head changed before landing")
			e.cleanupBatch(ctx, a)
			return true, merged, nil
		}

		if !bracket {
			schedule, err = e.schedule(ctx, current.Number)
			if err != nil {
				return false, merged, err
			}
		}
		if !schedule.ForHead(staged.Head.Sha) {
			if stop, err := e.blockSkipped(ctx, a, staged); stop || err != nil {
				return stop, merged, err
			}
			e.handleMergeCancellation(ctx, a, "auto-merge was cancelled before landing")
			return true, merged, nil
		}
		replaced := func() (bool, int, error) {
			if released {
				if err := e.withdrawGrant(ctx, staged, a.stagingSHA); err != nil {
					return false, merged, err
				}
			}
			delete(e.mergeStrikes, staged.Number)
			e.requeue(e.batchLogger(a), "schedule changed", numbersOf(a.prs))
			e.markBatchSuperseded(a, "schedule changed")
			e.cleanupBatch(ctx, a)
			return true, merged, nil
		}
		if staged.Schedule.Scheduled && !sameSchedule(staged.Schedule, schedule) {
			return replaced()
		}

		if gateErr == nil && !blocked && e.cfg.Policy.Dependencies {
			reason, gateErr = dependencyBlocker(ctx, e.fc, e.cfg.Owner, e.cfg.Repo, current)
			blocked = reason != ""
		}
		if gateErr != nil {
			return false, merged, gateErr
		}
		if blocked {
			if reason != rejectedHead {
				if stop, err := e.blockSkipped(ctx, a, staged); stop || err != nil {
					return stop, merged, err
				}
				e.skipLand(ctx, a, reason)
			}
			e.requeue(e.batchLogger(a), "requeued after an earlier PR was blocked before landing", numbersOf(a.prs[1:]))
			e.markBatchSuperseded(a, "branch protection changed before landing")
			e.cleanupBatch(ctx, a)
			return true, merged, nil
		}

		if a.releasedPR == 0 && isLandingSuccess(status) && !e.ownsSuccess(status, a.stagingSHA, a.phaseSince, staged.Schedule.UpdatedAt) {
			e.retireRelease(ctx, a)
			return true, merged, nil
		}
		if interrupted && a.releasedPR == 0 && status.CreatedAt.Before(since.Add(time.Second)) {
			// Without a timestamp or within the same provider second, neither
			// replay the grant nor charge a possibly duplicate timeout.
			const reason = "ambiguous timeout revocation"
			e.requeue(e.batchLogger(a), reason, numbersOf(a.prs))
			e.markBatchSuperseded(a, reason)
			e.cleanupBatch(ctx, a)
			return true, merged, nil
		}
		if released && !interrupted && !e.nativeMergeTimedOut(a, staged.Number, status.CreatedAt) {
			return false, merged, nil
		}

		if runErr != nil {
			return false, merged, runErr
		}
		if rerun && result != "success" {
			e.requeue(e.batchLogger(a), "staging checks changed before release", numbersOf(a.prs))
			e.markBatchSuperseded(a, "staging checks changed before release")
			e.cleanupBatch(ctx, a)
			return true, merged, nil
		}
		recheck := !checks.freshGate || released
		if recheck && !bracket {
			// Recovery and dependency lookups require another head check.
			body := current.Body
			current, err = e.getPR(ctx, staged.Number)
			if err != nil {
				return false, merged, err
			}
			if current.Merged || current.State != "open" || current.Base.Ref != e.cfg.Base || current.Head.Sha != staged.Head.Sha || e.cfg.Policy.Dependencies && current.Body != body {
				continue
			}
		}
		if recheck {
			state, err := e.schedule(ctx, staged.Number)
			if err != nil {
				return false, merged, err
			}
			if !state.ForHead(staged.Head.Sha) {
				reason := "auto-merge was cancelled before release"
				if released {
					reason = "auto-merge was cancelled during recovery"
				}
				if stop, err := e.blockSkipped(ctx, a, staged); stop || err != nil {
					return stop, merged, err
				}
				e.handleMergeCancellation(ctx, a, reason)
				return true, merged, nil
			}
			if !sameSchedule(schedule, state) {
				return replaced()
			}
		}
		if released {
			recovery := e.batchLogger(a).With("pr", staged.Number, "head_sha", staged.Head.Sha)
			if !a.timeoutLogged {
				recovery.Warn("native auto-merge timed out", "event", "merge_timeout", "timeout_ms", nativeMergeTimeout.Milliseconds())
				a.timeoutLogged = true
			}
			failed := func(operation string, err error) {
				recovery.Error("native merge recovery failed", "event", "merge_recovery_failed", "operation", operation, "error", logging.Error(err))
			}
			revoked, err := e.revokeRelease(ctx, staged, a.stagingSHA, a.phaseSince, false)
			if err != nil {
				failed("block", err)
				return false, merged, fmt.Errorf("block timed-out auto-merge for PR #%d: %w", staged.Number, err)
			}
			if !revoked {
				e.retireRelease(ctx, a)
				return true, merged, nil
			}
			state, err := e.schedule(ctx, staged.Number)
			if err != nil {
				failed("check_schedule", err)
				return false, merged, err
			}
			if state.Scheduled && !sameSchedule(schedule, state) {
				return replaced()
			}
			if !state.ForHead(staged.Head.Sha) {
				if e.strikeMergeFailure(staged) {
					e.batchLogger(a).Warn("auto-merge repeatedly cancelled during recovery", "event", "merge_cancelled", "pr", staged.Number, "head", short(staged.Head.Sha), "head_sha", staged.Head.Sha)
					e.requeue(e.batchLogger(a), "requeued after an earlier PR failed to merge", numbersOf(a.prs[1:]))
					e.cleanupBatch(ctx, a)
					e.bounceScheduled(ctx, staged.Schedule, a.runID, a.stagingBranch, staged.Number, staged.Head.Sha, "auto-merge was repeatedly cancelled before the merge completed", "error", a.debugURL)
					return true, merged, nil
				}
				recovery.Info("PR skipped during native merge recovery", "event", "pr_skipped", "reason", "auto-merge is no longer scheduled")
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
				e.requeue(e.batchLogger(a), "requeued after auto-merge was cancelled", numbersOf(a.prs))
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
				recovery.Warn("native merge retry limit reached", "event", "merge_recovery_exhausted", "head", short(staged.Head.Sha), "limit", mergeStrikeCap)
				e.requeue(e.batchLogger(a), "requeued after an earlier PR failed to merge", numbersOf(a.prs[1:]))
				e.cleanupBatch(ctx, a)
				e.bounceScheduled(ctx, staged.Schedule, a.runID, a.stagingBranch, staged.Number, staged.Head.Sha,
					"the forge did not complete its scheduled merge after repeated attempts", "error", a.debugURL)
				return true, merged, nil
			}
			nums := numbersOf(a.prs)
			e.history.plan(a.traceID, "landing_recovery", 0, nums)
			e.requeue(e.batchLogger(a), "retrying after forge merge recovery", nums)
			e.markBatchSuperseded(a, "native auto-merge timed out")
			e.cleanupBatch(ctx, a)
			if e.cfg.Policy.ExternalMerger {
				recovery.Info("leaving schedule with external merger", "event", "merge_recovery_external")
				return true, merged, nil
			}
			if err := e.scheduleAutomerge(ctx, current); err != nil {
				failed("schedule", err)
				return false, merged, fmt.Errorf("restore auto-merge for PR #%d: %w", staged.Number, err)
			}
			// Scheduling can race a newer decision on this commit.
			latest, found, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, current.Head.Sha, e.cfg.StatusCtx)
			if err != nil {
				return false, merged, err
			}
			if !found || !e.matchesRevocation(latest, a.stagingSHA) {
				return true, merged, nil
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
				failed("pending", err)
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
			recovery.Info("queue entry restored for a fresh test", "event", "merge_restored")
			return true, merged, nil
		}
		// Recheck the base before each release, even within a single tick.
		if expected := e.rootAnchor[rootID]; expected != "" {
			head, err := e.fc.BranchHead(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
			if err != nil {
				return false, merged, err
			}
			if head != expected {
				nums := numbersOf(a.prs)
				e.history.plan(a.traceID, "base_changed", 0, nums)
				e.requeue(e.batchLogger(a), "requeued after base branch advanced", nums)
				e.markBatchSuperseded(a, "base branch advanced before release")
				e.cleanupBatch(ctx, a)
				return true, merged, nil
			}
		}
		// Persist the green prefix before the forge can merge it. Do this
		// outside the hold reservation so a failed save never reserves a PR.
		if e.cfg.Policy.VerifyMergeTrees || e.cfg.Checkpoint != nil && (a.savedStage != a.stagingSHA || e.trees[rootID] != nil) {
			a.releasedAt = e.now()
			a.releaseTree = a.testedTrees[staged.Number]
			if err := e.saveCheckpoint(ctx); err != nil {
				a.releaseTree, a.releasedAt = "", time.Time{}
				return false, merged, err
			}
		}
		var finish func() error
		if s := e.cfg.Policy.Holds; s != nil {
			finish, err = s.WithContext(ctx).BeginRelease(e.holdQueue(), staged.Number, staged.Head.Sha, a.stagingSHA)
			if finish == nil {
				a.releaseTree, a.releasedAt = "", time.Time{}
				return false, merged, err
			}
		}
		err = e.fc.SetCommitStatus(
			ctx,
			e.cfg.Owner,
			e.cfg.Repo,
			staged.Head.Sha,
			e.cfg.StatusCtx,
			"success",
			landingSuccessDescription,
			e.commitURL(a.stagingSHA),
		)
		if finish != nil && err == nil {
			err = finish()
		}
		if err != nil {
			e.uncertain = a
			e.batchLogger(a).Error("native merge release failed", "event", "merge_release_failed", "operation", "release", "pr", staged.Number, "head_sha", staged.Head.Sha, "error", logging.Error(err))
			return false, merged, err
		}
		a.releasedPR = staged.Number
		a.releasedAt = e.now()
		e.history.mark(a.traceID, staged, false, a.releasedAt)
		e.batchLogger(a).Info("PR released to native auto-merge", "event", "merge_released", "pr", staged.Number, "head_sha", staged.Head.Sha)

		// Wait for the forge to complete the scheduled merge so the
		// whole queue can land within this tick. The merge queue must
		// land in order — we cannot set success on PR N+1 until PR N
		// has merged. Poll within a bounded grace window; if the merge
		// has not completed by the deadline, return unresolved and let
		// the next tick re-check (nativeMergeTimeout recovery still
		// applies across ticks). Bail early if the PR left the
		// mergeable state — it is not likely to succeed.
		get := e.fc.GetPR
		if c, ok := e.fc.(*forge.Client); ok && e.cfg.Policy.VerifyMergeTrees {
			if _, ok := e.st.(*gitops.Stager); ok {
				// The native tree fetch also proves the first parent.
				get = c.GetPRState
			}
		}
		deadline := e.now().Add(nativeMergeGrace)
		for {
			// Count rate limiting and the read itself toward the poll interval.
			started := time.Now()
			current, err = get(ctx, e.cfg.Owner, e.cfg.Repo, staged.Number)
			current, err = e.checkPR(staged.Number, current, err)
			if err != nil {
				e.batchLogger(a).Warn("post-merge check failed", "event", "merge_check_failed", "pr", staged.Number, "head_sha", staged.Head.Sha, "error", logging.Error(err))
				return false, merged, nil
			}
			if current.Merged {
				ok, err := e.confirmMerge(ctx, rootID, a, current)
				if err != nil || !ok {
					return stopLanding(merged, err)
				}
				merged++
				break
			}
			if current.State != "open" || current.Base.Ref != e.cfg.Base || current.Head.Sha != staged.Head.Sha {
				// PR left the mergeable state while we waited; the
				// next tick's preflight will requeue it.
				return false, merged, nil
			}
			if ctx.Err() != nil || !e.now().Before(deadline) {
				// Reasonable effort exhausted; next tick picks it up.
				return false, merged, nil
			}
			select {
			case <-ctx.Done():
				return false, merged, nil
			case <-time.After(nativeMergePoll - time.Since(started)):
			}
		}
	}

	e.cleanupBatch(ctx, a)

	return true, merged, nil
}

func (e *Engine) checkParent(pr forge.PullRequest, expected string) {
	if expected != "" && pr.MergeParentSHA != "" && pr.MergeParentSHA != expected {
		e.logger.Error("cannot verify direct parent of native merge", "event", "merge_parent_mismatch", "verification", "unverified",
			"pr", pr.Number, "head_sha", pr.Head.Sha, "merge_sha", pr.MergeCommitSHA,
			"expected_parent", expected, "actual_parent", pr.MergeParentSHA)
	}
}

type nativeCommit struct {
	parent, tree string
	deadline     time.Time
}

func (e *Engine) verifyNativeTree(ctx context.Context, a *activeBatch, current *forge.PullRequest, expected, want string, got nativeCommit) error {
	parent, tree := got.parent, got.tree
	if st, ok := e.st.(*gitops.Stager); ok {
		if tree == "" {
			// A native commit may not have been visible at the start of the scan.
			read := ctx
			if !got.deadline.IsZero() {
				var cancel context.CancelFunc
				read, cancel = context.WithDeadline(ctx, got.deadline)
				defer cancel()
			}
			var err error
			parent, tree, err = st.NativeCommit(read, current.MergeCommitSHA)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil {
				return e.holdTrees(a, "merge_tree_unavailable", "cannot read the native merge with Git")
			}
		}
		if current.MergeParentSHA != "" && current.MergeParentSHA != parent {
			return e.holdTrees(a, "merge_tree_unavailable", "forge and Git disagree on the native merge first parent")
		}
		current.MergeParentSHA = parent
	}
	if current.MergeParentSHA == "" {
		return e.holdTrees(a, "merge_tree_unavailable", "native merge first parent is missing")
	}
	if expected != "" && current.MergeParentSHA == expected {
		if tree == "" {
			if got := e.readTrees(ctx, current.MergeCommitSHA, nil); got != nil {
				tree = got[0]
			}
		}
		if want == "" || tree == "" {
			return e.holdTrees(a, "merge_tree_unavailable", "cannot read the native merge tree with Git")
		}
		if tree != want {
			return e.holdTrees(a, "merge_tree_mismatch", fmt.Sprintf("tested_tree=%s merged_tree=%s", want, tree),
				"tested_tree", want, "merged_tree", tree)
		}
	}
	return nil
}

var errParentPending = errors.New("waiting for merge parent")

func stopLanding(merged int, err error) (bool, int, error) {
	if err == errParentPending {
		return false, merged, nil
	}
	return err == nil, merged, err
}

// confirmMerge consumes one PR only if the forge merged the staged head
// directly onto the expected base. A different parent means the remaining
// PRs were tested against a different history.
func (e *Engine) confirmMerge(ctx context.Context, rootID string, a *activeBatch, current forge.PullRequest) (bool, error) {
	staged := a.prs[0]
	released, err := e.releasedByShunt(ctx, a, staged)
	if err != nil {
		return false, err
	}
	sameHead := current.Head.Sha == staged.Head.Sha && current.Base.Ref == e.cfg.Base
	var got nativeCommit
	if released {
		// Git reads an immutable commit. Never wait for it before withdrawing
		// an inherited approval or reuse a scan for the next PR.
		st, git := e.st.(*gitops.Stager)
		if git && sameHead && e.cfg.Policy.VerifyMergeTrees && e.cfg.Policy.guardHeads() {
			read, cancel := context.WithCancel(ctx)
			defer cancel()
			var fetch sync.WaitGroup
			fetch.Go(func() {
				if parent, tree, err := st.NativeCommit(read, current.MergeCommitSHA); err == nil {
					got.parent, got.tree = parent, tree
				}
			})
			_, err = e.withdrawShared(ctx, staged, a.stagingSHA)
			if err != nil {
				cancel()
			}
			// An early miss and its retry share the normal post-scan budget.
			got.deadline = time.Now().Add(gitops.CommitReadTimeout)
			fetch.Wait()
			if err == nil {
				err = ctx.Err()
			}
		} else {
			_, err = e.withdrawShared(ctx, staged, a.stagingSHA)
		}
		if err != nil {
			return false, err
		}
	}
	verified := released && sameHead
	expected := e.rootAnchor[rootID]
	if verified && e.cfg.Policy.VerifyMergeTrees {
		if err := e.verifyNativeTree(ctx, a, &current, expected, a.testedTrees[staged.Number], got); err != nil {
			return false, err
		}
	}
	if verified {
		// The PR may become visible before its merge commit. Keep the original
		// release deadline and keep checking for inherited grants meanwhile.
		if expected != "" && current.MergeParentSHA == "" && !e.nativeMergeTimedOut(a, staged.Number, time.Time{}) {
			return false, errParentPending
		}
		e.checkParent(current, expected)
	}
	if !verified || expected == "" || current.MergeCommitSHA == "" || current.MergeParentSHA != expected {
		e.observeQueueExit(staged.Number, "dropped")
		e.requeue(e.batchLogger(a), "requeued after an unexpected merge", numbersOf(a.prs[1:]))
		e.markBatchSuperseded(a, "merge did not match the tested prefix")
		e.cleanupBatch(ctx, a)
		return false, nil
	}
	a.testRuntime = 0 // A partial landing already used the successful gate.
	e.recordLanded(ctx, a, staged)
	if a.traceID != "" {
		now := e.now()
		e.history.mark(a.traceID, current, true, now)
		if len(a.prs) == 1 {
			e.history.finish(a.traceID, "merged", now)
		}
	}
	e.rootAnchor[rootID] = current.MergeCommitSHA
	a.prs = a.prs[1:]
	a.releaseTree = ""
	a.releasedPR = 0
	a.timeoutLogged = false
	a.releasedAt = time.Time{}
	return true, nil
}

func (e *Engine) scheduleAutomerge(ctx context.Context, pr forge.PullRequest) error {
	if e.cfg.Policy.ExternalMerger || pr.State != "open" || pr.Merged || pr.Base.Ref != e.cfg.Base {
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
	// A missing timestamp is not evidence that we delivered this release.
	if releasedAt.IsZero() {
		releasedAt = a.phaseSince
	}
	return !e.now().Before(releasedAt.Add(nativeMergeTimeout))
}

type mergeStrike = checkpoint.MergeStrike

func (e *Engine) strikeMergeFailure(staged forge.PullRequest) bool {
	strike := e.mergeStrikes[staged.Number]
	if strike.SHA != staged.Head.Sha {
		strike = mergeStrike{SHA: staged.Head.Sha}
	}
	strike.Count++
	e.mergeStrikes[staged.Number] = strike
	return strike.Count >= mergeStrikeCap
}

func (e *Engine) recordLanded(ctx context.Context, a *activeBatch, staged forge.PullRequest) {
	if e.labels != nil && staged.Head.Sha != "" {
		e.labels.mu.Lock()
		e.labels.landed[staged.Number] = staged.Head.Sha
		e.labels.mu.Unlock()
	}
	logger := e.batchLogger(a)
	if !a.releasedAt.IsZero() {
		duration := e.now().Sub(a.releasedAt)
		logger = logger.With("duration_ms", duration.Milliseconds())
		if e.cfg.Metrics != nil {
			e.cfg.Metrics.ObserveNativeMergeDuration(e.metricLabels(), duration)
		}
	}
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.IncPRMerge(e.metricLabels())
	}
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
	logger.Info("PR merged", "event", "landed", "pr", staged.Number, "head_sha", staged.Head.Sha)
	e.recordTransition(Transition{
		Kind: "landed", PRs: []int{staged.Number}, StagingBranch: a.stagingBranch,
		RunID: a.runID, LineagePath: a.lineagePath,
		EventID: terminalEventID(a.runID, "landed", []int{staged.Number}),
	})
}

func (e *Engine) releasedByShunt(ctx context.Context, a *activeBatch, staged forge.PullRequest) (bool, error) {
	if a.releasedPR == staged.Number {
		return true, nil
	}
	status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, staged.Head.Sha, e.cfg.StatusCtx)
	if err != nil {
		return false, err
	}
	// A legacy success may need timeout recovery, but cannot prove this merge.
	return ok && e.deliveryMatches(status, a.stagingSHA, a.phaseSince), nil
}

func (e *Engine) deferHead(pr forge.PullRequest) {
	if e.supersededHeads == nil {
		e.supersededHeads = make(map[int]string)
	}
	e.supersededHeads[pr.Number] = pr.Head.Sha
}

// A replaced decision must not block unrelated PRs or be overwritten.
func (e *Engine) retireRelease(ctx context.Context, a *activeBatch) {
	const reason = "release ownership changed"
	e.deferHead(a.prs[0])
	e.batchLogger(a).Warn(reason, "event", "release_superseded", "pr", a.prs[0].Number)
	e.requeue(e.batchLogger(a), reason, numbersOf(a.prs[1:]))
	e.markBatchSuperseded(a, reason)
	e.cleanupBatch(ctx, a)
}

func (e *Engine) canSkip(ctx context.Context, a *activeBatch, pr forge.PullRequest, detached bool) (bool, error) {
	if unique, err := e.uniqueHead(ctx, pr, detached); err != nil || !unique {
		return false, err
	}
	status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, pr.Head.Sha, e.cfg.StatusCtx)
	if err != nil || !ok {
		return !detached || e.cfg.Policy.Holds == nil, err
	}
	if detached && a.releasedPR == pr.Number && isLandingSuccess(status) && strings.TrimSpace(status.TargetURL) == "" {
		return false, errors.New("cannot verify release ownership on previous head: missing status target URL")
	}
	// Before the first release, a legacy status on the original head may
	// have neither a timestamp nor a target. Never apply this to a push.
	if a.releasedPR == 0 && pr.Head.Sha == a.prs[0].Head.Sha && !detached && e.allowLegacyStatus() &&
		status.TargetURL == "" && status.CreatedAt.IsZero() && status.ID == 0 {
		return e.releaseStatus(status, a.stagingSHA, a.phaseSince), nil
	}
	return e.ownsSuccess(status, a.stagingSHA, a.phaseSince, pr.Schedule.UpdatedAt), nil
}

// Keep the batch until the forge acknowledges the withdrawal.
func (e *Engine) blockSkipped(ctx context.Context, a *activeBatch, pr forge.PullRequest) (bool, error) {
	ok, err := e.canSkip(ctx, a, pr, false)
	if err != nil {
		return false, err
	}
	if !ok {
		e.retireRelease(ctx, a)
		return true, nil
	}
	return false, e.writeWithdrawal(ctx, pr, a.stagingSHA, "error", statusDescription("Skipped by merge queue"), a.debugURL)
}

func (e *Engine) matchesRevocation(status forge.CommitStatus, stage string) bool {
	return status.Status == "error" && status.Description == statusDescription("Merge did not complete") && e.matchesCommitURL(status.TargetURL, stage)
}

// Recheck ownership after any repository scan before revoking a success.
func (e *Engine) revokeRelease(ctx context.Context, pr forge.PullRequest, stage string, since time.Time, detached bool) (bool, error) {
	if unique, err := e.uniqueHead(ctx, pr, detached); err != nil || !unique {
		return false, err
	}
	return e.revokeOwnedRelease(ctx, pr, stage, since, detached)
}

func (e *Engine) revokeOwnedRelease(ctx context.Context, pr forge.PullRequest, stage string, since time.Time, detached bool) (bool, error) {
	status, ok, err := e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, pr.Head.Sha, e.cfg.StatusCtx)
	if err != nil || !ok {
		return false, err
	}
	if e.matchesRevocation(status, stage) {
		return true, nil // The previous write succeeded but its response may have been lost.
	}
	if !e.ownsSuccess(status, stage, since, pr.Schedule.UpdatedAt) {
		return false, nil
	}
	err = e.fc.SetCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, pr.Head.Sha, e.cfg.StatusCtx, "error", statusDescription("Merge did not complete"), e.commitURL(stage))
	if detached && err != nil {
		e.logRevocation(pr, stage, err)
	}
	return err == nil, err
}

// A restored schedule can be newer than the original grant. Only stateless
// embedded adapters may need compatibility with statuses without a target.
func (e *Engine) allowLegacyStatus() bool {
	return !e.cfg.Policy.builtInForge && e.cfg.Checkpoint == nil && e.cfg.Policy.Holds == nil
}

func (e *Engine) ownsSuccess(status forge.CommitStatus, stage string, since, scheduled time.Time) bool {
	// A grant received during CI predates the merge phase too. Only recover
	// an unlinked legacy success from before the schedule, at forge precision.
	legacy := status.TargetURL == "" && !status.CreatedAt.IsZero() && status.CreatedAt.Before(since) &&
		status.CreatedAt.Before(scheduled.Truncate(time.Second)) && e.allowLegacyStatus()
	return e.releaseStatus(status, stage, since) && (e.matchesCommitURL(status.TargetURL, stage) || legacy)
}

func (e *Engine) releaseStatus(s forge.CommitStatus, stage string, since time.Time) bool {
	if e.cfg.Policy.VerifyMergeTrees {
		return e.deliveryMatches(s, stage, since)
	}
	return isLandingSuccess(s)
}

func isLandingSuccess(s forge.CommitStatus) bool {
	return s.Status == "success" && s.Description == landingSuccessDescription
}

func (e *Engine) deliveryMatches(s forge.CommitStatus, stage string, since time.Time) bool {
	return stage != "" && isLandingSuccess(s) &&
		e.matchesCommitURL(s.TargetURL, stage) && !s.CreatedAt.Before(since.Truncate(time.Second))
}

func (e *Engine) requeue(logger *slog.Logger, state string, nums []int) {
	if len(nums) > 0 {
		e.enqueueWithState(state, nums)
		logger.Info("batch requeued", "event", "batch_requeued", "prs", nums, "reason", state)
	}
}

func (e *Engine) handleStagingConflict(ctx context.Context, runID, path string, prs []forge.PullRequest, conflictPR int, id, branch string) error {
	nums := numbersOf(prs)
	idx := indexOfNum(nums, conflictPR)
	if idx < 0 {
		return fmt.Errorf("stager reported conflict on PR #%d outside candidate %v", conflictPR, nums)
	}
	if idx == 0 {
		if e.trees[runID] != nil {
			e.markLineage(runID, path, nil, nums[1:])
			// A conflict against a held prefix is valid only if that prefix lands.
			e.holdTreeLeaf(ctx, &activeBatch{
				prs: prs[:1], stagingBranch: branch, traceID: id,
				runID: runID, lineagePath: path + "0",
			}, "conflict")
		} else {
			e.bounceScheduled(ctx, prs[idx].Schedule, runID, "", conflictPR, prs[idx].Head.Sha, "merge conflict while staging the PR", "error", "")
		}
		if len(nums) > 1 {
			rest := append([]int(nil), nums[1:]...)
			e.history.plan(id, "conflict", 2, rest)
			e.requeue(e.logger.With("run_id", runID, "lineage_path", path), "retrying after staging conflict; testing a smaller batch", rest)
		}
		e.logger.Info("batch conflict on first PR", "event", "staging_conflict", "run_id", runID, "lineage_path", path,
			"prs", nums, "conflictPR", conflictPR, "conflict_pr", conflictPR, "requeued", nums[1:])
		return nil
	}

	prefix := append([]int(nil), nums[:idx]...)
	suffix := append([]int(nil), nums[idx:]...)
	if e.trees[runID] != nil {
		e.markLineage(runID, path, prefix, suffix)
	}
	e.history.plan(id, "conflict", 1, prefix)
	e.history.plan(id, "conflict", 2, suffix)
	e.enqueueWithState("retrying after staging conflict; testing a smaller batch", prefix, suffix)
	e.logger.Info("batch conflict split", "event", "staging_conflict", "run_id", runID, "lineage_path", path, "prs", nums, "conflict_pr", conflictPR, "conflictPR", conflictPR, "prefix", prefix, "suffix", suffix)
	return nil
}

func (e *Engine) skipLand(ctx context.Context, a *activeBatch, reason string) {
	num := a.prs[0].Number
	e.logger.Info("PR skipped before merge", "event", "pr_skipped", "pr", num, "reason", reason, "hasRemainder", len(a.prs) > 1)
	e.notifyPR(ctx, num, "", "", "Skipped by merge queue", "shunt skipped this PR before landing because "+reason+". It will be re-tested if it remains queued.", a.debugURL, true, false)
}

// bisectOrBounce: a size-1 failing batch bounces the culprit; a larger batch is
// split in half, with the first half tested next (the good half lands, the
// recursion isolates the bad PR(s)).
// holdTreeLeaf moves a terminal-gate node of a bisection tree out of the
// active list without publishing a source-PR decision; the decision is made
// in queue order by finalizeReadyTree once every descendant is terminal.
func (e *Engine) holdTreeLeaf(ctx context.Context, a *activeBatch, outcome string) bool {
	tree, ok := e.trees[a.runID]
	if !ok {
		return false
	}
	if outcome == "success" && e.cfg.Policy.VerifyMergeTrees {
		// Keep the tested commit reachable until land has read its trees.
		e.removeActive(a)
	} else if outcome != "conflict" {
		e.cleanupBatch(ctx, a)
	}
	if outcome == "success" {
		tree.accepted = append(tree.accepted, a.prs...)
	}
	tree.held = append(tree.held, heldLeaf{batch: a, outcome: outcome})
	sort.Slice(tree.held, func(i, j int) bool {
		return tree.held[i].batch.prs[0].Number < tree.held[j].batch.prs[0].Number
	})
	e.batchLogger(a).Info("batch held for finalization", "event", "held", "prs", numbersOf(a.prs), "status", outcome)
	e.recordTransition(Transition{
		Kind: "held", PRs: numbersOf(a.prs), StagingBranch: a.stagingBranch,
		RunID: a.runID, LineagePath: a.lineagePath, Reason: outcome,
	})
	return true
}

// treeHasUnresolvedNode reports whether any candidate under runID is still
// awaiting a gate result — staged in e.active, or waiting in e.pending. A tree
// is ready to finalize exactly when this is false. It is derived on every read
// rather than tracked as a counter so that no batch-removal path (a missing
// gate, a requeue, a supersede) can strand a root by forgetting to decrement.
func (e *Engine) treeHasUnresolvedNode(runID string) bool {
	return e.unresolvedNodeCount(runID) > 0
}

func (e *Engine) unresolvedNodeCount(runID string) int {
	n := 0
	for _, a := range e.active {
		if a.runID == runID {
			n++
		}
	}
	for _, node := range e.pending {
		if len(node) > 0 && e.lineageRunID[node[0]] == runID {
			n++
		}
	}
	return n
}

// finalizeReadyTree performs one ordered source-PR decision only after every
// descendant has produced terminal gate evidence.
func (e *Engine) finalizeReadyTree(ctx context.Context) (bool, error) {
	for runID, tree := range e.trees {
		if e.treeHasUnresolvedNode(runID) {
			continue
		}
		if tree.cursor == len(tree.held) {
			delete(e.trees, runID)
			delete(e.rootAnchor, runID)
			return true, nil
		}
		leaf := tree.held[tree.cursor]
		if leaf.batch.releasedPR == 0 && e.holds.Match(0, "").Held {
			continue
		}
		// A released PR may have just moved the base. Let land verify its
		// merge before deciding whether the remaining evidence is stale.
		if anchor := e.rootAnchor[runID]; anchor != "" && leaf.batch.releasedPR == 0 {
			head, err := e.fc.BranchHead(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
			if err != nil {
				return false, err
			}
			if head != anchor {
				e.reRootFinalizationSuffix(ctx, runID, tree, "base branch advanced during finalization")
				return true, nil
			}
		}
		if leaf.outcome == "success" {
			remaining := len(leaf.batch.prs)
			resolved, merged, err := e.land(ctx, runID, leaf.batch, releaseChecks{})
			if err != nil {
				return false, err
			}
			if !resolved {
				return true, nil
			}
			if merged != remaining {
				// land already handled this leaf. Later leaves depend on
				// every PR in it, including any skipped or replaced head.
				tree.cursor++
				e.reRootFinalizationSuffix(ctx, runID, tree, "incomplete merge prefix")
				return true, nil
			}
		} else if leaf.outcome == "conflict" {
			pr := leaf.batch.prs[0]
			e.bounceScheduled(ctx, pr.Schedule, runID, "", pr.Number, pr.Head.Sha, "merge conflict while staging the PR", "error", "")
		} else {
			staged := leaf.batch.prs[0]
			if held, err := e.quarantine(ctx, leaf.batch, leaf.outcome); err != nil {
				return false, err
			} else if held {
				tree.cursor++
				return true, nil
			}
			e.bounceScheduled(ctx, staged.Schedule, leaf.batch.runID, leaf.batch.stagingBranch, staged.Number, staged.Head.Sha,
				fmt.Sprintf("merge-queue gate **%s**", leaf.outcome), gateOutcomeStatus(leaf.outcome), leaf.batch.debugURL)
		}
		tree.cursor++
		return true, nil
	}
	return false, nil
}

// Re-test only the unprocessed suffix. Completed actions are irreversible.
func (e *Engine) reRootFinalizationSuffix(ctx context.Context, runID string, tree *bisectionTree, reason string) {
	suffix := map[int]bool{}
	for _, leaf := range tree.held[tree.cursor:] {
		for _, pr := range leaf.batch.prs {
			suffix[pr.Number] = true
		}
		e.deleteStagingBranch(ctx, leaf.batch.stagingBranch, leaf.batch.stagingSHA)
		e.recordTransition(Transition{Kind: "bisected", StagingBranch: leaf.batch.stagingBranch, RunID: runID, LineagePath: leaf.batch.lineagePath})
	}
	nums := make([]int, 0, len(suffix))
	for n := range suffix {
		nums = append(nums, n)
	}
	sort.Ints(nums)

	delete(e.trees, runID)
	delete(e.rootAnchor, runID)
	e.recordTransition(Transition{
		Kind: "root_invalidated", PRs: nums, RunID: runID,
		Reason:  reason,
		EventID: terminalEventID(runID, "root_invalidated", nums),
	})
	e.logger.Warn("re-queuing finalization suffix", "event", "root_invalidated", "reason", reason,
		"run_id", runID, "runID", runID, "suffix", nums)
	if len(nums) > 0 {
		e.requeue(e.logger.With("run_id", runID), "re-queued: "+reason, nums)
	}
}

func (e *Engine) bisectOrBounce(ctx context.Context, a *activeBatch, status string) (bool, error) {
	nums := numbersOf(a.prs)
	if len(nums) == 1 {
		if e.holdTreeLeaf(ctx, a, status) {
			return true, nil
		}
		held, err := e.quarantine(ctx, a, status)
		if err != nil {
			return false, err
		}
		e.cleanupBatch(ctx, a)
		if held {
			return true, nil
		}
		bounced := e.bounceScheduled(ctx, a.prs[0].Schedule, a.runID, a.stagingBranch, nums[0], a.prs[0].Head.Sha, fmt.Sprintf("merge-queue gate **%s**", status), gateOutcomeStatus(status), a.debugURL)
		return bounced, nil
	}
	mid := len(nums) / 2
	first := append([]int(nil), nums[:mid]...)
	second := append([]int(nil), nums[mid:]...)
	if _, ok := e.trees[a.runID]; !ok {
		e.trees[a.runID] = &bisectionTree{
			results:  map[string]string{a.exactKey: status},
			gateSHAs: map[string]string{a.exactKey: a.stagingSHA},
		}
	}
	e.cleanupBatch(ctx, a)
	e.history.finish(a.traceID, "split", e.now())
	source := e.splitSource(a)
	e.history.plan(source, "split", 1, first)
	e.history.plan(source, "split", 2, second)
	e.markBisectOrigins(first[0], second[0])
	e.markLineage(a.runID, a.lineagePath, first, second)
	e.enqueueWithState("retrying after gate "+status+"; isolating the batch", first, second)
	e.batchLogger(a).Info("batch failed; bisecting", "event", "bisected", "prs", nums, "status", status, "first", first, "second", second,
		"first_path", e.lineage[first[0]], "second_path", e.lineage[second[0]],
		"stagingBranch", a.stagingBranch, "firstPath", e.lineage[first[0]], "secondPath", e.lineage[second[0]])
	e.recordTransition(Transition{
		Kind: "bisected", PRs: nums, StagingBranch: a.stagingBranch,
		RunID: a.runID, LineagePath: a.lineagePath,
	})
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

func (e *Engine) bounce(ctx context.Context, runID string, num int, expectedHeadSHA, reason, statusState, debugURL string) bool {
	return e.bounceFrom(ctx, runID, "", num, expectedHeadSHA, reason, statusState, debugURL)
}

// bounceFrom is bounce with the batch's staging branch attached to the
// resulting Transition, when the caller has one (every caller does, except
// the missing-gate-retries path which has already torn its batch down).
func (e *Engine) bounceFrom(ctx context.Context, runID, stagingBranch string, num int, expectedHeadSHA, reason, statusState, debugURL string) bool {
	return e.bounceScheduled(ctx, forge.AutomergeState{}, runID, stagingBranch, num, expectedHeadSHA, reason, statusState, debugURL)
}

func (e *Engine) bounceScheduled(ctx context.Context, expected forge.AutomergeState, runID, stagingBranch string, num int, expectedHeadSHA, reason, statusState, debugURL string) bool {
	pr, err := e.getPR(ctx, num)
	if err == nil {
		if pr.State != "open" || pr.Merged || pr.Base.Ref != e.cfg.Base {
			e.observeQueueExit(num, "dropped")
			return false
		}
		if expectedHeadSHA != "" && pr.Head.Sha != expectedHeadSHA {
			e.requeue(e.logger.With("run_id", runID, "staging_branch", stagingBranch), "requeued after PR head changed", []int{num})
			return false
		}
	}
	if err == nil && e.cfg.Policy.guardHeads() {
		var unique bool
		unique, err = e.uniqueHead(ctx, pr, false)
		if err == nil && !unique {
			e.observeQueueExit(num, "dropped")
			return false
		}
	}
	// A timeout can leave our own revocation on the head. Pin its ID before
	// publishing the rejection so a retry cannot replace a later decision.
	var prior forge.CommitStatus
	var found bool
	if err == nil {
		var scheduled bool
		if e.cfg.Policy.ExternalMerger || expected.Scheduled {
			var state forge.AutomergeState
			state, err = e.schedule(ctx, num)
			scheduled = state.ForHead(pr.Head.Sha)
			if err == nil && expected.Scheduled && !sameSchedule(expected, state) {
				delete(e.mergeStrikes, num)
				return false
			}
		}
		// A different staging attempt may have released this head during CI.
		if err == nil {
			prior, found, err = e.fc.LatestCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, pr.Head.Sha, e.cfg.StatusCtx)
			if err == nil && found && isLandingSuccess(prior) {
				e.deferHead(pr)
				return false
			}
		}
		if err == nil && !e.cfg.Policy.ExternalMerger {
			scheduled, err = e.fc.CancelAutomerge(ctx, e.cfg.Owner, e.cfg.Repo, num)
		}
		if err == nil && !scheduled {
			e.observeQueueExit(num, "dropped")
			return false
		}
	}
	if err != nil {
		e.logger.Warn("could not confirm queue removal", "event", "queue_removal_failed", "pr", num, "run_id", runID, "staging_branch", stagingBranch, "head_sha", expectedHeadSHA, "error", logging.Error(err))
		e.requeue(e.logger.With("run_id", runID, "staging_branch", stagingBranch), "rechecking queue membership after a forge error", []int{num})
		return false
	}
	e.notifyPR(ctx, num, pr.Head.Sha, statusState, "Bounced from merge queue", "shunt rejected this PR from the merge queue: "+reason+".", debugURL, true, true)
	if e.pendingRejections[pr.Head.Sha] != "" && (!found || prior.ID > 0 && prior.Status != "success") {
		if e.rejectionStatusIDs == nil {
			e.rejectionStatusIDs = make(map[string]int64)
		}
		e.rejectionStatusIDs[pr.Head.Sha] = prior.ID
	}
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.IncBounce(e.metricLabels())
	}
	e.observeQueueExit(num, "bounced")
	e.logger.Info("PR bounced", "event", "bounced", "pr", num, "run_id", runID, "staging_branch", stagingBranch, "head_sha", expectedHeadSHA, "reason", reason)
	t := Transition{Kind: "bounced", PRs: []int{num}, StagingBranch: stagingBranch, Reason: reason, RunID: runID}
	if runID != "" {
		// Only a root-scoped bounce gets a stable de-dup id. The rootless
		// staging-conflict bounce has no unique key (the same PR can conflict
		// in successive attempts), so it stays non-idempotent — acceptable
		// because it drives no merge counter.
		t.EventID = terminalEventID(runID, "bounced", []int{num})
	}
	e.recordTransition(t)
	return true
}

// A paused gate keeps its staging ref and the rest of its bisection tree.
// Exclude these PRs from fresh admission without recording a queue exit.
func (e *Engine) reservedPRs() map[int]bool {
	reserved := make(map[int]bool)
	for _, a := range e.active {
		for _, pr := range a.prs {
			reserved[pr.Number] = true
		}
	}
	for _, tree := range e.trees {
		for _, leaf := range tree.held[tree.cursor:] {
			for _, pr := range leaf.batch.prs {
				reserved[pr.Number] = true
			}
		}
	}
	for _, cand := range e.pending {
		for _, n := range cand {
			reserved[n] = true
		}
	}
	return reserved
}

func (e *Engine) paused(runID string) bool {
	for _, a := range e.active {
		if a.runID == runID && a.phase == "gate_exhausted" {
			return true
		}
	}
	return false
}

// A speculative sibling can occupy a test slot while waiting for the
// paused prefix. It cannot release a PR or block that prefix's rerun.
func (e *Engine) hasRunnableRoot() bool {
	return slices.ContainsFunc(e.active, func(a *activeBatch) bool {
		return a.phase != "gate_exhausted" && !e.paused(a.runID)
	})
}

func (e *Engine) runningBatches() int {
	n := 0
	for _, a := range e.active {
		if a.phase != "gate_exhausted" && (a.outcome == "" || !e.paused(a.runID)) {
			n++
		}
	}
	return n
}

// Keep paused siblings in the checkpoint, outside the runnable frontier.
func (e *Engine) nextRunnable() bool {
	for i, cand := range e.pending {
		if !e.paused(e.lineageRunID[cand[0]]) {
			copy(e.pending[1:i+1], e.pending[:i])
			e.pending[0] = cand
			return true
		}
	}
	return false
}

func (e *Engine) activeLimit() int {
	if e.cfg.BisectFanout > 0 {
		return e.cfg.BisectFanout
	}
	return 1
}

// frontierKeyVersion is bumped whenever the meaning of an exact key changes,
// so a key written by an older engine can never be mistaken for a current one.
// v1 was PR head SHAs only; v2 adds the base anchor and merge style.
const frontierKeyVersion = 2

// exactKey identifies one gate result.
// It includes the base anchor, merge style, and ordered PR heads.
// Results with different keys are independent.
func (e *Engine) exactKey(anchor string, prs []forge.PullRequest) string {
	parts := make([]string, 0, len(prs)+3)
	parts = append(parts, "v"+strconv.Itoa(frontierKeyVersion), anchor, e.cfg.MergeStyle)
	for _, pr := range prs {
		parts = append(parts, pr.Head.Sha)
	}
	return strings.Join(parts, "\x1f")
}

// ensureRootAnchor pins, once per root, the base branch's commit SHA. Every
// staged integration and exact key under that root is scoped to it.
func (e *Engine) ensureRootAnchor(ctx context.Context, runID string) (string, error) {
	if a := e.rootAnchor[runID]; a != "" {
		return a, nil
	}
	head, err := e.fc.BranchHead(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
	if err != nil {
		return "", fmt.Errorf("read base anchor for %q: %w", e.cfg.Base, err)
	}
	if e.rootAnchor == nil {
		e.rootAnchor = map[string]string{}
	}
	e.rootAnchor[runID] = head
	return head, nil
}

// unresolvedEarlier returns, in PR order, the candidate PRs of every active
// batch of runID whose first PR is left of beforePR. These are the earlier
// nodes a speculatively-staged node is racing ahead of; assuming they all pass
// gives the single most likely accumulator for the speculative integration.
func (e *Engine) unresolvedEarlier(runID string, beforePR int) []forge.PullRequest {
	var out []forge.PullRequest
	for _, a := range e.active {
		if a.runID == runID && len(a.prs) > 0 && a.prs[0].Number < beforePR {
			out = append(out, a.prs...)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Number < out[j].Number })
	return out
}

// stagingBranchFor names a staging branch for a batch at a known point in the
// bisection tree. Callers pass the run this batch belongs to and its path.

func (e *Engine) stagingBranchFor(runID, path string) string {
	e.stagingSeq++
	return fmt.Sprintf("%s-%s-%d-%s", e.cfg.StagingBranch, runID, e.stagingSeq, path)
}

// Keep pending work and its lineage intact until staging has a decision.
func (e *Engine) dequeueCandidate() {
	first := e.pending[0][0]
	delete(e.gateRetries, first)
	e.pending = e.pending[1:]
	delete(e.lineage, first)
	delete(e.lineageRunID, first)
}

func (e *Engine) lineageFor(cand []int) (string, string) {
	if len(cand) > 0 {
		if path, ok := e.lineage[cand[0]]; ok {
			runID := e.lineageRunID[cand[0]]
			return runID, path
		}
	}
	// The run id must be unique per root attempt, not merely per instant: a
	// batch restacked because a PR head changed is a fresh root, and if it
	// reused the name the gate status for the previous branch would still be
	// attached to it. stagingSeq is monotonic over the engine's lifetime, so
	// pairing it with the clock keeps roots distinct even when two are staged
	// within the same nanosecond — which is exactly what happens under
	// BisectFanout > 1, and in tests with a frozen clock.
	e.runID = fmt.Sprintf("%d-%d", e.now().UnixNano(), e.stagingSeq)
	return e.runID, "r"
}

// markLineage records the path each half of a split will stage under, keyed by
// its first PR number so startNext can find it. Called before the halves are
// enqueued.
func (e *Engine) markLineage(runID, parentPath string, halves ...[]int) {
	if e.lineage == nil {
		e.lineage = map[int]string{}
	}
	if e.lineageRunID == nil {
		e.lineageRunID = map[int]string{}
	}
	if parentPath == "" {
		parentPath = "r"
	}
	for i, half := range halves {
		if len(half) == 0 {
			continue
		}
		e.lineage[half[0]] = fmt.Sprintf("%s%d", parentPath, i)
		e.lineageRunID[half[0]] = runID
	}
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
		for _, num := range cand {
			e.requeueStates[num] = state
		}
	}
	e.enqueue(cands...)
}

func (e *Engine) outstandingRelease() *activeBatch {
	for _, a := range e.active {
		if a.releasedPR != 0 {
			return a
		}
	}
	return nil
}

func (e *Engine) readyToResolve(a *activeBatch) bool {
	if released := e.outstandingRelease(); released != nil {
		return released == a
	}
	first := firstPR(a.prs)
	for _, cand := range e.pending {
		if len(cand) > 0 && cand[0] < first && !e.paused(e.lineageRunID[cand[0]]) {
			return false
		}
	}
	for _, other := range e.active {
		if other != a && firstPR(other.prs) < first && (other.runID == a.runID || !e.paused(other.runID)) {
			return false
		}
	}
	return true
}

// requeuedTreeNode intercepts a requeue/eviction that targets a live bisection
// node. Detaching a node from its tree without accounting for it would leave
// the root waiting forever on a slot nothing will fill. A candidate whose
// evidence is now in doubt invalidates the whole immutable root, so tear it
// down and re-queue every candidate as a fresh root. Returns true when it
// handled the batch.
func (e *Engine) requeuedTreeNode(ctx context.Context, a *activeBatch, reason, state string) bool {
	if a.runID == "" {
		return false
	}
	if _, ok := e.trees[a.runID]; !ok {
		return false
	}
	e.tearDownAndRequeueRoot(ctx, a.runID, reason, state)
	return true
}

func (e *Engine) freeSlotForEarlierPending(ctx context.Context) {
	if e.runningBatches() < e.activeLimit() || !e.nextRunnable() {
		return
	}
	earliestPending := e.pending[0][0]
	idx := -1
	latest := -1
	for i, a := range e.active {
		// A live bisection node must finish; do not evict it for a
		// newly-arrived earlier candidate.
		if _, inTree := e.trees[a.runID]; a.phase == "gate_exhausted" || inTree && a.runID != "" {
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
	e.markBatchSuperseded(a, "an earlier queue entry took the staging slot")
	e.cleanupBatch(ctx, a)
	nums := numbersOf(a.prs)
	e.history.plan(a.traceID, "queue_order", 0, nums)
	e.requeue(e.batchLogger(a).With("earlier", e.pending[0]), "requeued; waiting for an earlier queue entry", nums)
}

func (e *Engine) requeueStaleActive(ctx context.Context, a *activeBatch) {
	if e.requeuedTreeNode(ctx, a, "base branch advanced", "re-queued: base branch advanced mid-test") {
		return
	}
	e.markBatchSuperseded(a, "base branch advanced")
	e.cleanupBatch(ctx, a)
	nums := numbersOf(a.prs)
	e.history.plan(a.traceID, "base_changed", 0, nums)
	e.requeue(e.batchLogger(a), "requeued after base branch advanced", nums)
}

func (e *Engine) requeueChangedActive(ctx context.Context, a *activeBatch) {
	if e.requeuedTreeNode(ctx, a, "a pinned candidate changed", "re-queued: a pinned candidate changed mid-test") {
		return
	}
	e.markBatchSuperseded(a, "a PR head changed")
	e.cleanupBatch(ctx, a)
	nums := numbersOf(a.prs)
	e.history.plan(a.traceID, "revalidation", 0, nums)
	e.requeue(e.batchLogger(a), "requeued after PR head changed", nums)
}

// markBatchSuperseded records that a staging attempt ended without a source
// decision because its candidates will be tested again. The transition lets
// callers retire the old staging row instead of leaving it as running.
// `superseded` means "this attempt was replaced", not "a PR failed".
func (e *Engine) markBatchSuperseded(a *activeBatch, reason string) {
	if a.stagingBranch == "" {
		return
	}
	// Only count measured execution for successful gates that released no PR.
	if a.outcome == "success" && a.testRuntime > 0 && a.releasedAt.IsZero() && e.cfg.Metrics != nil {
		e.cfg.Metrics.ObserveCost(e.metricLabels(), "wasted", a.testRuntime)
		a.testRuntime = 0
	}
	if e.logger.Enabled(context.Background(), slog.LevelDebug) {
		e.batchLogger(a).Debug("staging attempt replaced", "event", "node_superseded", "prs", numbersOf(a.prs), "reason", reason)
	}
	e.recordTransition(Transition{
		Kind: "node_superseded", PRs: numbersOf(a.prs), StagingBranch: a.stagingBranch,
		RunID: a.runID, LineagePath: a.lineagePath, Reason: reason,
	})
}

// supersedeSpeculative discards a fanout-staged bisection node whose gate ran
// against an accumulator the resolved frontier no longer matches, and re-queues
// the same node — keeping its run id and lineage path — so it re-stages on the
// correct baseline. tree.open is untouched: the node still exists, unresolved.
// A matching exact-key result already in tree.results is reused by startNext.
func (e *Engine) supersedeSpeculative(ctx context.Context, a *activeBatch) {
	first := a.prs[0].Number
	e.history.finish(a.traceID, "superseded", e.now())
	e.markBatchSuperseded(a, "speculative prefix changed")
	e.cleanupBatch(ctx, a)
	if e.lineage == nil {
		e.lineage = map[int]string{}
	}
	if e.lineageRunID == nil {
		e.lineageRunID = map[int]string{}
	}
	e.lineage[first] = a.lineagePath
	e.lineageRunID[first] = a.runID
	nums := numbersOf(a.prs)
	e.history.plan(e.splitSource(a), "speculative_superseded", 0, nums)
	e.requeue(e.batchLogger(a), "re-staged on the resolved frontier baseline", nums)
	e.batchLogger(a).Info("speculative batch superseded; re-staging on resolved baseline", "event", "node_superseded",
		"prs", numbersOf(a.prs), "path", a.lineagePath)
	if e.cfg.Metrics != nil {
		e.cfg.Metrics.IncSpeculativeSuperseded(e.metricLabels())
	}
}

func (e *Engine) requeueStaleActives(ctx context.Context) {
	for _, a := range append([]*activeBatch(nil), e.active...) {
		if a.baseGen != e.baseGen && !e.paused(a.runID) {
			e.requeueStaleActive(ctx, a)
		}
	}
}

// invalidateAdvancedRoots checks each testing root against its base anchor.
// Shunt discards a root when the base changed. It requeues the root candidates.
// Shunt does not publish a source decision during this operation.
// A root in finalization has no unresolved nodes. Its base can move after a
// Shunt merge.
func (e *Engine) invalidateAdvancedRoots(ctx context.Context) (bool, error) {
	testing := map[string]bool{}
	for runID := range e.trees {
		if e.treeHasUnresolvedNode(runID) {
			testing[runID] = true
		}
	}
	for _, a := range e.active {
		if a.runID != "" && e.trees[a.runID] == nil && a.releasedPR == 0 {
			testing[a.runID] = true
		}
	}
	if len(testing) == 0 {
		return false, nil
	}
	head, err := e.fc.BranchHead(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
	if err != nil {
		return false, err
	}
	for runID := range testing {
		if e.paused(runID) {
			continue
		}
		anchor := e.rootAnchor[runID]
		if anchor == "" || anchor == head {
			continue
		}
		e.tearDownAndRequeueRoot(ctx, runID, "base branch advanced",
			"re-queued: base branch advanced mid-test")
		return true, nil // one root per tick; re-observe on the next reconcile
	}
	return false, nil
}

// invalidateRootsOnCandidateChange checks every pinned candidate of a
// still-testing root — accepted, held, AND the ones currently staged in an
// active bisection node — for a head change, close, or merge. Any such change
// invalidates the immutable root's evidence; reRootPreservingPrefix carries the
// longest independently evidenced prefix into a successor, or the whole root is
// torn down. Covering the active nodes here is what keeps a mid-test push from
// falling through to requeueChangedActive, which would strand the tree.
//
// The GetPR sweep costs one call per distinct pinned candidate per reconcile.
// That is the design's "revalidate every pinned root candidate on each
// reconcile"; a root with no held leaves and one active node sweeps one PR.
func (e *Engine) invalidateRootsOnCandidateChange(ctx context.Context) (bool, error) {
	for runID := range e.trees {
		if !e.treeHasUnresolvedNode(runID) {
			continue // finalizing: acknowledged actions are irreversible facts
		}
		tree := e.trees[runID]
		pinned := map[int]string{}
		for _, pr := range tree.accepted {
			pinned[pr.Number] = pr.Head.Sha
		}
		for _, leaf := range tree.held {
			for _, pr := range leaf.batch.prs {
				pinned[pr.Number] = pr.Head.Sha
			}
		}
		for _, a := range e.active {
			if a.runID == runID {
				for _, pr := range a.prs {
					pinned[pr.Number] = pr.Head.Sha
				}
			}
		}
		// Lowest changed PR number wins: the preserved prefix is everything
		// strictly to its left.
		changed := 0
		for num, sha := range pinned {
			cur, err := e.getPR(ctx, num)
			if err != nil {
				return false, err
			}
			if cur.State != "open" || cur.Merged || cur.Base.Ref != e.cfg.Base || cur.Head.Sha != sha {
				if changed == 0 || num < changed {
					changed = num
				}
			}
		}
		if changed == 0 {
			continue
		}
		e.logger.Warn("root invalidated: a pinned candidate changed", "event", "candidate_changed",
			"run_id", runID, "runID", runID, "pr", changed)
		if !e.reRootPreservingPrefix(ctx, runID, changed) {
			e.tearDownAndRequeueRoot(ctx, runID, "a pinned candidate changed",
				"re-queued: a pinned candidate changed mid-test")
		}
		return true, nil
	}
	return false, nil
}

// reRootPreservingPrefix handles a pinned-candidate change by carrying the
// longest queue-order prefix of held decisions that is provably independent of
// the changed candidate into a successor root, and re-resolving only the suffix
// from the changed candidate onward. A held leaf is independent iff every PR in
// it is strictly left of `changed` — a successful group is indivisible, so a
// change inside one discards the whole group. Returns false when nothing can be
// preserved, leaving the caller to tear the whole root down.
//
// The successor keeps the predecessor's base anchor (a candidate change is not
// a base change) and its own held/accepted evidence, but starts a fresh
// outcome cache and owns finalization for the whole resulting queue. Inherited
// leaves keep their original run id for audit.
func (e *Engine) reRootPreservingPrefix(ctx context.Context, oldRunID string, changed int) bool {
	tree := e.trees[oldRunID]
	if tree == nil {
		return false
	}
	maxPR := func(prs []forge.PullRequest) int {
		m := 0
		for _, pr := range prs {
			if pr.Number > m {
				m = pr.Number
			}
		}
		return m
	}

	var preserved []heldLeaf
	for _, leaf := range tree.held { // tree.held is kept sorted by first PR
		if maxPR(leaf.batch.prs) < changed {
			preserved = append(preserved, leaf)
			continue
		}
		break
	}
	if len(preserved) == 0 {
		return false
	}

	// Suffix: every still-pinned PR from the changed candidate onward, plus
	// active batches and pending nodes of this root. resolve() drops the ones
	// that are no longer eligible (including a withdrawn `changed`).
	suffix := map[int]bool{}
	var preservedAccepted []forge.PullRequest
	for _, leaf := range preserved {
		if leaf.outcome == "success" {
			preservedAccepted = append(preservedAccepted, leaf.batch.prs...)
		}
	}
	for _, leaf := range tree.held[len(preserved):] {
		for _, pr := range leaf.batch.prs {
			suffix[pr.Number] = true
		}
		e.deleteStagingBranch(ctx, leaf.batch.stagingBranch, leaf.batch.stagingSHA)
		e.recordTransition(Transition{Kind: "bisected", StagingBranch: leaf.batch.stagingBranch, RunID: oldRunID, LineagePath: leaf.batch.lineagePath})
	}
	for _, a := range append([]*activeBatch(nil), e.active...) {
		if a.runID == oldRunID {
			for _, pr := range a.prs {
				suffix[pr.Number] = true
			}
			e.recordTransition(Transition{Kind: "bisected", StagingBranch: a.stagingBranch, RunID: oldRunID, LineagePath: a.lineagePath})
			e.cleanupBatch(ctx, a)
		}
	}
	var keptPending [][]int
	for _, node := range e.pending {
		if len(node) > 0 && e.lineageRunID[node[0]] == oldRunID {
			for _, n := range node {
				suffix[n] = true
			}
			delete(e.gateRetries, node[0])
			delete(e.lineage, node[0])
			delete(e.lineageRunID, node[0])
			delete(e.bisectOrigins, node[0])
			continue
		}
		keptPending = append(keptPending, node)
	}
	e.pending = keptPending

	suffixNums := make([]int, 0, len(suffix))
	for n := range suffix {
		suffixNums = append(suffixNums, n)
	}
	sort.Ints(suffixNums)

	anchor := e.rootAnchor[oldRunID] // a candidate change does not move the base
	newRunID := fmt.Sprintf("%d-%d-s", e.now().UnixNano(), e.stagingSeq)
	delete(e.trees, oldRunID)
	delete(e.rootAnchor, oldRunID)
	e.trees[newRunID] = &bisectionTree{
		accepted: preservedAccepted,
		held:     preserved,
		results:  map[string]string{},
		gateSHAs: map[string]string{},
	}
	e.rootAnchor[newRunID] = anchor

	if e.lineage == nil {
		e.lineage = map[int]string{}
	}
	if e.lineageRunID == nil {
		e.lineageRunID = map[int]string{}
	}
	if len(suffixNums) > 0 {
		e.lineage[suffixNums[0]] = "r"
		e.lineageRunID[suffixNums[0]] = newRunID
		e.requeue(e.logger.With("run_id", newRunID, "lineage_path", "r"), "re-resolved suffix after a pinned candidate changed", suffixNums)
	}
	// With no suffix the successor has no unresolved node, so
	// treeHasUnresolvedNode reports it ready and finalizeReadyTree runs it out
	// on the next pass.

	e.recordTransition(Transition{
		Kind: "root_invalidated", PRs: suffixNums, RunID: oldRunID,
		Reason:  "a pinned candidate changed; prefix preserved",
		EventID: terminalEventID(oldRunID, "root_invalidated", suffixNums),
	})
	e.logger.Info("root re-rooted with preserved prefix", "event", "root_replaced",
		"run_id", newRunID, "oldRunID", oldRunID, "newRunID", newRunID,
		"preservedLeaves", len(preserved), "suffix", suffixNums)
	return true
}

func (e *Engine) tearDownAndRequeueRoot(ctx context.Context, runID, reason, requeueState string) {
	var nums []int
	seen := map[int]bool{}
	add := func(ns ...int) {
		for _, n := range ns {
			if !seen[n] {
				seen[n] = true
				nums = append(nums, n)
			}
		}
	}

	var toClean []*activeBatch
	for _, a := range e.active {
		if a.runID == runID {
			toClean = append(toClean, a)
			add(numbersOf(a.prs)...)
		}
	}
	if tree, ok := e.trees[runID]; ok {
		for _, pr := range tree.accepted {
			add(pr.Number)
		}
		for _, leaf := range tree.held {
			add(numbersOf(leaf.batch.prs)...)
			e.recordTransition(Transition{Kind: "bisected", StagingBranch: leaf.batch.stagingBranch, RunID: runID, LineagePath: leaf.batch.lineagePath})
			e.deleteStagingBranch(ctx, leaf.batch.stagingBranch, leaf.batch.stagingSHA)
		}
		delete(e.trees, runID)
	}
	var keptPending [][]int
	for _, node := range e.pending {
		if len(node) > 0 && e.lineageRunID[node[0]] == runID {
			add(node...)
			delete(e.gateRetries, node[0])
			delete(e.lineage, node[0])
			delete(e.lineageRunID, node[0])
			delete(e.bisectOrigins, node[0])
			continue
		}
		keptPending = append(keptPending, node)
	}
	e.pending = keptPending

	for _, a := range toClean {
		e.recordTransition(Transition{Kind: "bisected", StagingBranch: a.stagingBranch, RunID: runID, LineagePath: a.lineagePath})
		e.cleanupBatch(ctx, a)
	}

	delete(e.rootAnchor, runID)

	sort.Ints(nums)
	e.logger.Warn("root invalidated; re-queuing its candidates as a fresh root", "event", "root_invalidated",
		"run_id", runID, "runID", runID, "reason", reason, "candidates", nums)
	e.recordTransition(Transition{
		Kind: "root_invalidated", PRs: nums, RunID: runID, Reason: reason,
		EventID: terminalEventID(runID, "root_invalidated", nums),
	})
	if len(nums) > 0 {
		e.requeue(e.logger.With("run_id", runID), requeueState, nums)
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

type staleRequest struct {
	sha     string
	cancel  context.CancelFunc
	members map[int]string
}

func (e *Engine) cancelStaleRuns(ctx context.Context, a *activeBatch) {
	cfg := e.cfg
	if cfg.Policy.StaleWorkflows == "" || a.outcome != "" || a.stagingSHA == "" || cfg.BotUser == "" ||
		a.runID == "" || !e.ownsStagingBranch(a.stagingBranch) || !strings.HasPrefix(a.stagingBranch, cfg.StagingBranch+"-"+a.runID+"-") {
		return
	}
	c, ok := e.fc.(*forge.Client)
	if !ok {
		return
	}
	if e.sharedAttempt(a) {
		return
	}
	branch, sha, logger := a.stagingBranch, a.stagingSHA, e.batchLogger(a)
	e.staleMu.Lock()
	defer e.staleMu.Unlock()
	if ctx.Err() != nil || e.staleRuns[branch].cancel != nil {
		logger.Debug("skipping stale run cancellation", "event", "stale_cancel_skipped")
		return
	}
	const maxPending = 64
	if len(e.staleRuns) >= e.activeLimit()+maxPending {
		logger.Warn("stale cancellation backlog full", "event", "stale_cancel_skipped")
		return
	}
	if e.staleClient == nil {
		e.staleSlots = make(chan struct{}, e.activeLimit())
		e.staleClient = c.BackgroundClient()
		e.staleRuns = make(map[string]staleRequest)
	}
	// A poll ends before the request does. Queue removal and lease loss
	// cancel outstanding work through StopLabels.
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	members := make(map[int]string, len(a.prs))
	for _, pr := range a.prs {
		members[pr.Number] = pr.Head.Sha
	}
	e.staleRuns[branch] = staleRequest{sha, cancel, members}
	go func() {
		defer cancel()
		defer func() {
			e.staleMu.Lock()
			delete(e.staleRuns, branch)
			e.staleMu.Unlock()
		}()
		select {
		case e.staleSlots <- struct{}{}:
			defer func() { <-e.staleSlots }()
		case <-ctx.Done():
			return
		}
		// The run list, jobs and POST each wait for a background turn.
		request, stop := context.WithTimeout(ctx, 30*time.Second)
		defer stop()
		check := func(id int64) error {
			if lease, ok := cfg.Lease.(leaseRenewer); ok {
				owned, err := lease.RenewLease(request, e.queueKey(), cfg.LeaseHolderID, cfg.LeaseTTL)
				if err != nil {
					return err
				}
				if !owned {
					return errors.New("lost queue lease")
				}
			}
			if s := cfg.Policy.Holds; s != nil {
				return s.WithContext(request).TrackCleanup(e.holdQueue(), branch, sha, id, members)
			}
			return request.Err()
		}
		if err := e.staleClient.CancelStaleRuns(request, cfg.Owner, cfg.Repo, branch, sha, cfg.BotUser, cfg.Policy.StaleWorkflows, check); err != nil && ctx.Err() == nil {
			logger.Warn("could not cancel stale runs", "event", "stale_cancel_failed", "error", logging.Error(err))
		}
	}()
}

func (e *Engine) sharedAttempt(a *activeBatch) bool {
	for _, other := range e.active {
		if other != a && other.stagingBranch == a.stagingBranch && other.stagingSHA == a.stagingSHA {
			return true
		}
	}
	return false
}

func (e *Engine) withdrawAttempt(a *activeBatch) {
	e.capacityDirty = true
	if s := e.cfg.Policy.Holds; s != nil {
		s.Retire(e.holdQueue(), a.stagingBranch)
	}
}

// cleanupBatch removes a batch and its Shunt-owned staging branch.
func (e *Engine) cleanupBatch(ctx context.Context, a *activeBatch) {
	if e.cfg.Metrics != nil && a.outcome == "" && !a.phaseSince.IsZero() {
		e.cfg.Metrics.ObserveCost(e.metricLabels(), "retired", e.now().Sub(a.phaseSince))
	}
	e.withdrawAttempt(a)
	e.cancelStaleRuns(ctx, a)
	e.removeActive(a)
	if e.sharedAttempt(a) {
		return
	}
	if e.trees[a.runID] == nil {
		delete(e.rootAnchor, a.runID)
	}
	e.deleteStagingBranch(ctx, a.stagingBranch, a.stagingSHA)
}

func (e *Engine) deleteStagingBranch(ctx context.Context, branch, sha string) {
	if branch == e.cfg.Base || !e.ownsStagingBranch(branch) {
		e.logger.Warn("not deleting a branch outside the staging namespace", "event", "branch_cleanup_skipped", "staging_branch", branch, "branch", branch)
		return
	}
	// Retain protected refs and skip cleanup if protection is unknown.
	bp, err := e.fc.ProtectedBranch(ctx, e.cfg.Owner, e.cfg.Repo, branch)
	if err != nil {
		e.logger.Warn("unable to verify staging branch protection", "event", "branch_protection_check_failed", "staging_branch", branch, "branch", branch, "error", logging.Error(err))
		return
	}
	if bp.RuleName != "" {
		return
	}
	tip, err := e.fc.BranchHead(ctx, e.cfg.Owner, e.cfg.Repo, branch)
	if err != nil || sha == "" || tip != sha {
		e.logger.Warn("cannot confirm staging branch ownership", "event", "branch_cleanup_skipped", "branch", branch)
		return
	}
	if err := e.fc.DeleteBranch(ctx, e.cfg.Owner, e.cfg.Repo, branch); err != nil {
		e.logger.Warn("failed to delete staging branch", "event", "branch_cleanup_failed", "staging_branch", branch, "branch", branch, "error", logging.Error(err))
	}
}

func (e *Engine) ownsStagingBranch(branch string) bool {
	return e.cfg.StagingBranch != "" && strings.HasPrefix(branch, e.cfg.StagingBranch+"-")
}

func firstPR(prs []forge.PullRequest) int {
	if len(prs) == 0 {
		return 0
	}
	return prs[0].Number
}

func (e *Engine) observeQueue() { e.observeQueueResult(nil) }

func (e *Engine) observeQueueResult(err error) {
	pending := make([][]int, 0, len(e.pending))
	for _, cand := range e.pending {
		pending = append(pending, append([]int(nil), cand...))
	}
	// Held leaves are pending a decision, not occupying a staging slot.
	for _, tree := range e.trees {
		for _, leaf := range tree.held[tree.cursor:] {
			pending = append(pending, numbersOf(leaf.batch.prs))
		}
	}
	exhausted := false
	active := make([]metrics.ActiveBatchState, 0, len(e.active))
	for _, a := range e.active {
		exhausted = exhausted || a.phase == "gate_exhausted"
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
		for _, h := range e.holds.Holds {
			exhausted = exhausted || h.Actor == "system:gate"
		}
		lost := e.durableLease && !e.leaseHeld
		activity := "idle"
		switch {
		case lost || err != nil || e.controlsChanged():
			activity = "unknown"
		case len(active) != 0 || len(e.holds.Pending) != 0 || len(e.orphanChecks) != 0:
			activity = "active"
		case e.treeHold != "" || e.holds.Drain != nil || e.holds.Outage != nil || e.holds.Match(0, "").Held:
			activity = "held"
		case len(pending) != 0 || !e.lingerSince.IsZero():
			activity = "active"
		case e.commentReady == nil || e.unresolvedHead:
			// Finishing a batch can skip admission until the next pass.
			activity = "unknown"
		}
		e.cfg.Metrics.ObserveBlockers(e.metricLabels(), e.treeHold, errors.Is(err, forge.ErrUnavailable), exhausted, lost, activity)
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
		delete(e.queueComments, num)
		delete(e.terminalQueueComments, num)
	}
	return firstErr
}

func (e *Engine) queueCommentStatuses(ctx context.Context) ([]queueCommentStatus, error) {
	states := map[int]string{}
	for _, cand := range e.pending {
		paused := len(cand) > 0 && e.paused(e.lineageRunID[cand[0]])
		for _, num := range cand {
			states[num] = e.queuedState(num)
			if paused {
				states[num] = "waiting for a manual rerun of the paused sibling gate"
			}
		}
	}
	mergeState := func(a *activeBatch, num int, state string) string {
		if a.timeoutLogged && num == firstPR(a.prs) {
			return "recovering from merge timeout"
		}
		if num == a.releasedPR {
			return "released to forge; waiting for merge"
		}
		return state
	}
	activeSummary := e.activeSummary()
	for _, a := range e.active {
		state := "testing in active batch"
		if a.phase == "gate_exhausted" {
			state = "gate retries exhausted; manually rerun the staging gate"
		} else if a.outcome != "" {
			state = "gate " + a.outcome + "; resolving"
			if !e.readyToResolve(a) {
				state = "gate " + a.outcome + "; waiting for earlier queue entry"
			}
		}
		for _, pr := range a.prs {
			prState := mergeState(a, pr.Number, state)
			if a.outcome == "" && a.phase != "gate_exhausted" {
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
	for _, tree := range e.trees {
		for _, leaf := range tree.held[tree.cursor:] {
			for _, pr := range leaf.batch.prs {
				states[pr.Number] = mergeState(leaf.batch, pr.Number, "gate "+leaf.outcome+"; waiting for finalization")
			}
		}
	}
	if e.commentReady != nil || len(states) == 0 && len(e.trees) == 0 {
		ready := e.commentReady
		if ready == nil {
			prs, err := e.readyPRs(ctx, slog.New(slog.DiscardHandler))
			if err != nil {
				return nil, err
			}
			ready = numbersOf(prs)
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
		description := statusDescription(title)
		if err := e.fc.SetCommitStatus(ctx, e.cfg.Owner, e.cfg.Repo, sha, e.cfg.StatusCtx, statusState, description, debugURL); err != nil {
			if description == rejectedHead && (e.cfg.Policy.ExternalMerger || e.cfg.Policy.RejectBouncedHeads) {
				if e.pendingRejections == nil {
					e.pendingRejections = make(map[string]string)
				}
				e.pendingRejections[sha] = statusState
			}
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

const rejectedHead = "merge queue: PR rejected"
const supersededHead = "another staging release still owns this head"
const unverifiedRelease = "unverified_release"

func statusDescription(title string) string {
	switch title {
	case "Bounced from merge queue":
		return rejectedHead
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
		if a.phase == "gate_exhausted" {
			state = "paused"
		} else if a.outcome != "" {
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
		}
	}
}

func (e *Engine) observeReady(nums []int) {
	ready := e.reservedPRs()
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
	delete(e.waitRecorded, num)
	delete(e.mergeStrikes, num)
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
	canonical = strings.TrimRight(base, "/") + path
	if strings.HasSuffix(base, "/") {
		return canonical, base + path
	}
	return canonical, canonical
}

func (e *Engine) debugURL(ctx context.Context, a *activeBatch, target forge.RunTarget, status string) string {
	targetURL, observed := target.URL(status)
	if !observed {
		var err error
		targetURL, err = e.fc.RunTargetURL(ctx, e.cfg.Owner, e.cfg.Repo, a.stagingSHA, a.stagingBranch)
		if err != nil && !errors.Is(err, forge.ErrUnavailable) {
			e.batchLogger(a).Warn("run target lookup failed", "event", "run_target_lookup_failed", "sha", short(a.stagingSHA), "error", logging.Error(err))
		}
	}
	return e.publicRunURL(targetURL, a.stagingSHA)
}

func (e *Engine) publicRunURL(link, sha string) string {
	public := strings.TrimRight(e.cfg.PublicURL, "/")
	instance := strings.TrimRight(e.cfg.InstanceURL, "/")
	run, err := url.Parse(link)
	if err != nil || link == "" || run.User != nil {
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
