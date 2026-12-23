package engine

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
	"github.com/rbtr/shunt/internal/metrics"
)

// Reports holds immutable queue views. Forge reads happen only on request.
type Reports struct {
	TraceAttempts int
	CompactTitles bool
	queues        sync.Map
}

type Explanation struct {
	candidate bool

	Mergeable *bool    `json:"mergeable,omitempty"`
	Required  []string `json:"required,omitempty"`

	PR       int    `json:"pr"`
	SHA      string `json:"sha"`
	Eligible bool   `json:"eligible"`
	Position int    `json:"position,omitempty"`
	Code     string `json:"code"`
	Reason   string `json:"reason,omitempty"`
	Check    string `json:"check,omitempty"`
	Status   string `json:"status,omitempty"`
	Next     string `json:"next"`
}

type view struct {
	trace        []byte
	linkBase     string
	dependencies bool
	holds        *hold.Store

	fc        ForgeAPI
	gate      admissionGate
	active    map[int]string
	order     map[int]int
	pending   map[int]string
	next      int
	maxBatch  int
	lingerEnd time.Time
	now       func() time.Time
	expires   time.Time
}

func (r *Reports) Forget(key metrics.Labels) {
	if r != nil {
		r.queues.Delete(key)
	}
}

func (e *Engine) publishReport() {
	if e.cfg.Reports == nil {
		return
	}
	v := view{fc: e.fc, maxBatch: e.cfg.MaxBatch, now: e.now,
		active: make(map[int]string), order: make(map[int]int)}
	if !e.lingerSince.IsZero() {
		v.lingerEnd = e.lingerSince.Add(e.cfg.BatchLinger)
	}
	if e.traceLimit() > 0 {
		v.trace, v.linkBase = e.history.encode(), e.cfg.PublicURL
	}
	v.dependencies, v.holds = e.cfg.Dependencies, e.cfg.Holds
	v.gate.statusCtx, v.gate.rejectBouncedHeads = e.cfg.StatusCtx, e.cfg.RejectBouncedHeads
	if e.durableLease {
		v.expires = e.now().Add(e.cfg.LeaseTTL / 2)
	}
	for _, a := range e.active {
		for _, p := range a.prs {
			v.order[p.Number] = firstPR(a.prs)
			v.active[p.Number] = p.Head.Sha
		}
	}
	if len(e.pending) > 0 {
		v.pending = make(map[int]string)
		v.next = e.pending[0][0]
	}
	for _, batch := range e.pending {
		for _, n := range batch {
			v.order[n] = batch[0]
			v.pending[n] = e.readyHeads[n]
		}
	}
	e.cfg.Reports.queues.Store(e.metricLabels(), v)
}

var ErrNoReport = errors.New("queue report unavailable")

func (r *Reports) Explain(ctx context.Context, key metrics.Labels) ([]Explanation, error) {
	raw, ok := r.queues.Load(key)
	if !ok {
		return nil, ErrNoReport
	}
	v := raw.(view)
	if !v.expires.IsZero() && !time.Now().Before(v.expires) {
		return nil, ErrNoReport
	}
	prs, owners, err := openHeads(ctx, v.fc, key.Owner, key.Repo, key.Base, v.holds != nil)
	if err != nil {
		return nil, err
	}
	v.gate.protection, err = v.fc.ProtectedBranch(ctx, key.Owner, key.Repo, key.Base)
	if err != nil {
		return nil, err
	}
	sort.Slice(prs, func(i, j int) bool {
		a, b := v.order[prs[i].Number], v.order[prs[j].Number]
		if a != b {
			return a != 0 && (b == 0 || a < b)
		}
		return prs[i].Number < prs[j].Number
	})
	var state hold.State
	if v.holds != nil {
		state, err = v.holds.WithContext(ctx).Read(hold.Queue{Owner: key.Owner, Repo: key.Repo, Base: key.Base})
		if err != nil {
			return nil, err
		}
	}
	var required []string
	if v.gate.protection.EnableStatusCheck {
		for _, check := range v.gate.protection.StatusCheckContexts {
			if check != v.gate.statusCtx {
				required = append(required, check)
			}
		}
	}
	if client, ok := v.fc.(interface{ GateRequirements() []string }); ok {
		required = append(required, client.GateRequirements()...)
	}
	rows := make([]Explanation, 0, len(prs))
	now := v.now()
	lingering := now.Before(v.lingerEnd)
	position := 0
	for _, p := range prs {
		if p.State != "open" || p.Merged || p.Base.Ref != key.Base {
			continue
		}
		n, sha := p.Number, p.Head.Sha
		row := Explanation{PR: n, SHA: sha, Code: "unknown", Next: "Refresh forge evidence"}
		row.Mergeable = p.Mergeable
		row.Required = required
		// Only the first pending split is resolved by the next staging pass.
		row.candidate = len(v.order) == 0 || v.next != 0 && v.order[n] == v.next
		var scheduled forge.AutomergeState
		var scheduleErr error
		held, cancellingHead := state.Match(n, sha).Held, cancelling(state, n, sha)
		if !held && !cancellingHead && sha != "" {
			scheduled, scheduleErr = schedule(ctx, v.fc, key.Owner, key.Repo, key.Base, n)
		}
		switch {
		case sha == "":
			row.candidate = false
		case held:
			row.Code, row.Next = "held", "Wait for release"
		case cancellingHead:
			row.Code, row.Next = "cancelling", "Wait for cancellation confirmation"
		case owners != nil && owners[sha] != n:
			row.Code, row.Next = "shared_head", "Use a distinct head or close the other pull request"
		case scheduleErr != nil:
		case state.Drain != nil && v.active[n] != sha && v.pending[n] != sha:
			row.Code, row.Next = "draining", "Wait for resume"
		case state.Outage != nil && now.Before(state.Outage.Until) && v.active[n] == "":
			row.Code, row.Next = "outage", "Wait for a probe"
		case !scheduled.ForHead(sha):
			rejected, err := v.gate.rejected(ctx, v.fc, key.Owner, key.Repo, sha)
			if err != nil {
				break
			}
			if rejected {
				row.Code, row.Reason, row.Next = "rejected", rejectedHead, "Push a new commit"
			} else if scheduled.Reason != "" {
				row.Code = scheduled.Reason
				switch row.Code {
				case "schedule_actor":
					row.Next = "Ask an allowed actor to schedule auto-merge"
				case "ambiguous_schedule", "missing_push":
					row.Next = "Verify the push and schedule timeline"
				default:
					row.Next = "Schedule auto-merge for the current head"
				}
			} else if scheduled.Scheduled {
				row.Code, row.Next = "stale_schedule", "Schedule auto-merge for the current head"
			} else {
				row.Code, row.Next = "unscheduled", "Schedule auto-merge"
			}
		default:
			if v.dependencies {
				why, err := dependencyBlocker(ctx, v.fc, key.Owner, key.Repo, p)
				if err != nil {
					break
				}
				if why != "" {
					row.Code, row.Reason, row.Next = "dependency", why, "Resolve the prerequisite"
					break
				}
			}
			blocked, reason, err := v.gate.blocks(ctx, v.fc, key.Owner, key.Repo, n, sha)
			if err != nil {
				break
			}
			if blocked {
				row.Code, row.Reason, row.Next = "blocked", reason, "Resolve the admission blocker"
				row.Check, row.Status = v.gate.check, v.gate.status
				if reason == rejectedHead {
					row.Code, row.Next = "rejected", "Push a new commit"
				}
				break
			}
			position++
			row.Eligible, row.Position = true, position
			switch {
			case v.active[n] == sha:
				row.Code, row.Next = "active", "Wait for the gate and merge checks"
			case v.active[n] != "":
				row.Code, row.Next = "changed", "Wait for the new head to be staged"
			case v.pending[n] != "" && v.pending[n] != sha:
				row.Code, row.Next = "changed", "Wait for admission of the new head"
			case v.order[n] != 0:
				row.Code, row.Next = "pending", "Wait for staging"
			case len(v.order) != 0 || v.maxBatch > 0 && position > v.maxBatch:
				row.Code, row.Next = "waiting", "Wait for the next batch"
			case lingering:
				row.Code, row.Next = "linger", "Wait for the batch window to close"
			default:
				row.Code, row.Next = "ready", "Wait for admission"
			}
		}
		rows = append(rows, row)
	}
	if lingering && len(v.order) == 0 && v.holds != nil {
		v.applyWindow(ctx, key, state, rows)
	}
	if o := state.Outage; o != nil && o.Until.IsZero() && now.Before(o.RetryAt) {
		v.applyRetryDelay(o, rows)
	}
	return rows, ctx.Err()
}

// Preserve row order for existing clients. Only selected window members
// precede other eligible heads, including newly eligible lower PR numbers.
func (v view) applyWindow(ctx context.Context, key metrics.Labels, state hold.State, rows []Explanation) {
	for _, request := range state.Pending {
		if request.Action != "run_now" {
			continue
		}
		var nums []int
		heads := make(map[int]string)
		for _, row := range rows {
			if row.Eligible {
				nums = append(nums, row.PR)
				heads[row.PR] = row.SHA
			}
		}
		queue := hold.Queue{Owner: key.Owner, Repo: key.Repo, Base: key.Base}
		selected, _ := windowSelection(ctx, v.holds, queue, request, nums, heads, true)
		if len(selected) == 0 {
			return
		}
		selected = limitBatch(selected, v.maxBatch)
		next, waiting := 0, len(selected)
		for i := range rows {
			row := &rows[i]
			if !row.Eligible {
				continue
			}
			if next < len(selected) && selected[next] == row.PR {
				next++
				row.Position, row.Code, row.Next = next, "ready", "Wait for admission"
			} else {
				waiting++
				row.Position, row.Code, row.Next = waiting, "waiting", "Wait for the next batch"
				row.candidate = false
			}
		}
		return
	}
}

// Only the exact ordered group is backed off before the outage threshold.
func (v view) applyRetryDelay(o *hold.Outage, rows []Explanation) {
	var group []forge.PullRequest
	for _, row := range rows {
		if !row.candidate || !row.Eligible || row.Code == "changed" {
			continue
		}
		if v.next == 0 && v.maxBatch > 0 && len(group) == v.maxBatch {
			break
		}
		var pr forge.PullRequest
		pr.Number, pr.Head.Sha = row.PR, row.SHA
		group = append(group, pr)
	}
	if len(group) == 0 || !o.Attempts[groupID(stagingRefs(group))] {
		return
	}
	next := 0
	for i := range rows {
		row := &rows[i]
		if row.candidate && row.Eligible && row.Code != "changed" {
			row.candidate = false
			if next < len(group) && row.PR == group[next].Number {
				row.Code, row.Next = "retry_delay", "Wait for infrastructure retry at "+o.RetryAt.UTC().Format(time.RFC3339)
				next++
			}
		}
	}
}
