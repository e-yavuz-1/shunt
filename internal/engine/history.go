package engine

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/metrics"
)

// Attempt records what was actually submitted, even after landing removes
// individual members from the active batch. IDs never grant merge authority.
type Attempt struct {
	TreeComparison string           `json:"tree_comparison,omitempty"`
	MergedTree     string           `json:"merged_tree,omitempty"`
	Transitions    []GateTransition `json:"transitions,omitempty"`

	ID         string              `json:"id"`
	Batch      string              `json:"batch"`
	Number     int                 `json:"number"`
	Parent     string              `json:"parent,omitempty"`
	Split      int                 `json:"split,omitempty"`
	Previous   string              `json:"previous,omitempty"`
	Reason     string              `json:"reason"`
	Started    time.Time           `json:"started"`
	Ended      time.Time           `json:"ended,omitzero"`
	BaseSHA    string              `json:"base_sha,omitempty"`
	StagingSHA string              `json:"staging_sha,omitempty"`
	TreeSHA    string              `json:"tree_sha,omitempty"`
	Stage      string              `json:"stage"`
	Gate       string              `json:"gate,omitempty"`
	Decision   string              `json:"decision"`
	Conflict   int                 `json:"conflict,omitempty"`
	Members    []TraceMember       `json:"members"`
	Incomplete bool                `json:"incomplete,omitempty"`
	Runs       []forge.RunEvidence `json:"runs,omitempty"`
	BaseURL    string              `json:"base_url,omitempty"`
	StagingURL string              `json:"staging_url,omitempty"`

	// Keep the last submission on the live gate even if a failed push ages out.
	LastPush   string `json:"last_push,omitempty"`
	LastNumber int    `json:"last_number,omitempty"`
}

type GateTransition struct {
	Status string    `json:"status"`
	At     time.Time `json:"at"`
}

type TraceMember struct {
	PR         int       `json:"pr"`
	SHA        string    `json:"sha"`
	QueuedAt   time.Time `json:"queued_at,omitzero"`
	ReleasedAt time.Time `json:"released_at,omitzero"`
	MergedAt   time.Time `json:"merged_at,omitzero"`
	MergedSHA  string    `json:"merged_sha,omitempty"`
	URL        string    `json:"url,omitempty"`
	HeadURL    string    `json:"head_url,omitempty"`
	MergedURL  string    `json:"merged_url,omitempty"`
}

type HistoryFilter struct {
	Verify bool

	PR, Limit                      int
	Commit, Batch, Attempt, Before string
}

type HistoryPage struct {
	Version  int       `json:"version"`
	Attempts []Attempt `json:"attempts"`
	Next     string    `json:"next,omitempty"`
}

var ErrHistoryCursor = errors.New("history cursor unavailable")

type origin struct {
	From   string
	Reason string
	Split  int
}

type journal struct {
	Attempts []Attempt
	Pending  map[int]origin
	raw      json.RawMessage
	dirty    bool
	saved    *checkpoint.QueueSnapshot
}

func (e *Engine) traceLimit() int {
	if r := e.cfg.Reports; r != nil {
		return min(256, r.TraceAttempts)
	}
	return 0
}

func (j *journal) find(id string) *Attempt {
	if id != "" {
		for i := len(j.Attempts) - 1; i >= 0; i-- {
			if j.Attempts[i].ID == id {
				return &j.Attempts[i]
			}
		}
	}
	return nil
}

// A cached bisection result has no submission of its own. Resolve its
// original attempt at split time, including after checkpoint recovery.
func (e *Engine) splitSource(a *activeBatch) string {
	if a.traceID != "" || len(e.history.Attempts) == 0 {
		return a.traceID
	}
	root := e.cfg.StagingBranch + "-" + a.runID + "-"
	for i := len(e.history.Attempts) - 1; i >= 0; i-- {
		source := &e.history.Attempts[i]
		if source.StagingSHA == a.stagingSHA && source.Gate == a.outcome && strings.HasPrefix(source.Stage, root) {
			return source.ID
		}
	}
	return ""
}

func (j *journal) plan(id, reason string, split int, group []int) {
	if id == "" || len(group) == 0 {
		return
	}
	if j.Pending == nil {
		j.Pending = make(map[int]origin)
	}
	j.Pending[group[0]] = origin{id, reason, split}
	j.dirty = true
}

func (j *journal) finish(id, decision string, now time.Time) {
	if a := j.find(id); a != nil && a.Ended.IsZero() {
		a.Decision, a.Ended = decision, now
		j.dirty = true
	}
}

func (j *journal) mark(id string, pr forge.PullRequest, merged bool, now time.Time) {
	if a := j.find(id); a != nil {
		for i, member := range a.Members {
			if pr.Number == member.PR && pr.Head.Sha == member.SHA {
				if merged {
					member.MergedAt, member.MergedSHA = now, pr.MergeCommitSHA
				} else {
					member.ReleasedAt = now
					// A confirmed release can outlive the last saved gate poll.
					// The intervening run and job details are unavailable.
					if a.Gate != "success" {
						a.Incomplete = true
						a.recordGate("success", now)
					}
				}
				a.Members[i] = member
				j.dirty = true
				return
			}
		}
	}
}

// Preserve the stager interface for hosts that do not supply local Git facts.
func (e *Engine) buildAttempt(ctx context.Context, anchor, stage string, refs []gitops.MergedRef, from origin) (string, int, error, string) {
	limit := e.traceLimit()
	if limit <= 0 {
		sha, n, err := e.st.BuildStaging(ctx, e.cfg.Base, anchor, stage, refs)
		return sha, n, err, ""
	}
	j := &e.history
	a := Attempt{ID: rand.Text(), Batch: rand.Text(), Number: 1, Started: e.now(), Stage: stage, Reason: "admitted", Decision: "testing"}
	for _, ref := range refs {
		a.Members = append(a.Members, TraceMember{PR: ref.PR, SHA: ref.ExpectedSHA, QueuedAt: e.queueFirstSeen[ref.PR]})
	}
	if from.From != "" {
		a.Reason = from.Reason
		if from.Split > 0 {
			a.Parent, a.Split = from.From, from.Split
		} else {
			a.Previous = from.From
			if old := j.find(from.From); old != nil && slices.EqualFunc(old.Members, a.Members, sameInput) {
				a.Batch, a.Number, a.Parent, a.Split = old.Batch, old.Number+1, old.Parent, old.Split
				if old.LastPush != "" {
					a.Previous, a.Number = old.LastPush, old.LastNumber+1
				}
			}
		}
	}
	facts := gitops.Trace{Batch: a.Batch, Number: a.Number, Split: a.Split, Compact: e.cfg.Reports.CompactTitles}
	sha, n, err := e.st.BuildStaging(gitops.WithTrace(ctx, &facts), e.cfg.Base, anchor, stage, refs)
	a.BaseSHA, a.StagingSHA, a.TreeSHA = facts.BaseSHA, sha, facts.TreeSHA
	if err != nil {
		a.Ended, a.Decision = e.now(), "staging_unknown"
		if n > 0 {
			a.Decision, a.Conflict = "conflict", n
		} else if old := j.find(from.From); old != nil && old.Batch == a.Batch {
			old.LastPush, old.LastNumber = a.ID, a.Number
		}
	}

	j.Attempts = append(j.Attempts, a)
	j.dirty = true
	return sha, n, err, a.ID
}

func sameInput(a, b TraceMember) bool { return a.PR == b.PR && a.SHA == b.SHA }

func (a *Attempt) recordGate(gate string, at time.Time) {
	a.Gate = gate
	if len(a.Transitions) < 64 && !at.IsZero() {
		a.Transitions = append(a.Transitions, GateTransition{gate, at})
	} else {
		a.Incomplete = true
	}
}

func (e *Engine) runStatus(ctx context.Context, batch *activeBatch) (string, error) {
	a := e.history.find(batch.traceID)
	var runs []forge.RunEvidence
	if a != nil {
		ctx = forge.WithRunEvidence(ctx, &runs, repositoryURL(e.cfg.PublicURL, e.metricLabels()))
	}
	status, err := e.fc.RunStatus(ctx, e.cfg.Owner, e.cfg.Repo, batch.stagingSHA, batch.stagingBranch)
	if err == nil && a != nil {
		gate := status
		switch gate {
		case "success", "failure", "error", "cancelled", "infrastructure_error", "running", "waiting", "queued":
		default:
			gate = "unknown"
		}
		if a.Gate != gate {
			a.recordGate(gate, e.now())
			e.history.dirty = true
		}
		for _, run := range runs {
			i := slices.IndexFunc(a.Runs, func(v forge.RunEvidence) bool {
				return v.ID == run.ID && v.Attempt == run.Attempt
			})
			// A different required workflow may have stopped evaluation
			// before this job lookup. Never reuse evidence across reruns.
			if i >= 0 && run.Attempt > 0 && run.Jobs == nil && !run.Incomplete {
				previous := a.Runs[i]
				if run.Workflow != "" && run.Workflow == previous.Workflow && run.Status == previous.Status {
					run.Jobs = previous.Jobs
				}
			}
			if i >= 0 && reflect.DeepEqual(run, a.Runs[i]) {
				continue
			}
			if i < 0 && len(a.Runs) >= 256 {
				if !a.Incomplete {
					a.Incomplete, e.history.dirty = true, true
				}
				continue
			}
			if i < 0 {
				a.Runs = append(a.Runs, run)
			} else {
				a.Runs[i] = run
			}
			e.history.dirty = true
		}
	}
	return status, err
}

// A small retention window must never discard an in-flight sibling.
func (e *Engine) trimHistory() {
	j := &e.history
	limit := e.traceLimit()
	if limit <= 0 {
		return
	}
	// A held bisection leaf can still land after leaving the active list.
	for i := range j.Attempts {
		a := &j.Attempts[i]
		if !a.Ended.IsZero() || e.liveAttempt(a.ID) {
			continue
		}
		a.Decision, a.Ended = "superseded", e.now()
		switch a.Gate {
		case "cancelled", "infrastructure_error":
			a.Decision = a.Gate
		case "failure", "error":
			a.Decision = "gate_failed"
		}
		j.dirty = true
	}
	for n := range j.Pending {
		if !slices.ContainsFunc(e.pending, func(group []int) bool { return len(group) > 0 && group[0] == n }) {
			delete(j.Pending, n)
			j.dirty = true
		}
	}
	remove := len(j.Attempts) - limit
	if remove > 0 {
		j.Attempts = slices.DeleteFunc(j.Attempts, func(a Attempt) bool {
			if remove <= 0 || a.Ended.IsZero() {
				return false
			}
			// Preserve the input and batch number until this retry is submitted.
			for _, next := range j.Pending {
				if next.Split == 0 && next.From == a.ID {
					return false
				}
			}
			j.dirty = true
			remove--
			return true
		})
	}
}

func (e *Engine) liveAttempt(id string) bool {
	for _, a := range e.active {
		if a.traceID == id {
			return true
		}
	}
	for _, tree := range e.trees {
		for _, leaf := range tree.held[tree.cursor:] {
			if leaf.batch.traceID == id {
				return true
			}
		}
	}
	return false
}

func (j *journal) encode() json.RawMessage {
	if j.dirty {
		j.raw, _ = json.Marshal(j)
		j.dirty = false
	}
	return j.raw
}

// The view owns immutable trace bytes for the lifetime of a request. Borrow
// each object from that slice instead of copying all workflow and job data.
type attemptJSON []byte

func (a *attemptJSON) UnmarshalJSON(data []byte) error {
	*a = data
	return nil
}

// Views share immutable JSON. Historical reads cannot mutate the engine or
// request forge data unless explicitly verifying a single attempt.
func (r *Reports) History(ctx context.Context, key metrics.Labels, f HistoryFilter) (HistoryPage, error) {
	page := HistoryPage{Version: 1, Attempts: []Attempt{}}
	raw, ok := r.queues.Load(key)
	if !ok || r.TraceAttempts <= 0 {
		return page, ErrNoReport
	}
	v := raw.(view)
	if !v.available(ctx) {
		return page, ErrNoReport
	}
	var j struct{ Attempts []attemptJSON }
	if len(v.trace) > 0 {
		if err := json.Unmarshal(v.trace, &j); err != nil {
			return page, err
		}
	}
	if f.Limit <= 0 {
		f.Limit = 10
	}
	attemptID, cursorID := []byte(f.Attempt), []byte(f.Before)
	for i := len(j.Attempts) - 1; i >= 0; i-- {
		data := j.Attempts[i]
		if f.Before != "" && !bytes.Contains(data, cursorID) || f.Before == "" && f.Attempt != "" && !bytes.Contains(data, attemptID) {
			continue
		}
		if f.Before != "" || f.Attempt != "" {
			var header struct{ ID string }
			if err := json.Unmarshal(data, &header); err != nil {
				return page, err
			}
			if f.Before != "" {
				if header.ID == f.Before {
					f.Before = ""
				}
				continue
			}
			if f.Attempt != "" && header.ID != f.Attempt {
				continue
			}
		}
		var a Attempt
		if err := json.Unmarshal(data, &a); err != nil {
			return page, err
		}
		if f.Batch != "" && a.Batch != f.Batch {
			continue
		}
		member, revision := f.PR == 0, f.Commit == "" || f.Commit == a.BaseSHA || f.Commit == a.StagingSHA
		for _, m := range a.Members {
			if f.PR != 0 && m.PR != f.PR {
				continue
			}
			member = true
			revision = revision || m.SHA == f.Commit || m.MergedSHA == f.Commit
		}
		if !member || !revision {
			continue
		}
		if len(page.Attempts) >= min(50, f.Limit) {
			page.Next = page.Attempts[len(page.Attempts)-1].ID
			break
		}
		if f.Verify && f.Attempt != "" {
			a.fillPrefix(j.Attempts)
			a.verifyTree(ctx, v, key)
		}
		a.links(v.linkBase, key)
		a.LastPush, a.LastNumber = "", 0
		page.Attempts = append(page.Attempts, a)
		if f.Attempt != "" {
			break
		}
	}
	// Ownership can change during a snapshot scan even without a tree lookup.
	if !v.available(ctx) {
		return HistoryPage{}, ErrNoReport
	}
	if f.Before != "" {
		return page, ErrHistoryCursor
	}
	return page, nil
}

// Split siblings stage the accepted prefix again but only the owning leaf
// records each native merge. Recover those facts for this read only. Older
// checkpoints also identify a root by the stage name before "-<seq>-r...".
func (a *Attempt) fillPrefix(entries []attemptJSON) {
	if a.Decision != "merged" || len(a.Members) < 2 || !a.Members[0].MergedAt.IsZero() || !validRevision(a.BaseSHA) {
		return
	}
	root := func(stage string) string {
		i := strings.LastIndex(stage, "-r")
		if i <= 0 || i+2 == len(stage) || strings.Trim(stage[i+2:], "01") != "" {
			return ""
		}
		if n := strings.LastIndexByte(stage[:i], '-'); n > 0 && n+1 < i && strings.Trim(stage[n+1:i], "0123456789") == "" {
			return stage[:n]
		}
		return ""
	}
	key := root(a.Stage)
	if key == "" {
		return
	}
	for _, data := range entries {
		if !bytes.Contains(data, []byte(a.BaseSHA)) {
			continue
		}
		var other struct {
			Stage, Decision, Gate string
			BaseSHA               string `json:"base_sha"`
			Members               []TraceMember
		}
		if json.Unmarshal(data, &other) != nil || other.Decision != "merged" || other.Gate != "success" ||
			other.BaseSHA != a.BaseSHA || root(other.Stage) != key || len(other.Members) >= len(a.Members) ||
			!slices.EqualFunc(other.Members, a.Members[:len(other.Members)], sameInput) {
			continue
		}
		for i, m := range other.Members {
			if a.Members[i].MergedAt.IsZero() && !m.ReleasedAt.IsZero() && !m.MergedAt.IsZero() && validRevision(m.MergedSHA) {
				a.Members[i] = m
			}
		}
	}
}

// Only the final merge includes the whole ordered batch. A matching tree
// is evidence about content, never permission to merge.
func (a *Attempt) verifyTree(ctx context.Context, v view, key metrics.Labels) {
	a.TreeComparison, a.MergedTree = "unknown", ""
	if a.TreeSHA == a.StagingSHA || a.Decision != "merged" || a.Gate != "success" || len(a.Members) == 0 ||
		!validRevision(a.TreeSHA) || !validRevision(a.StagingSHA) {
		return
	}
	for _, m := range a.Members {
		if m.MergedAt.IsZero() || m.ReleasedAt.IsZero() || !validRevision(m.SHA) {
			return
		}
	}
	sha := a.Members[len(a.Members)-1].MergedSHA
	if !validRevision(sha) {
		return
	}
	var tree string
	if reader, ok := v.st.(interface {
		CommitTrees(context.Context, string, []string) ([]string, error)
	}); ok {
		if trees, err := reader.CommitTrees(ctx, sha, nil); err == nil && len(trees) == 1 {
			tree = trees[0]
		}
	} else if reader, ok := v.fc.(interface {
		CommitTree(context.Context, string, string, string) (string, error)
	}); ok {
		if id, err := reader.CommitTree(ctx, key.Owner, key.Repo, sha); err == nil {
			tree = id
		}
	}
	if tree == sha || !validRevision(tree) || len(tree) != len(a.TreeSHA) {
		return
	}
	a.MergedTree, a.TreeComparison = tree, "different"
	if tree == a.TreeSHA {
		a.TreeComparison = "equal"
	}
}

func repositoryURL(base string, key metrics.Labels) string {
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return ""
	}
	for _, part := range []string{key.Owner, key.Repo} {
		if part == "" || part == "." || part == ".." || strings.ContainsAny(part, "/\\%") {
			return ""
		}
	}
	return u.JoinPath(url.PathEscape(key.Owner), url.PathEscape(key.Repo)).String()
}

func validRevision(sha string) bool {
	return (len(sha) == 40 || len(sha) == 64) && strings.Trim(sha, "0123456789abcdefABCDEF") == ""
}

func (a *Attempt) links(base string, key metrics.Labels) {
	root := repositoryURL(base, key)
	for i := range a.Runs {
		run := &a.Runs[i]
		run.URL = ""
		if root != "" && run.Index > 0 {
			run.URL = fmt.Sprintf("%s/actions/runs/%d", root, run.Index)
		}
	}
	if root == "" {
		return
	}
	commit := func(sha string) string {
		if validRevision(sha) {
			return root + "/commit/" + sha
		}
		return ""
	}
	a.BaseURL, a.StagingURL = commit(a.BaseSHA), commit(a.StagingSHA)
	for i := range a.Members {
		m := &a.Members[i]
		m.URL = fmt.Sprintf("%s/pulls/%d", root, m.PR)
		m.HeadURL, m.MergedURL = commit(m.SHA), commit(m.MergedSHA)
	}
}
