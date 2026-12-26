package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

type labelMock struct {
	*mock
	updates chan string
}

func (m *labelMock) SyncPRLabels(ctx context.Context, owner, repo, base string, num int, sha string, merged bool, managed, want []string) error {
	select {
	case m.updates <- fmt.Sprint(num, " ", sha, " ", want):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *labelMock) expect(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-m.updates:
		if got != want {
			t.Fatalf("label update = %q, want %q", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("missing label update %q", want)
	}
}

func waitForScan(t *testing.T, q *labelQueue) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		q.mu.Lock()
		running := q.running
		q.mu.Unlock()
		if !running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("label scan did not finish")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestShortLivedLabelsGetTimeBeforeMergeBacklog(t *testing.T) {
	m := &labelMock{newMock(-1), make(chan string, 40)}
	e := New(Config{QueueLabels: &QueueLabels{Testing: []string{"testing"}, Merged: []string{"done"}}}, m, m)
	defer e.StopLabels()
	q := e.labels
	q.running = true // collect a complete batch before starting the worker
	for i := 1; i <= 32; i++ {
		q.landed[i] = "merged"
	}
	for i := 33; i <= 40; i++ {
		pr := forge.PullRequest{Number: i}
		pr.Head.Sha = "testing"
		e.active = append(e.active, &activeBatch{prs: []forge.PullRequest{pr}})
	}
	e.syncLabels()
	q.run(e.cfg, e.logger, false, labelScan{})
	if len(m.updates) != 40 || len(q.landed) != 0 {
		t.Fatal("worker did not finish both kinds of update")
	}
	for range 2 {
		var testingCount int
		for range 4 {
			var n int
			fmt.Sscan(<-m.updates, &n)
			if n > 32 {
				testingCount++
			}
		}
		if testingCount != 3 {
			t.Fatalf("first four updates included %d testing labels, want 3", testingCount)
		}
	}
}

func TestLandingKeepsTestingUpdatesForLaterPRs(t *testing.T) {
	m := &labelMock{newMock(-1, 1, 2), make(chan string, 2)}
	cfg := Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue", QueueLabels: &QueueLabels{Testing: []string{"testing"}}}
	e := New(cfg, m, m)
	defer e.StopLabels()
	q := e.labels
	q.running = true // Simulate a worker still busy when the gate passes.
	drive(t, e, 2)
	if _, ok := m.nativePending[1]; !ok {
		t.Fatal("first PR was not released")
	}
	q.run(cfg, e.logger, false, labelScan{})
	if len(m.updates) != 1 {
		t.Fatalf("got %d updates, want only the unreleased PR", len(m.updates))
	}
	m.expect(t, "2 head-2 [testing]")
}

func TestLabelScanReusesOnlyCurrentAdmission(t *testing.T) {
	var timelines, lists atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls":
			w.Header().Set("X-Total-Count", "1")
			lists.Add(1)
			fmt.Fprint(w, `[{"number":1,"state":"open","base":{"ref":"main"},"head":{"sha":"a"}}]`)
		case "/api/v1/repos/o/r/branch_protections":
			fmt.Fprint(w, "[]")
		case "/api/v1/repos/o/r/issues/1/timeline":
			timelines.Add(1)
			fmt.Fprint(w, "[]")
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	cfg := Config{Owner: "o", Repo: "r", Base: "main", QueueLabels: &QueueLabels{Queued: []string{"waiting"}}}
	e := New(cfg, forge.New(server.URL, ""), newMock(-1))
	defer e.StopLabels()
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	q := e.labels
	waitForScan(t, q)
	if got := lists.Load(); got != 1 {
		t.Errorf("listed open PRs %d times in one reconcile", got)
	}
	if got := timelines.Load(); got != 1 {
		t.Errorf("read the same timeline %d times in one reconcile", got)
	}
	q.run(cfg, e.logger, true, labelScan{})
	if got := timelines.Load(); got != 2 {
		t.Errorf("independent scan: got %d timeline reads in total, want 2", got)
	}
	q.run(cfg, e.logger, true, labelScan{unscheduled: map[int]string{1: "old"}})
	if got := timelines.Load(); got != 3 {
		t.Errorf("changed head reused an old decision: got %d timeline reads", got)
	}
	e.holds.Holds = []hold.Event{{Command: hold.Command{Scope: "sha", PR: 1, SHA: "a", ID: "pause"}}}
	e.queueFirstSeen[1] = time.Now()
	e.syncLabels()
	waitForScan(t, q)
	if len(q.previous[1].names) != 0 {
		t.Error("held candidate still tracked as queued")
	}
	delete(e.queueFirstSeen, 1)
	e.syncLabels()
	waitForScan(t, q)
	q.run(cfg, e.logger, true, labelScan{})
	if got := timelines.Load(); got != 3 {
		t.Errorf("discovery reconsidered a held head: %d reads", got)
	}
}

func TestQueuedLabelFollowsReleaseOwnership(t *testing.T) {
	var writes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls":
			w.Header().Set("X-Total-Count", "1")
			fmt.Fprint(w, `[{"number":1,"state":"open","base":{"ref":"main"},"head":{"sha":"a"}}]`)
		case "/api/v1/repos/o/r/issues/1/timeline":
			if r.URL.Query().Get("page") == "1" {
				fmt.Fprint(w, `[{"type":"pull_scheduled_merge","id":1}]`)
				return
			}
			fmt.Fprint(w, "[]")
		case "/api/v1/repos/o/r/branch_protections":
			fmt.Fprint(w, "[]")
		case "/api/v1/repos/o/r/commits/a/statuses":
			w.Header().Set("X-Total-Count", "1")
			fmt.Fprintf(w, `[{"context":"queue","status":"success","description":%q,"target_url":"other"}]`, landingSuccessDescription)
		case "/api/v1/repos/o/r/labels":
			fmt.Fprint(w, `[{"id":1,"name":"waiting"}]`)
		case "/api/v1/repos/o/r/pulls/1":
			fmt.Fprint(w, `{"number":1,"state":"open","base":{"ref":"main"},"head":{"sha":"a"}}`)
		case "/api/v1/repos/o/r/issues/1/labels":
			writes.Add(1)
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", QueueLabels: &QueueLabels{Queued: []string{"waiting"}}}
	e := New(cfg, forge.New(server.URL, ""), newMock(-1))
	defer e.StopLabels()
	e.supersededHeads = map[int]string{1: "a"}
	e.syncLabels()
	waitForScan(t, e.labels)
	if writes.Load() != 0 || e.labels.waiting[1] {
		t.Fatal("superseded head labeled as waiting")
	}
}

func TestFailedWaitingLabelRechecksSchedule(t *testing.T) {
	var writes, timelines atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls":
			w.Header().Set("X-Total-Count", "1")
			fmt.Fprint(w, `[{"number":1,"state":"open","base":{"ref":"main"},"head":{"sha":"a"}}]`)
		case "/api/v1/repos/o/r/issues/1/timeline":
			timelines.Add(1)
			fmt.Fprint(w, "[]")
		case "/api/v1/repos/o/r/labels":
			fmt.Fprint(w, `[{"id":1,"name":"waiting"}]`)
		case "/api/v1/repos/o/r/pulls/1":
			fmt.Fprint(w, `{"state":"open","base":{"ref":"main"},"head":{"sha":"a"}}`)
		case "/api/v1/repos/o/r/issues/1/labels":
			writes.Add(1)
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	cfg := Config{Owner: "o", Repo: "r", Base: "main", QueueLabels: &QueueLabels{Queued: []string{"waiting"}}}
	e := New(cfg, forge.New(server.URL, ""), newMock(-1))
	defer e.StopLabels()
	q := e.labels
	// Discovery found a scheduled PR, but the write failed and the user
	// withdrew the request without changing the head.
	q.waiting[1] = true
	q.failed[1] = labelTarget{sha: "a", names: cfg.QueueLabels.Queued}
	now := time.Now()
	e.now = func() time.Time { return now }
	q.nextScan = now.Add(30 * time.Second)
	e.syncLabels()
	waitForScan(t, q)
	now = q.nextScan
	e.syncLabels()
	waitForScan(t, q)
	if timelines.Load() != 1 || writes.Load() != 0 || q.waiting[1] {
		t.Fatalf("timeline reads %d, writes %d, waiting %v", timelines.Load(), writes.Load(), q.waiting[1])
	}
}

func TestMergeDuringLabelScanInvalidatesOpenPR(t *testing.T) {
	ready := make(chan *Engine, 1)
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls":
			w.Header().Set("X-Total-Count", "2")
			fmt.Fprint(w, `[{"number":1,"state":"open","base":{"ref":"main"},"head":{"sha":"a"}},
				{"number":2,"state":"open","base":{"ref":"main"},"head":{"sha":"b"},"labels":[{"id":1,"name":"waiting"}]}]`)
		case "/api/v1/repos/o/r/issues/1/timeline":
			// PR 2 lands after the open list is read but before its turn.
			e := <-ready
			e.labels.mu.Lock()
			e.labels.landed[2] = "b"
			e.labels.mu.Unlock()
			e.syncLabels()
			fmt.Fprint(w, "[]")
		case "/api/v1/repos/o/r/labels":
			fmt.Fprint(w, `[{"id":2,"name":"done"}]`)
		case "/api/v1/repos/o/r/pulls/2":
			reads.Add(1)
			fmt.Fprint(w, `{"merged":true,"state":"closed","base":{"ref":"main"},"head":{"sha":"b"},"labels":[{"id":2,"name":"done"}]}`)
		case "/api/v1/repos/o/r/issues/2/timeline":
			t.Error("read a timeline after confirming the merge")
			fmt.Fprint(w, "[]")
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	cfg := Config{Owner: "o", Repo: "r", Base: "main", QueueLabels: &QueueLabels{Queued: []string{"waiting"}, Merged: []string{"done"}}}
	e := New(cfg, forge.New(server.URL, ""), newMock(-1))
	defer e.StopLabels()
	ready <- e
	e.syncLabels()
	waitForScan(t, e.labels)
	if reads.Load() != 1 || len(e.labels.landed) != 0 {
		t.Fatalf("merge reads %d, pending %v", reads.Load(), e.labels.landed)
	}
}

func TestQueueLabelLifecycle(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string, 4)}
	cfg := Config{
		Owner: "example", Repo: "project", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		BatchLinger: time.Minute,
		QueueLabels: &QueueLabels{Queued: []string{"waiting"}, Testing: []string{"testing"}, Merged: []string{"done"}},
	}
	e := New(cfg, m, m)
	now := time.Now()
	e.now = func() time.Time { return now }
	drive(t, e, 1)
	m.expect(t, "1  [waiting]")
	now = now.Add(time.Minute)
	drive(t, e, 1)
	m.expect(t, "1 head-1 [testing]")
	drive(t, e, 1)
	m.advanceNative()
	drive(t, e, 1)
	m.expect(t, "1 head-1 [done]")
}

func TestSplitReturnsBothHalvesToQueuedLabels(t *testing.T) {
	m := &labelMock{newMock(2, 1, 2), make(chan string, 4)}
	e := New(Config{
		Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		QueueLabels: &QueueLabels{Queued: []string{"waiting"}, Testing: []string{"testing"}},
	}, m, m)
	defer e.StopLabels()
	drive(t, e, 2)
	for _, n := range []int{1, 2} {
		if got := e.labels.previous[n]; got.sha != "" || fmt.Sprint(got.names) != "[waiting]" {
			t.Errorf("PR %d after split = %v", n, got)
		}
	}
}

func TestTestingLabelsFollowRequeueAndCancellation(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string, 4)}
	m.runStatus = "running"
	e := New(Config{
		Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		QueueLabels: &QueueLabels{Queued: []string{"waiting"}, Testing: []string{"testing"}},
	}, m, m)
	defer e.StopLabels()
	drive(t, e, 1)
	m.expect(t, "1 head-1 [testing]")
	m.prs[1].Head.Sha = "next"
	drive(t, e, 1)
	// The new head is staged again in the same reconcile.
	m.expect(t, "1 next [testing]")
	m.automerge[1] = false
	drive(t, e, 1)
	m.expect(t, "1  []")
}

func TestMergedLabelsAfterRestart(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string, 4)}
	cfg := Config{
		Owner: "example", Repo: "project", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		Checkpoint:  &memoryCheckpointStore{},
		QueueLabels: &QueueLabels{Merged: []string{"done", "release"}},
	}
	drive(t, New(cfg, m, m), 2)
	if len(m.updates) != 0 {
		t.Fatal("green gate labeled the PR before merge confirmation")
	}
	m.advanceNative()
	drive(t, New(cfg, m, m), 1)
	m.expect(t, "1 head-1 [done release]")
}

func TestRestartRetriesUnacknowledgedMergedLabels(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string)}
	cfg := Config{
		Owner: "example", Repo: "project", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		Checkpoint:  &memoryCheckpointStore{},
		QueueLabels: &QueueLabels{Merged: []string{"done"}},
	}
	e := New(cfg, m, m)
	drive(t, e, 2)
	m.advanceNative()
	drive(t, e, 1)
	// The unbuffered write cannot finish before shutdown. The active
	// batch has already left the queue and cannot prove the merge again.
	e.StopLabels()
	restarted := &labelMock{m.mock, make(chan string, 1)}
	resumed := New(cfg, restarted, restarted)
	defer resumed.StopLabels()
	drive(t, resumed, 1)
	restarted.expect(t, "1 head-1 [done]")
}

type delayedLabelMock struct {
	*mock
	started chan context.Context
}

func (m *delayedLabelMock) SyncPRLabels(ctx context.Context, _, _, _ string, _ int, _ string, _ bool, _, _ []string) error {
	select {
	case m.started <- ctx:
	case <-ctx.Done():
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestRenewalLossCancelsLabelsUntilReacquisition(t *testing.T) {
	m := &delayedLabelMock{newMock(-1, 1), make(chan context.Context, 1)}
	lease := &renewableLease{mock: m.mock}
	e := New(Config{
		Lease: lease, LeaseTTL: 150 * time.Millisecond, LeaseHolderID: "first",
		QueueLabels: &QueueLabels{Queued: []string{"waiting"}},
	}, m, m)
	defer e.StopLabels()
	acquire := func() {
		if ok, err := e.acquireLease(t.Context()); err != nil || !ok {
			t.Fatalf("acquire: %v, %v", ok, err)
		}
	}
	acquire()
	e.queueFirstSeen[1] = time.Now()
	e.syncLabels()
	var request context.Context
	select {
	case request = <-m.started:
	case <-time.After(time.Second):
		t.Fatal("label request did not start")
	}
	ctx, stop := e.keepLease(t.Context(), lease, false)
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		stop()
		t.Fatal("lease loss did not stop reconciliation")
	}
	stop()
	if request.Err() == nil {
		t.Fatal("former owner still has a live label request")
	}
	acquire()
	if e.labels.ctx.Err() != nil {
		t.Fatal("new owner inherited a cancelled worker")
	}
}

func TestObsoleteLabelRequestIsCancelled(t *testing.T) {
	for _, change := range []string{"release", "push", "withdraw"} {
		t.Run(change, func(t *testing.T) {
			m := &delayedLabelMock{newMock(-1, 1), make(chan context.Context, 1)}
			cfg := Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue", QueueLabels: &QueueLabels{Testing: []string{"testing"}}}
			e := New(cfg, m, m)
			defer e.StopLabels()
			drive(t, e, 1)
			var request context.Context
			select {
			case request = <-m.started:
			case <-time.After(time.Second):
				t.Fatal("testing update did not start")
			}
			switch change {
			case "push":
				m.prs[1].Head.Sha = "replacement"
			case "withdraw":
				m.automerge[1] = false
				m.runStatus = "running"
			}
			drive(t, e, 1)
			if request.Err() == nil {
				t.Fatal("obsolete testing update still in flight")
			}
		})
	}
}

func TestLabelWorkerDoesNotHoldMerge(t *testing.T) {
	m := &labelMock{newMock(-1, 1), make(chan string)}
	cfg := Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", QueueLabels: &QueueLabels{}}
	if New(cfg, m, m).labels != nil {
		t.Fatal("empty settings started label processing")
	}
	cfg.QueueLabels.Testing = []string{"testing"}
	e := New(cfg, m, m)
	defer e.StopLabels()
	// An unbuffered channel holds the label request until cancellation.
	done := make(chan struct{})
	go func() {
		drive(t, e, 2)
		m.advanceNative()
		drive(t, e, 1)
		close(done)
	}()
	select {
	case <-done:
		if len(m.merged) != 1 || len(e.active) != 0 {
			t.Fatal("merge did not finish")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("label request held the queue")
	}
}

func TestScanRepairsTrackedLabelsOnlyOnCurrentHead(t *testing.T) {
	var writes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls":
			w.Header().Set("X-Total-Count", "3")
			fmt.Fprint(w, `[{"number":1,"state":"open","base":{"ref":"main"},"head":{"sha":"a"}},
				{"number":2,"state":"open","base":{"ref":"main"},"head":{"sha":"new"}},
				{"number":3,"state":"open","base":{"ref":"main"},"head":{"sha":"b"},"labels":[{"id":1,"name":"testing"}]}]`)
		case "/api/v1/repos/o/r/labels":
			fmt.Fprint(w, `[{"id":1,"name":"testing"}]`)
		case "/api/v1/repos/o/r/pulls/1":
			fmt.Fprint(w, `{"state":"open","base":{"ref":"main"},"head":{"sha":"a"}}`)
		case "/api/v1/repos/o/r/issues/1/labels":
			if r.Method == http.MethodPost {
				writes.Add(1)
			}
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	cfg := Config{Owner: "o", Repo: "r", Base: "main", QueueLabels: &QueueLabels{Testing: []string{"testing"}}}
	q := newLabelQueue(cfg.QueueLabels, forge.New(server.URL, ""))
	defer q.stop()
	q.previous = make(map[int]labelTarget)
	for i, sha := range []string{"a", "old", "b"} {
		q.previous[i+1] = labelTarget{sha: sha, names: cfg.QueueLabels.Testing}
	}
	q.run(cfg, slog.Default(), true, labelScan{})
	if got := writes.Load(); got != 1 {
		t.Fatalf("got %d repair writes, want 1", got)
	}
}

func TestScanLeavesFailedUpdateForNextReconcile(t *testing.T) {
	var writes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const pr = `{"number":1,"state":"open","base":{"ref":"main"},"head":{"sha":"a"}}`
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls":
			w.Header().Set("X-Total-Count", "1")
			fmt.Fprint(w, "["+pr+"]")
		case "/api/v1/repos/o/r/pulls/1":
			fmt.Fprint(w, pr)
		case "/api/v1/repos/o/r/labels":
			fmt.Fprint(w, `[{"id":1,"name":"waiting"}]`)
		case "/api/v1/repos/o/r/issues/1/labels":
			if writes.Add(1) == 1 {
				w.WriteHeader(http.StatusUnprocessableEntity)
			}
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	cfg := Config{Owner: "o", Repo: "r", Base: "main", QueueLabels: &QueueLabels{Queued: []string{"waiting"}}}
	e := New(cfg, forge.New(server.URL, ""), newMock(-1))
	defer e.StopLabels()
	e.queueFirstSeen[1] = time.Now()
	for i := range 2 {
		e.syncLabels()
		waitForScan(t, e.labels)
		if writes.Load() != int32(i+1) || len(e.labels.failed) != 1-i {
			t.Fatalf("pass %d: %d writes, %d failures pending", i+1, writes.Load(), len(e.labels.failed))
		}
	}
}

func TestWaitingScanCoalescesRapidReconciles(t *testing.T) {
	var scans atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/pulls" {
			t.Errorf("unexpected request: %s", r.URL.Path)
		}
		if scans.Add(1) == 1 {
			w.WriteHeader(http.StatusConflict)
			return
		}
		fmt.Fprint(w, "[]")
	}))
	defer server.Close()
	cfg := Config{Owner: "o", Repo: "r", Base: "main", QueueLabels: &QueueLabels{Queued: []string{"waiting"}}}
	e := New(cfg, forge.New(server.URL, ""), newMock(-1, 1))
	defer e.StopLabels()
	now := time.Now()
	e.now = func() time.Time { return now }
	e.queueFirstSeen[1] = now
	q := e.labels
	q.previous = map[int]labelTarget{1: {names: cfg.QueueLabels.Queued}}
	for i, want := range []int32{1, 2, 2, 3} {
		if i == 3 {
			now = now.Add(30 * time.Second)
		}
		e.syncLabels()
		waitForScan(t, q)
		if got := scans.Load(); got != want {
			t.Fatalf("reconcile %d: got %d scans, want %d", i, got, want)
		}
	}
}

func TestWaitingLabelsBeyondFirstPage(t *testing.T) {
	var applied atomic.Bool
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls":
			if r.URL.Query().Get("page") == "1" {
				_ = json.NewEncoder(w).Encode(make([]forge.PullRequest, 50))
				return
			}
			fmt.Fprint(w, `[{"number":51,"state":"open","base":{"ref":"main"},"head":{"sha":"next"}},
				{"number":52,"state":"open","base":{"ref":"main"},"head":{"sha":"last"}}]`)
		case "/api/v1/repos/o/r/pulls/1", "/api/v1/repos/o/r/pulls/2":
			reads.Add(1)
			fmt.Fprint(w, `{"state":"open","base":{"ref":"main"}}`)
		case "/api/v1/repos/o/r/labels":
			fmt.Fprint(w, `[{"id":1,"name":"waiting"}]`)
		case "/api/v1/repos/o/r/pulls/51":
			fmt.Fprint(w, `{"number":51,"state":"open","base":{"ref":"main"},"head":{"sha":"next"}}`)
		case "/api/v1/repos/o/r/issues/51/labels":
			if reads.Load() == 2 {
				t.Error("waiting label delayed behind the entire backlog")
			}
			applied.Store(r.Method == http.MethodPost)
		case "/api/v1/repos/o/r/issues/52/timeline":
			if reads.Load() != 2 {
				t.Error("next schedule lookup overtook a pending tracked update")
			}
			if !applied.Load() {
				t.Error("waiting label delayed behind unrelated timeline reads")
			}
			fmt.Fprint(w, "[]")
		case "/api/v1/repos/o/r/issues/51/timeline":
			if r.URL.Query().Get("page") == "1" {
				fmt.Fprint(w, `[{"type":"pull_scheduled_merge","id":1}]`)
				return
			}
			fmt.Fprint(w, "[]")
		case "/api/v1/repos/o/r/branch_protections":
			fmt.Fprint(w, "[]")
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	cfg := Config{Owner: "o", Repo: "r", Base: "main", MaxBatch: 1, QueueLabels: &QueueLabels{Queued: []string{"waiting"}}}
	c := forge.New(server.URL, "")
	q := newLabelQueue(cfg.QueueLabels, c)
	defer q.stop()
	q.pending[1], q.pending[2] = labelTarget{}, labelTarget{}
	q.run(cfg, slog.Default(), true, labelScan{})
	if reads.Load() != 2 {
		t.Fatal("tracked updates not drained")
	}
	if !applied.Load() {
		t.Fatal("missing waiting label on last page")
	}
}

func TestLargeBatchHeadReads(t *testing.T) {
	m := newMock(-1)
	a := &activeBatch{}
	for n := 1; n <= 22; n++ {
		m.addPR(n)
		a.prs = append(a.prs, *m.prs[n])
	}
	e := New(Config{Base: "main"}, m, m)
	reads := 0
	m.beforeGetPR = func(int) { reads++ }
	for _, check := range []func(context.Context, *activeBatch) (bool, error){e.invalidateStaleActive, e.requeueActiveIfHeadChanged} {
		if changed, err := check(t.Context(), a); changed || err != nil {
			t.Fatalf("unchanged batch: %v %v", changed, err)
		}
	}
	if reads != 0 || m.listCalls != 2 {
		t.Fatalf("two checks used %d individual and %d list reads", reads, m.listCalls)
	}
	m.prs[22].State = "closed"
	m.getPRErrors[22] = 1
	if _, err := e.invalidateStaleActive(t.Context(), a); err == nil {
		t.Fatal("missing list entry needs an individual check")
	}
}

func TestSlowTestingLabelDoesNotBlockOtherHeads(t *testing.T) {
	m := &delayedLabelMock{newMock(-1, 1, 2, 3, 4, 5), make(chan context.Context, 5)}
	e := New(Config{Base: "main", StagingBranch: "stage", QueueLabels: &QueueLabels{Testing: []string{"testing"}}}, m, m)
	defer e.StopLabels()
	drive(t, e, 1)
	var requests []context.Context
	for range 4 {
		select {
		case ctx := <-m.started:
			requests = append(requests, ctx)
		case <-time.After(time.Second):
			t.Fatal("one slow testing label blocked unrelated heads")
		}
	}
	q := e.labels
	q.mu.Lock()
	active := len(q.active)
	q.mu.Unlock()
	if active != 4 {
		t.Fatalf("expected four active writes, got %d", active)
	}
	e.StopLabels()
	waitForScan(t, q)
	for _, ctx := range requests {
		if ctx.Err() == nil {
			t.Fatal("worker kept a request after shutdown")
		}
	}
}

func TestWaitingHeadsBetweenFullScans(t *testing.T) {
	var lists, reads, writes atomic.Int32
	var head atomic.Value
	head.Store("one")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls":
			w.Header().Set("X-Total-Count", "2")
			lists.Add(1)
			fmt.Fprintf(w, `[{"number":1,"state":"open","base":{"ref":"main"},"head":{"sha":"a"}},{"number":2,"state":"open","base":{"ref":"main"},"head":{"sha":%q}}]`, head.Load())
		case "/api/v1/repos/o/r/branch_protections":
			fmt.Fprint(w, "[]")
		case "/api/v1/repos/o/r/issues/1/timeline", "/api/v1/repos/o/r/issues/2/timeline":
			if r.URL.Query().Get("page") != "1" {
				fmt.Fprint(w, "[]")
				return
			}
			if r.URL.Path == "/api/v1/repos/o/r/issues/2/timeline" {
				reads.Add(1)
			}
			fmt.Fprint(w, `[{"type":"pull_scheduled_merge","id":1}]`)
		case "/api/v1/repos/o/r/labels":
			fmt.Fprint(w, `[{"id":1,"name":"waiting"}]`)
		case "/api/v1/repos/o/r/pulls/1":
			fmt.Fprint(w, `{"number":1,"state":"open","base":{"ref":"main"},"head":{"sha":"a"}}`)
		case "/api/v1/repos/o/r/pulls/2":
			fmt.Fprintf(w, `{"number":2,"state":"open","base":{"ref":"main"},"head":{"sha":%q}}`, head.Load())
		case "/api/v1/repos/o/r/issues/2/labels":
			writes.Add(1)
			fmt.Fprint(w, "[]")
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
	}))
	defer srv.Close()
	cfg := Config{Owner: "o", Repo: "r", Base: "main", MaxBatch: 1, QueueLabels: &QueueLabels{Queued: []string{"waiting"}}}
	e := New(cfg, forge.New(srv.URL, ""), newMock(-1))
	defer e.StopLabels()
	now := time.Now()
	e.now = func() time.Time { return now }
	for i, sha := range []string{"one", "one", "two"} {
		head.Store(sha)
		ready, err := e.readyPRs(t.Context(), e.logger)
		if err != nil {
			t.Fatal(err)
		}
		e.active = []*activeBatch{{prs: ready}}
		e.syncLabels()
		waitForScan(t, e.labels)
		want := []int32{1, 1, 2}[i]
		if lists.Load() != int32(i+1) || reads.Load() != want || writes.Load() != want {
			t.Fatalf("pass %d: lists=%d checks=%d writes=%d", i, lists.Load(), reads.Load(), writes.Load())
		}
	}
}
