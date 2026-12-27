package engine

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
)

func TestStaleCancellationDoesNotBlockCleanup(t *testing.T) {
	started, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	stopped := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-release:
		case <-r.Context().Done():
			close(stopped)
		}
		fmt.Fprint(w, `{"workflow_runs":[]}`)
	}))
	defer srv.Close()
	defer close(release)
	cfg := Config{BotUser: "bot", StagingBranch: "stage", Policy: Policy{StaleWorkflows: "ci.yml"}}
	e := New(cfg, forge.New(srv.URL, ""), newMock(-1))
	a := &activeBatch{runID: "root", stagingBranch: "stage-root-1-r", stagingSHA: "abc"}
	ctx := t.Context()
	go func() {
		e.cancelStaleRuns(ctx, a)
		close(returned)
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("no cancellation lookup")
	}
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("cleanup waited for the cancellation lookup")
	}
	if e.emptyCheckpoint() {
		t.Fatal("unfinished cancellation was not checkpointed")
	}
	snapshot := e.snapshot()
	e.StopLabels()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("queue shutdown left the cancellation lookup running")
	}
	retried := make(chan struct{}, 1)
	recovery := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		retried <- struct{}{}
		fmt.Fprint(w, `{"workflow_runs":[]}`)
	}))
	defer recovery.Close()
	restored := New(cfg, forge.New(recovery.URL, ""), newMock(-1))
	defer restored.StopLabels()
	if err := restored.applySnapshot(ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	select {
	case <-retried:
	case <-time.After(5 * time.Second):
		t.Fatal("lost cleanup on restart")
	}
}

func TestSharedAttemptIsNotCancelled(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, `{"workflow_runs":[]}`)
	}))
	defer srv.Close()
	cfg := Config{BotUser: "bot", StagingBranch: "stage", Policy: Policy{StaleWorkflows: "ci.yml"}}
	e := New(cfg, forge.New(srv.URL, ""), newMock(-1))
	a := &activeBatch{runID: "root", stagingBranch: "stage-root-1-r", stagingSHA: "abc"}
	other := *a
	e.active = []*activeBatch{a, &other}
	e.cancelStaleRuns(t.Context(), a)
	e.staleMu.Lock()
	defer e.staleMu.Unlock()
	if len(e.staleRuns) != 0 || calls.Load() != 0 {
		t.Fatal("started cancellation for a shared attempt")
	}
}

type cleanupLease struct {
	alwaysHeldLease
	t *testing.T
}

func (l cleanupLease) RenewLease(ctx context.Context, _ checkpoint.QueueKey, _ string, _ time.Duration) (bool, error) {
	// A list, jobs lookup and POST can each wait eleven grants at 2/s.
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) < 16*time.Second {
		l.t.Error("cleanup has no bounded budget for three background requests")
	}
	return true, nil
}

func TestCancelOnlyStaleStagingPush(t *testing.T) {
	const run = `{"id":1,"workflow_id":"ci.yml","commit_sha":"abc","prettyref":"stage-root-1-r","event":"push","trigger_event":"push","trigger_user":{"login":"bot"},"status":"waiting"}`
	var cancelled atomic.Int32
	done := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch strings.TrimPrefix(r.URL.Path, "/api/v1/repos/o/r/") {
		case "branch_protections":
			fmt.Fprint(w, `[{"rule_name":"stage-root-1-r"}]`)
		case "actions/runs":
			if r.URL.Query().Get("page") == "2" {
				fmt.Fprint(w, `{"workflow_runs":[]}`)
				return
			}
			rows := []string{run}
			for i, field := range []string{"ci.yml", "abc", "stage-root-1-r", "push", "bot", "waiting"} {
				row := strings.Replace(run, field, "other", 1)
				rows = append(rows, strings.Replace(row, `"id":1`, fmt.Sprintf(`"id":%d`, i+2), 1))
			}
			rows = append(rows, strings.Replace(run, `"id":1`, `"id":8`, 1))
			fmt.Fprintf(w, `{"workflow_runs":[%s]}`, strings.Join(rows, ","))
		case "actions/runs/8/jobs":
			fmt.Fprint(w, `[{"run_id":8,"attempt":2}]`)
		case "actions/runs/1/jobs":
			fmt.Fprint(w, `[{"run_id":1,"attempt":1}]`)
		case "actions/runs/1/cancel":
			if r.Method != http.MethodPost {
				t.Error("expected POST")
			}
			cancelled.Add(1)
			done <- struct{}{}
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	cfg := Config{Owner: "o", Repo: "r", Base: "main", BotUser: "bot", StagingBranch: "stage"}
	cfg.Lease = cleanupLease{t: t}
	for _, names := range []string{"", "ci.yml"} {
		cfg.Policy.StaleWorkflows = names
		e := New(cfg, forge.New(srv.URL, ""), newMock(-1))
		a := &activeBatch{runID: "root", stagingBranch: "stage-root-1-r", stagingSHA: "abc", prs: []forge.PullRequest{{Number: 1}}}
		e.active = []*activeBatch{a}
		e.requeueChangedActive(t.Context(), a)
		if names == "" && cancelled.Load() != 0 {
			t.Fatal("cancelled a run with the policy disabled")
		}
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("missing cancellation")
	}
	if cancelled.Load() != 1 {
		t.Fatalf("cancelled %d runs, want one", cancelled.Load())
	}
}

func TestStaleCancellationBacklog(t *testing.T) {
	entered, gate := make(chan struct{}, 2), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-gate
		fmt.Fprint(w, `{"workflow_runs":[]}`)
	}))
	defer srv.Close()
	defer close(gate)
	cfg := Config{BotUser: "bot", StagingBranch: "stage", Policy: Policy{StaleWorkflows: "ci.yml"}}
	e := New(cfg, forge.New(srv.URL, ""), newMock(-1))
	defer e.StopLabels()
	for _, branch := range []string{"stage-root-1-r", "stage-root-2-r"} {
		e.cancelStaleRuns(t.Context(), &activeBatch{runID: "root", stagingBranch: branch, stagingSHA: "abc"})
	}
	for i := range 2 {
		select {
		case <-entered:
			gate <- struct{}{}
		case <-time.After(3 * time.Second):
			t.Fatalf("lost cancellation %d", i+1)
		}
	}
}

func TestReclaimedStagingBranch(t *testing.T) {
	started, stopped, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
			close(stopped)
		case <-finish:
		}
	}))
	defer srv.Close()
	defer close(finish)
	cfg := Config{BotUser: "bot", StagingBranch: "stage", Policy: Policy{StaleWorkflows: "ci.yml"}}
	e := New(cfg, forge.New(srv.URL, ""), newMock(-1))
	defer e.StopLabels()
	a := &activeBatch{runID: "root", stagingBranch: "stage-root-1-r", stagingSHA: "abc"}
	e.cancelStaleRuns(t.Context(), a)
	select {
	case <-started:
	case <-time.After(4 * time.Second):
		t.Fatal("missing lookup")
	}
	e.active = []*activeBatch{a}
	e.recordStaged(a)
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("reclaimed branch still targeted by cancellation")
	}
}
