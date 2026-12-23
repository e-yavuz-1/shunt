package engine

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

func TestObserveBatch(t *testing.T) {
	m := newMock(-1, 1)
	var logs bytes.Buffer
	e := New(Config{
		Owner: "org", Repo: "app", Base: "main", StagingBranch: "stage", StatusCtx: "queue",
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	}, m, m)
	drive(e, 4)
	var events []string
	for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
		var entry map[string]any
		if err := json.Unmarshal(line, &entry); err != nil {
			t.Fatal(err)
		}
		event, _ := entry["event"].(string)
		events = append(events, event)
		if entry["owner"] != "org" || entry["repo"] != "app" || entry["base"] != "main" {
			t.Errorf("missing queue fields: %s", line)
		}
		if event != "pr_queued" && (entry["staging_branch"] != m.stagingBranches[0] || entry["staging_sha"] != "stage-[1]") {
			t.Errorf("missing staging fields: %s", line)
		}
	}
	if got := strings.Join(events, ","); got != "pr_queued,staged,gate_success,merge_released,landed" {
		t.Fatalf("events = %q", got)
	}
}

func TestObserveDecisions(t *testing.T) {
	m := newMock(2, 1, 2, 3, 4)
	m.automerge[4] = false
	m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"ci"}}
	for _, n := range []int{1, 2} {
		m.latestStatus[n] = forge.CommitStatus{Context: "ci", Status: "success", Description: "private detail"}
	}
	var logs bytes.Buffer
	e := New(Config{
		Owner: "org", Repo: "app", Base: "main", StagingBranch: "stage", StatusCtx: "queue",
		Logger:     slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Checkpoint: &memoryCheckpointStore{},
	}, m, m)
	drive(e, 2)
	drive(New(e.cfg, m, m), 1)
	for _, field := range []string{`"event":"pr_blocked"`, `"head_sha":"head-3"`, `"check":"ci"`, `"status":"missing"`, `"event":"pr_skipped"`, `"event":"required_check"`, `"event":"bisected"`, `"event":"checkpoint_restored"`} {
		if !strings.Contains(logs.String(), field) {
			t.Errorf("missing %s", field)
		}
	}
	if strings.Contains(logs.String(), "private detail") {
		t.Fatal("leaked a check description")
	}
}

func TestObserveExplain(t *testing.T) {
	m := newMock(-1, 1, 2, 3, 4, 5)
	m.automerge[4] = false
	m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"ci"}}
	for _, n := range []int{1, 2, 5} {
		m.latestStatus[n] = forge.CommitStatus{Context: "ci", Status: "success"}
	}
	reports := &Reports{}
	e := New(Config{Base: "main", Reports: reports}, m, m)
	e.active = []*activeBatch{{prs: []forge.PullRequest{*m.prs[2]}}}
	e.pending = [][]int{{5}}
	e.publishReport()
	key := e.metricLabels()
	rows, err := reports.Explain(t.Context(), key)
	if err != nil || len(rows) != 5 {
		t.Fatalf("explain: %v, %v", rows, err)
	}
	for i, want := range []string{"active", "pending", "waiting", "blocked", "unscheduled"} {
		row := rows[i]
		if row.Code != want || row.Next == "" || row.SHA == "" || row.Eligible != (i < 3) || i < 3 && row.Position != i+1 {
			t.Errorf("row %d: %+v, want %s", i, row, want)
		}
	}
	if rows[3].Check != "ci" || rows[3].Status != "missing" || len(m.calls)+len(m.staged) != 0 {
		t.Fatalf("unexpected evidence or writes: %v %v", rows, m.calls)
	}
	m.prs[2].Head.Sha = "new"
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 20 {
			e.publishReport()
		}
	}()
	rows, err = reports.Explain(t.Context(), key)
	<-done
	if err != nil || rows[0].Code != "changed" || rows[0].SHA != "new" {
		t.Fatalf("stale head: %+v, %v", rows, err)
	}
	reports.Forget(key)
	if _, err := reports.Explain(t.Context(), key); err != ErrNoReport {
		t.Fatalf("retired report: %v", err)
	}
}

func TestObserveLinger(t *testing.T) {
	m := newMock(-1, 1)
	var logs bytes.Buffer
	e := New(Config{Base: "main", BatchLinger: time.Hour, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, m, m)
	drive(e, 2)
	if strings.Count(logs.String(), `"event":"pr_queued"`) != 1 || len(m.staged) != 0 {
		t.Fatal("expected one entry event before staging")
	}
}
