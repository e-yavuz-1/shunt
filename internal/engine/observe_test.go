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
		Logger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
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

func TestObserveLinger(t *testing.T) {
	m := newMock(-1, 1)
	var logs bytes.Buffer
	e := New(Config{Base: "main", BatchLinger: time.Hour, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, m, m)
	drive(e, 2)
	if strings.Count(logs.String(), `"event":"pr_queued"`) != 1 || len(m.staged) != 0 {
		t.Fatal("expected one entry event before staging")
	}
}
