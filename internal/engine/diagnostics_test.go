package engine

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

func TestMissingQueueCheckWarning(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `[{"rule_name":"main","enable_status_check":true,"status_check_contexts":["other"]}]`)
	}))
	defer srv.Close()
	var logs strings.Builder
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "private-setting",
		Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, forge.New(srv.URL, "token"), newMock(-1))
	if _, err := e.admissionGate(t.Context()); err == nil {
		t.Fatal("accepted missing queue status")
	}
	for _, field := range []string{`"level":"WARN"`, `"event":"queue_status_not_required"`, "require the queue status", `"base":"main"`} {
		if !strings.Contains(logs.String(), field) || strings.Contains(logs.String(), "private-setting") {
			t.Fatalf("expected safe guidance with %s, got %s", field, logs.String())
		}
	}
}

func TestFailedRevocationDiagnostic(t *testing.T) {
	var logs strings.Builder
	f := &releaseFault{mock: newMock(-1, 1)}
	e := New(Config{Base: "main", StatusCtx: "queue",
		Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, f, f.mock)
	drive(e, 1)
	if err := e.Reconcile(t.Context()); err != nil || f.latestStatus[1].Status != "success" {
		t.Fatalf("missing release: %v %v", err, f.statuses)
	}
	logs.Reset()
	f.automerge[1], f.scheduleLive[1], f.failRevoke = false, false, true
	if err := e.Reconcile(t.Context()); err == nil {
		t.Fatal("expected failed revocation")
	}
	for _, field := range []string{`"event":"merge_recovery_failed"`, `"operation":"revoke"`, `"pr":1`, `"head_sha":"head-1"`, `"staging_sha":"` + e.active[0].stagingSHA + `"`} {
		if !strings.Contains(logs.String(), field) || strings.Contains(logs.String(), "revocation unavailable") {
			t.Fatalf("expected safe diagnostic with %s, got %s", field, logs.String())
		}
	}
}

type unavailableStatus struct{ *mock }

func (f unavailableStatus) SetCommitStatus(ctx context.Context, owner, repo, sha, name, state, desc, target string) error {
	if err := f.mock.SetCommitStatus(ctx, owner, repo, sha, name, state, desc, target); err != nil {
		return fmt.Errorf("private-driver-output: %w", forge.ErrUnavailable)
	}
	return nil
}

func TestDeferredReleaseWriteDiagnostic(t *testing.T) {
	for _, tc := range []struct{ operation, event, state string }{
		{"claim", "merge_release_failed", "pending"},
		{"revoke", "merge_recovery_failed", "error"},
	} {
		t.Run(tc.operation, func(t *testing.T) {
			var logs strings.Builder
			m := newMock(-1, 1)
			e := New(Config{Base: "main", StatusCtx: "queue",
				Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, unavailableStatus{m}, m)
			drive(e, 1)
			if tc.operation == "revoke" {
				if err := e.Reconcile(t.Context()); err != nil || m.latestStatus[1].Status != "success" {
					t.Fatalf("missing release: %v %v", err, m.statuses)
				}
				m.changeReleasedHead("new")
			}
			logs.Reset()
			m.failStatusState, m.failStatusCount = tc.state, 1
			if err := e.Reconcile(t.Context()); err != nil || m.failStatusCount != 0 || len(e.active) != 1 {
				t.Fatalf("expected deferred write: %v %v", err, m.statuses)
			}
			for _, field := range []string{`"event":"` + tc.event + `"`, `"operation":"` + tc.operation + `"`,
				`"pr":1`, `"head_sha":"head-1"`, `"staging_sha":"` + e.active[0].stagingSHA + `"`} {
				if !strings.Contains(logs.String(), field) || strings.Contains(logs.String(), "private-driver-output") {
					t.Fatalf("expected safe diagnostic with %s, got %s", field, logs.String())
				}
			}
		})
	}
}
