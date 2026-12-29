package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/engine"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/metrics"
)

func TestDaemonFinishesCurrentReconcileOnShutdown(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	finished := make(chan error, 1)
	err := runDaemon(ctx, slog.Default(), "127.0.0.1:0", http.NewServeMux(), time.Hour, nil, func(tick context.Context) {
		stop()
		finished <- tick.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := <-finished; err != nil {
		t.Fatalf("in-flight checkpoint canceled during shutdown: %v", err)
	}
}

func TestShutdownCancelsPendingRequests(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	finished := make(chan error, 1)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		server := r.Context().Value(http.ServerContextKey).(*http.Server)
		if server.ReadHeaderTimeout <= 0 || server.ReadTimeout <= 0 || server.IdleTimeout <= 0 || server.WriteTimeout <= routeTimeout {
			t.Error("missing HTTP time limits or insufficient time for routing")
		}
		stop()
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
			t.Error("handler still waiting after daemon shutdown")
		}
	})
	go func() {
		finished <- serveHealth(ctx, slog.Default(), listener, handler)
	}()
	client := http.Client{Timeout: 4 * time.Second}
	res, err := client.Get("http://" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}

func TestRequiredChecks(t *testing.T) {
	const run = `{"id":42,"workflow_id":"ci.yml","index_in_repo":7,"commit_sha":"abc","prettyref":"stage","event":"push","status":"success"}`
	const job = `{"run_id":42,"name":"build","attempt":1,"status":"success"}`
	for _, tc := range []struct {
		name, workflows, jobs, runs, results string
		pass                                 bool
	}{
		{"default", "", "", run, "", true},
		{"present", "ci.yml", "ci.yml:build", run, job, true},
		{"later failure", "ci.yml", "", run, "", false},
		{"workflow only", " ci.yml ", "", run, "", true},
		{"job only", "", "ci.yml:build", run, job, true},
		{"skipped workflow", "ci.yml", "", strings.Replace(run, "success", "skipped", 1), "", false},
		{"newer job failed", "", "ci.yml:build", run, job + "," + strings.NewReplacer("success", "failure", "attempt\":1", "attempt\":2").Replace(job), false},
		{"missing workflow", "ci.yml,lint.yml", "", run, "", false},
		{"missing job", "", "ci.yml:build,ci.yml:test", run, job, false},
		{"skipped", "", "ci.yml:build", run, strings.Replace(job, "success", "skipped", 1), false},
		{"other run", "", "ci.yml:build", run, strings.Replace(job, "42", "41", 1), false},
		{"another event", "ci.yml", "", strings.Replace(run, "push", "release", 1), "", false},
		{"other branch", "ci.yml", "", strings.Replace(run, "stage", "other", 1), "", false},
		{"other commit", "ci.yml", "", strings.Replace(run, "abc", "old", 1), "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SHUNT_REQUIRED_WORKFLOWS", tc.workflows)
			t.Setenv("SHUNT_REQUIRED_JOBS", tc.jobs)
			t.Setenv("SHUNT_FORGE_RATE_PER_SECOND", "1000")
			cfg, err := forgeConfigFromEnv()
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v1/repos/o/r/actions/runs":
					if tc.name == "later failure" {
						row := run
						if r.URL.Query().Get("page") == "2" {
							row = strings.NewReplacer("42", "43", "7", "8", "success", "failure").Replace(run)
						}
						io.WriteString(w, `{"workflow_runs":[`+row+`],"total_count":2}`)
						return
					}
					if r.URL.Query().Get("page") == "2" {
						io.WriteString(w, `{"workflow_runs":[],"total_count":1}`)
						return
					}
					io.WriteString(w, `{"workflow_runs":[`+tc.runs+`],"total_count":1}`)
				case "/api/v1/repos/o/r/actions/runs/42/jobs":
					if tc.jobs == "" {
						t.Error("unexpected job lookup")
					}
					io.WriteString(w, "["+tc.results+"]")
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			c, err := forge.NewWithConfig(server.URL, "", cfg)
			if err != nil {
				t.Fatal(err)
			}
			status, err := c.RunStatus(t.Context(), "o", "r", "abc", "stage")
			if err != nil || (status == "success") != tc.pass {
				t.Fatalf("status %q, error %v, want success=%v", status, err, tc.pass)
			}
		})
	}
}

func TestInvalidRequiredChecks(t *testing.T) {
	for _, jobs := range []string{"build", "ci.yml:", ":build", "ci.yml:build,"} {
		t.Setenv("SHUNT_REQUIRED_JOBS", jobs)
		if _, err := forgeConfigFromEnv(); err == nil {
			t.Fatalf("accepted %q", jobs)
		}
	}
}

func TestQueueLabelsFromEnv(t *testing.T) {
	for _, tc := range []struct {
		name, queued, testing, merged string
		want                          engine.QueueLabels
	}{
		{"disabled", "", " ,\t, ", ",,", engine.QueueLabels{}},
		{"queued only", "waiting", "", "", engine.QueueLabels{Queued: []string{"waiting"}}},
		{"testing only", "", "in progress", "", engine.QueueLabels{Testing: []string{"in progress"}}},
		{"merged only", "", "", "done, release", engine.QueueLabels{Merged: []string{"done", "release"}}},
		{"shared labels", " queue/wait, shared,queue/wait ", "shared, ,CI,shared", " done,shared,done,", engine.QueueLabels{
			Queued:  []string{"queue/wait", "shared"},
			Testing: []string{"shared", "CI"},
			Merged:  []string{"done", "shared"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SHUNT_QUEUED_LABELS", tc.queued)
			t.Setenv("SHUNT_TESTING_LABELS", tc.testing)
			t.Setenv("SHUNT_MERGED_LABELS", tc.merged)
			if got := queueLabelsFromEnv(); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("labels = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestLogLevel(t *testing.T) {
	for value, minimum := range map[string]slog.Level{
		"":       slog.LevelInfo,
		"debug":  slog.LevelDebug,
		"info":   slog.LevelInfo,
		" WARN ": slog.LevelWarn,
		"error":  slog.LevelError,
	} {
		t.Setenv("SHUNT_LOG_LEVEL", value)
		logger, err := newLogger(io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		child := logger.With("component", "engine")
		for _, level := range []slog.Level{slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError} {
			if child.Enabled(t.Context(), level) != (level >= minimum) {
				t.Errorf("SHUNT_LOG_LEVEL=%q: unexpected threshold for %s", value, level)
			}
		}
	}
}

func TestInvalidLogLevel(t *testing.T) {
	for _, value := range []string{"private-input", "INFO+1"} {
		t.Setenv("SHUNT_LOG_LEVEL", value)
		var logs strings.Builder
		logger, err := newLogger(&logs)
		if err == nil {
			t.Error("accepted invalid log level")
			continue
		}
		logger.Error("config error", "error", err)
		if !strings.Contains(logs.String(), "SHUNT_LOG_LEVEL") || strings.Contains(logs.String(), value) {
			t.Error("expected the setting name without its value")
		}
	}
}

func TestIgnoredWebhookDoesNotLogInput(t *testing.T) {
	var logs strings.Builder
	t.Setenv("SHUNT_LOG_LEVEL", "debug")
	logger, err := newLogger(&logs)
	if err != nil {
		t.Fatal(err)
	}
	mux := newHTTPMux(metrics.New(), webhookConfig{Logger: logger})
	req := httptest.NewRequest("POST", "/webhook", strings.NewReader("private-body"))
	req.Header.Set("X-Forgejo-Event", "private-event")
	req.Header.Set("Authorization", "private-auth")
	mux.ServeHTTP(httptest.NewRecorder(), req)
	if !strings.Contains(logs.String(), "webhook ignored") || strings.Contains(logs.String(), "private-") {
		t.Error("expected a debug message without request data")
	}
}

func TestInvalidSettingsDoNotEchoValues(t *testing.T) {
	const input = "private-setting"
	t.Setenv("SHUNT_FORGE_RATE_PER_SECOND", input)
	t.Setenv("SHUNT_QUEUE_LEASE_TTL", input)
	_, rateErr := forgeConfigFromEnv()
	_, ttlErr := queueLeaseTTLFromEnv()
	_, styleErr := normalizeMergeStyle(input)
	for _, err := range []error{rateErr, ttlErr, styleErr} {
		if err == nil || strings.Contains(err.Error(), input) || !strings.Contains(err.Error(), "SHUNT_") {
			t.Error("expected a setting name without its value")
		}
	}
}

func TestQueueLimits(t *testing.T) {
	for _, value := range []string{"bad", "-1"} {
		t.Setenv("SHUNT_MAX_BATCH", value)
		if _, _, _, err := queueLimits(); err == nil {
			t.Errorf("accepted batch limit %q", value)
		}
	}
	t.Setenv("SHUNT_MAX_BATCH", "0")
	for _, value := range []string{"0s", "-1s"} {
		t.Setenv("SHUNT_POLL_INTERVAL", value)
		if _, _, _, err := queueLimits(); err == nil {
			t.Errorf("accepted poll interval %q", value)
		}
	}
	t.Setenv("SHUNT_POLL_INTERVAL", "1s")
	t.Setenv("SHUNT_GATE_TIMEOUT", "-1s")
	if _, _, _, err := queueLimits(); err == nil {
		t.Fatal("accepted negative gate timeout")
	}
}

func TestSingleRepoProtectionAtStartup(t *testing.T) {
	if os.Getenv("SHUNT_TEST_PROTECTION") == "1" {
		main()
		return
	}
	for _, tc := range []struct {
		context string
		event   string
	}{
		{"ci", "base_protection_missing"},
		{"merge-*", "base_protection_missing"},
		{"merge-queue", ""},
		{"unreadable", "base_protection_unavailable"},
	} {
		var reads atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/branch_protections") && reads.Add(1) == 1:
				_, _ = io.WriteString(w, `[{"rule_name":"mq/main/staging*","enable_push":true,"enable_push_whitelist":true,"push_whitelist_usernames":["mq-bot"]}]`)
			case strings.HasSuffix(r.URL.Path, "/branch_protections") && tc.context != "unreadable":
				_, _ = io.WriteString(w, `[{"rule_name":"main","enable_status_check":true,"status_check_contexts":["`+tc.context+`"]}]`)
			default:
				http.NotFound(w, r)
			}
		}))
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSingleRepoProtectionAtStartup$")
		// Stop the daemon at listen time, after startup diagnostics.
		cmd.Env = []string{"SHUNT_TEST_PROTECTION=1", "SHUNT_INSTANCE=" + srv.URL, "SHUNT_TOKEN=test", "SHUNT_REPO=o/r", "SHUNT_LISTEN=invalid"}
		out, _ := cmd.CombinedOutput()
		srv.Close()
		before, _, started := strings.Cut(string(out), "single-repo mode")
		if !started || !strings.Contains(before, tc.event) || (tc.event == "" && strings.Contains(before, "base_protection_")) {
			t.Errorf("context %q: expected startup diagnostic %q, got %s", tc.context, tc.event, out)
		}
	}
}

func TestRejectStatusGlobAtStartup(t *testing.T) {
	if os.Getenv("SHUNT_TEST_STATUS_GLOB") == "1" {
		main()
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRejectStatusGlobAtStartup$")
	cmd.Env = []string{"SHUNT_TEST_STATUS_GLOB=1", "SHUNT_INSTANCE=https://example.invalid", "SHUNT_TOKEN=test", "SHUNT_STATUS_CONTEXT=*"}
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "SHUNT_STATUS_CONTEXT") {
		t.Fatalf("expected a status context error before queue setup: %v %s", err, out)
	}
}

func TestRejectInvalidStagingTimeout(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRejectStatusGlobAtStartup$")
	cmd.Env = []string{"SHUNT_TEST_STATUS_GLOB=1", "SHUNT_INSTANCE=https://example.invalid", "SHUNT_TOKEN=test", "SHUNT_STAGING_TIMEOUT=0"}
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "SHUNT_STAGING_TIMEOUT") {
		t.Fatalf("expected an invalid timeout error: %v %s", err, out)
	}
}

func TestForgeConfigFromEnv(t *testing.T) {
	for _, name := range []string{
		"SHUNT_FORGE_RATE_PER_SECOND",
		"SHUNT_FORGE_RATE_BURST",
		"SHUNT_FORGE_RETRY_INITIAL",
		"SHUNT_FORGE_RETRY_MAX",
		"SHUNT_FORGE_RETRY_ATTEMPTS",
		"SHUNT_FORGE_OUTAGE_INITIAL",
		"SHUNT_FORGE_OUTAGE_MAX",
	} {
		t.Setenv(name, "")
	}

	cfg, err := forgeConfigFromEnv()
	if err != nil {
		t.Fatalf("forgeConfigFromEnv defaults: %v", err)
	}
	if cfg != forge.DefaultConfig() {
		t.Fatalf("default config = %#v, want %#v", cfg, forge.DefaultConfig())
	}

	t.Setenv("SHUNT_FORGE_OUTAGE_MAX", "10s")
	if _, err := forgeConfigFromEnv(); err == nil {
		t.Fatal("forgeConfigFromEnv accepted an outage maximum below its initial duration")
	}
}

func TestQueueLeaseTTLFromEnv(t *testing.T) {
	t.Setenv("SHUNT_QUEUE_LEASE_TTL", "")
	ttl, err := queueLeaseTTLFromEnv()
	if err != nil {
		t.Fatalf("queueLeaseTTLFromEnv default: %v", err)
	}
	if ttl != 45*time.Second {
		t.Fatalf("default lease TTL = %s, want 45s", ttl)
	}

	t.Setenv("SHUNT_QUEUE_LEASE_TTL", "90s")
	ttl, err = queueLeaseTTLFromEnv()
	if err != nil {
		t.Fatalf("queueLeaseTTLFromEnv configured: %v", err)
	}
	if ttl != 90*time.Second {
		t.Fatalf("configured lease TTL = %s, want 90s", ttl)
	}

	t.Setenv("SHUNT_QUEUE_LEASE_TTL", "0s")
	if _, err := queueLeaseTTLFromEnv(); err == nil {
		t.Fatal("queueLeaseTTLFromEnv accepted zero TTL")
	}
	t.Setenv("SHUNT_QUEUE_LEASE_TTL", "1ns")
	if _, err := queueLeaseTTLFromEnv(); err == nil {
		t.Fatal("queueLeaseTTLFromEnv accepted a TTL below one microsecond")
	}
}

func TestNewLeaseHolderID(t *testing.T) {
	first, err := newLeaseHolderID()
	if err != nil {
		t.Fatalf("newLeaseHolderID: %v", err)
	}
	second, err := newLeaseHolderID()
	if err != nil {
		t.Fatalf("newLeaseHolderID: %v", err)
	}
	if len(first) != 32 {
		t.Fatalf("holder ID length = %d, want 32", len(first))
	}
	if _, err := hex.DecodeString(first); err != nil {
		t.Fatalf("holder ID is not hexadecimal: %v", err)
	}
	if first == second {
		t.Fatal("holder IDs must differ")
	}
}

func TestHTTPMuxServesHealthMetricsAndStatus(t *testing.T) {
	c := metrics.New()
	c.ObserveQueueStatus(metrics.Labels{Owner: "o", Repo: "r", Base: "main"}, [][]int{{2}}, []metrics.ActiveBatchState{{PRs: []int{1}}}, time.Time{}, nil)
	mux := newHTTPMux(c, webhookConfig{})

	health := httptest.NewRecorder()
	mux.ServeHTTP(health, httptest.NewRequest("GET", "/healthz", nil))
	if got := health.Body.String(); got != "ok" {
		t.Fatalf("/healthz = %q, want ok", got)
	}

	metricsResp := httptest.NewRecorder()
	mux.ServeHTTP(metricsResp, httptest.NewRequest("GET", "/metrics", nil))
	if got := metricsResp.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("/metrics Content-Type = %q", got)
	}
	if body := metricsResp.Body.String(); !strings.Contains(body, `shunt_queue_depth{owner="o",repo="r",base="main"} 2`) {
		t.Fatalf("/metrics missing queue depth in:\n%s", body)
	}

	statusResp := httptest.NewRecorder()
	mux.ServeHTTP(statusResp, httptest.NewRequest("GET", "/status", nil))
	if got := statusResp.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("/status Content-Type = %q", got)
	}
	statusBody := statusResp.Body.String()
	for _, want := range []string{`"owner":"o"`, `"repo":"r"`, `"base":"main"`, `"active_batches":[[1]]`, `"pending_batches":[[2]]`} {
		if !strings.Contains(statusBody, want) {
			t.Fatalf("/status missing %q in:\n%s", want, statusBody)
		}
	}

	statusPageResp := httptest.NewRecorder()
	mux.ServeHTTP(statusPageResp, httptest.NewRequest("GET", "/status.html", nil))
	if got := statusPageResp.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Fatalf("/status.html Content-Type = %q", got)
	}
	if body := statusPageResp.Body.String(); !strings.Contains(body, "o/r@main") || !strings.Contains(body, "[1]") || !strings.Contains(body, "[2]") {
		t.Fatalf("/status.html missing queue details in:\n%s", body)
	}
}

func TestWebhookWakesForRelevantEvents(t *testing.T) {
	for _, event := range []string{"push", "pull_request", "pull_request_sync", "auto_merge_pull_request"} {
		t.Run(event, func(t *testing.T) {
			wakes := 0
			var logs strings.Builder
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			var version atomic.Uint64
			mux := newHTTPMux(metrics.New(), webhookConfig{Logger: logger, Version: &version, Wake: func() { wakes++ }})

			resp := httptest.NewRecorder()
			req := httptest.NewRequest("POST", "/webhook", strings.NewReader(`{"ref":"refs/heads/main"}`))
			req.Header.Set("X-Gitea-Event", event)
			mux.ServeHTTP(resp, req)

			var record map[string]any
			if err := json.Unmarshal([]byte(logs.String()), &record); err != nil {
				t.Fatal(err)
			}
			if record["event"] != "webhook_received" || record["webhook_event"] != event {
				t.Error("expected separate log and webhook event names")
			}
			if resp.Code != 202 {
				t.Fatalf("/webhook status = %d, want 202", resp.Code)
			}
			if (version.Load() == 1) != (event != "push") {
				t.Errorf("unexpected schedule version %d", version.Load())
			}
			if wakes != 1 {
				t.Fatalf("wakes = %d, want 1", wakes)
			}
		})
	}
}

func TestWebhookIgnoresIrrelevantEvents(t *testing.T) {
	wakes := 0
	mux := newHTTPMux(metrics.New(), webhookConfig{Wake: func() { wakes++ }})

	resp := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/webhook", strings.NewReader(`{}`))
	req.Header.Set("X-Forgejo-Event", "issues")
	mux.ServeHTTP(resp, req)

	if resp.Code != 202 {
		t.Fatalf("/webhook status = %d, want 202", resp.Code)
	}
	if body := resp.Body.String(); body != "ignored\n" {
		t.Fatalf("/webhook body = %q, want ignored", body)
	}
	if wakes != 0 {
		t.Fatalf("wakes = %d, want 0", wakes)
	}
}

func TestWebhookRequiresValidSignatureWhenSecretConfigured(t *testing.T) {
	const secret = "shared-secret"
	const body = `{"action":"auto_merge"}`
	wakes := 0
	mux := newHTTPMux(metrics.New(), webhookConfig{Secret: secret, Wake: func() { wakes++ }})

	bad := httptest.NewRecorder()
	badReq := httptest.NewRequest("POST", "/webhook", strings.NewReader(body))
	badReq.Header.Set("X-Gitea-Event", "auto_merge_pull_request")
	mux.ServeHTTP(bad, badReq)
	if bad.Code != 401 {
		t.Fatalf("unsigned /webhook status = %d, want 401", bad.Code)
	}

	good := httptest.NewRecorder()
	goodReq := httptest.NewRequest("POST", "/webhook", strings.NewReader(body))
	goodReq.Header.Set("X-Gitea-Event", "auto_merge_pull_request")
	goodReq.Header.Set("X-Gitea-Signature", webhookSignature(secret, body))
	mux.ServeHTTP(good, goodReq)
	if good.Code != 202 {
		t.Fatalf("signed /webhook status = %d, want 202: %s", good.Code, good.Body.String())
	}
	if wakes != 1 {
		t.Fatalf("wakes = %d, want 1", wakes)
	}
}

func TestWebhookRejectsMissingEvent(t *testing.T) {
	mux := newHTTPMux(metrics.New(), webhookConfig{Wake: func() {}})
	resp := httptest.NewRecorder()
	mux.ServeHTTP(resp, httptest.NewRequest("POST", "/webhook", strings.NewReader(`{}`)))
	if resp.Code != 400 {
		t.Fatalf("/webhook status = %d, want 400", resp.Code)
	}
}

func TestWebhookRejectsNonPost(t *testing.T) {
	mux := newHTTPMux(metrics.New(), webhookConfig{Wake: func() {}})
	resp := httptest.NewRecorder()
	mux.ServeHTTP(resp, httptest.NewRequest("GET", "/webhook", nil))
	if resp.Code != 405 {
		t.Fatalf("/webhook status = %d, want 405", resp.Code)
	}
}

func webhookSignature(secret, body string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = io.WriteString(mac, body)
	return hex.EncodeToString(mac.Sum(nil))
}

func TestNormalizeMergeStyle(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  string
	}{
		{input: "", want: "merge"},
		{input: "merge", want: "merge"},
		{input: "MERGE-COMMIT", want: "merge"},
		{input: "squash", want: "squash"},
		{input: " ReBase ", want: "rebase"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			got, err := normalizeMergeStyle(tc.input)
			if err != nil {
				t.Fatalf("normalizeMergeStyle(%q): %v", tc.input, err)
			}
			if got != tc.want {
				t.Fatalf("normalizeMergeStyle(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestNormalizeMergeStyleRejectsUnknown(t *testing.T) {
	if _, err := normalizeMergeStyle("fast-forward"); err == nil {
		t.Fatal("normalizeMergeStyle should reject unsupported styles")
	}
}

func TestEnvBool(t *testing.T) {
	t.Setenv("SHUNT_TEST_BOOL", "")
	got, err := envBool("SHUNT_TEST_BOOL", true)
	if err != nil {
		t.Fatalf("default envBool: %v", err)
	}
	if !got {
		t.Fatal("empty env should return default true")
	}

	for _, tc := range []struct {
		value string
		want  bool
	}{
		{value: "true", want: true},
		{value: "YES", want: true},
		{value: "0", want: false},
		{value: "off", want: false},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv("SHUNT_TEST_BOOL", tc.value)
			got, err := envBool("SHUNT_TEST_BOOL", !tc.want)
			if err != nil {
				t.Fatalf("envBool(%q): %v", tc.value, err)
			}
			if got != tc.want {
				t.Fatalf("envBool(%q) = %v, want %v", tc.value, got, tc.want)
			}
		})
	}

	t.Setenv("SHUNT_TEST_BOOL", "sometimes")
	if _, err := envBool("SHUNT_TEST_BOOL", false); err == nil {
		t.Fatal("envBool should reject invalid values")
	}
}

func TestOpenCheckpointStoreDisabledByDefault(t *testing.T) {
	t.Setenv("SHUNT_STATE_PATH", "")
	t.Setenv("SHUNT_POSTGRES_DSN", "")
	store, err := openCheckpointStore(context.Background(), slog.Default())
	if err != nil {
		t.Fatalf("open checkpoint store: %v", err)
	}
	if store != nil {
		t.Fatal("store = non-nil, want nil when SHUNT_STATE_PATH is unset")
	}
}

func TestOpenCheckpointStoreUsesStatePath(t *testing.T) {
	t.Setenv("SHUNT_POSTGRES_DSN", "")
	t.Setenv("SHUNT_STATE_PATH", t.TempDir()+"/shunt.db")
	store, err := openCheckpointStore(context.Background(), slog.Default())
	if err != nil {
		t.Fatalf("open checkpoint store: %v", err)
	}
	if store == nil {
		t.Fatal("store = nil, want bbolt store")
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
}

func TestOpenCheckpointStoreRejectsMultipleBackends(t *testing.T) {
	t.Setenv("SHUNT_STATE_PATH", t.TempDir()+"/shunt.db")
	t.Setenv("SHUNT_POSTGRES_DSN", "postgres://user:pass@example.invalid/db")
	_, err := openCheckpointStore(context.Background(), slog.Default())
	if err == nil {
		t.Fatal("open checkpoint store should reject multiple backends")
	}
}

func TestInfraBudgetRequiresWorkflow(t *testing.T) {
	t.Setenv("SHUNT_INFRA_THRESHOLD", "2")
	t.Setenv("SHUNT_INFRA_WORKFLOW", "")
	if _, err := forgeConfigFromEnv(); err == nil {
		t.Fatal("accepted a budget with no infrastructure signal")
	}
}

func TestScheduleActorsRequireExactTarget(t *testing.T) {
	t.Setenv("SHUNT_SCHEDULE_ACTORS", `{"org/app":{"users":["operator"]}}`)
	if _, err := forgeConfigFromEnv(); err == nil {
		t.Fatal("accepted unscoped schedule policy")
	}
}

func TestForgeBaseURLs(t *testing.T) {
	for _, tc := range []struct{ instance, public, want string }{
		{"http://localhost:3000", "https://forge.example.org/git/", "SHUNT_TOKEN required"},
		{"https://user@forge.example.org", "", "SHUNT_INSTANCE"},
		{"https://forge.example.org/?key=value", "", "SHUNT_INSTANCE"},
		{"https://forge.example.org", "https://forge.example.org/#", "SHUNT_PUBLIC_URL"},
		{"https://forge.example.org", "//forge.example.org", "SHUNT_PUBLIC_URL"},
	} {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRejectStatusGlobAtStartup$")
		cmd.Env = []string{"SHUNT_TEST_STATUS_GLOB=1", "SHUNT_INSTANCE=" + tc.instance, "SHUNT_PUBLIC_URL=" + tc.public}
		if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), tc.want) {
			t.Errorf("expected %s for %+v, got %v %s", tc.want, tc, err, out)
		}
	}
}
