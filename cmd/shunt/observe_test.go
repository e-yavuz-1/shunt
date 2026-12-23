package main

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/rbtr/shunt/internal/metrics"
)

func TestObserveWebhook(t *testing.T) {
	var logs strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	mux := newHTTPMux(metrics.New(), webhookConfig{Logger: logger, Wake: func() {}})
	for _, event := range []string{"private-event", "push"} {
		req := httptest.NewRequest("POST", "/webhook", strings.NewReader("private-body"))
		req.Header.Set("X-Forgejo-Event", event)
		mux.ServeHTTP(httptest.NewRecorder(), req)
	}
	if strings.Contains(logs.String(), "private-") || !strings.Contains(logs.String(), `"event":"webhook_received"`) || !strings.Contains(logs.String(), `"webhook_event":"push"`) {
		t.Fatal("expected stable webhook events without untrusted input")
	}
}

func TestObserveCommand(t *testing.T) {
	if os.Getenv("SHUNT_TEST_CHILD") == "1" {
		os.Args = []string{"shunt", "explain", "org", "app", "main"}
		main()
		return
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != "GET" || r.URL.Path != "/explain" || q.Get("owner") != "org" || q.Get("repo") != "app" || q.Get("base") != "main" || r.Header.Get("Authorization") != "Bearer test" {
			t.Error("unexpected explain request")
		}
		_, _ = w.Write([]byte(`[{"pr":1,"code":"ready"}]`))
	}))
	defer srv.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestObserveCommand$")
	cmd.Env = []string{"SHUNT_TEST_CHILD=1", "SHUNT_EXPLAIN_TOKEN=test", "SHUNT_EXPLAIN_URL=" + srv.URL}
	if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), `"ready"`) {
		t.Fatalf("explain: %s %v", out, err)
	}
}

func TestObserveInvalidLevel(t *testing.T) {
	if os.Getenv("SHUNT_TEST_CHILD") == "1" {
		main()
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestObserveInvalidLevel$")
	cmd.Env = []string{"SHUNT_TEST_CHILD=1", "SHUNT_LOG_LEVEL=private-input"}
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "SHUNT_LOG_LEVEL") || strings.Contains(string(out), "private-input") {
		t.Fatal("expected a safe startup error for an invalid level")
	}
}

func TestObserveInvalidSettings(t *testing.T) {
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
