package main

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/rbtr/shunt/internal/engine"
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

func TestObserveLogLevel(t *testing.T) {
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

func TestObserveInvalidLogLevel(t *testing.T) {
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

func TestObserveExplainAccess(t *testing.T) {
	mux := newHTTPMux(metrics.New(), webhookConfig{})
	mux.HandleFunc("GET /explain", explainHandler(&engine.Reports{}, "test"))
	for _, tc := range []struct {
		method, token string
		want          int
	}{
		{"GET", "", 401},
		{"GET", "Bearer wrong", 401},
		{"GET", "Bearer test", 404},
		{"POST", "Bearer test", 405},
	} {
		req := httptest.NewRequest(tc.method, "/explain?owner=org&repo=app&base=main", nil)
		req.Header.Set("Authorization", tc.token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != tc.want {
			t.Errorf("%s returned %d, want %d", tc.method, w.Code, tc.want)
		}
	}
}
