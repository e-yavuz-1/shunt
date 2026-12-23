package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/rbtr/shunt/internal/engine"
	"github.com/rbtr/shunt/internal/forge"
)

func TestHistoryCommand(t *testing.T) {
	if os.Getenv("SHUNT_TEST_HISTORY") == "1" {
		os.Args = []string{"shunt", "history", "org", "app", "feature/main", "pr=1", "limit=4", "before=abc"}
		main()
		return
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != "GET" || r.URL.Path != "/history" || q.Get("owner") != "org" || q.Get("repo") != "app" ||
			q.Get("base") != "feature/main" || q.Get("pr") != "1" || q.Get("limit") != "4" || q.Get("before") != "abc" ||
			r.Header.Get("Authorization") != "Bearer test" {
			t.Error("unexpected history request")
		}
		_, _ = io.WriteString(w, `{"version":1,"attempts":[],"next":"older"}`)
	}))
	defer srv.Close()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestHistoryCommand$")
	cmd.Env = []string{"SHUNT_TEST_HISTORY=1", "SHUNT_EXPLAIN_TOKEN=test", "SHUNT_EXPLAIN_URL=" + srv.URL}
	if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), `"older"`) {
		t.Fatalf("history: %s %v", out, err)
	}
}

func TestHistoryReports(t *testing.T) {
	mux := http.NewServeMux()
	t.Setenv("SHUNT_EXPLAIN_TOKEN", "test")
	t.Setenv("SHUNT_TRACE_ATTEMPTS", "0")
	t.Setenv("SHUNT_TRACE_TITLES", "legacy")
	if _, err := reportsFromEnv(mux); err != nil {
		t.Fatal(err)
	}
	const path = "/history?owner=org&repo=app&base=main"
	if _, route := mux.Handler(httptest.NewRequest("GET", path, nil)); route != "" {
		t.Fatal("registered history by default")
	}
	for _, tc := range []struct{ count, style, token string }{
		{"1", "legacy", ""}, {"257", "legacy", "test"}, {"-1", "legacy", "test"},
		{"0", "compact", "test"}, {"1", "other", "test"},
	} {
		t.Setenv("SHUNT_TRACE_ATTEMPTS", tc.count)
		t.Setenv("SHUNT_TRACE_TITLES", tc.style)
		t.Setenv("SHUNT_EXPLAIN_TOKEN", tc.token)
		if _, err := reportsFromEnv(http.NewServeMux()); err == nil {
			t.Error("accepted invalid trace settings")
		}
	}
	t.Setenv("SHUNT_TRACE_ATTEMPTS", "256")
	t.Setenv("SHUNT_TRACE_TITLES", "compact")
	mux = http.NewServeMux()
	reports, err := reportsFromEnv(mux)
	if err != nil || reports.TraceAttempts != 256 || !reports.CompactTitles {
		t.Fatalf("trace configuration: %v", err)
	}
	for _, tc := range []struct {
		token, extra string
		status       int
	}{
		{"", "", 401}, {"other", "&pr=0", 401}, {"test", "", 404},
		{"test", "&pr=%2B1", 400}, {"test", "&limit=%2B1", 400},
		{"test", "&limit=51", 400}, {"test", "&pr=-1", 400},
		{"test", "&verify=tree", 400}, {"test", "&attempt=a&verify=tree", 404},
		{"test", "&attempt=a&verify=other", 400},
		{"test", "&repo=elsewhere", 400}, {"test", "&unknown=value", 400},
	} {
		req := httptest.NewRequest("GET", path+tc.extra, nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != tc.status || w.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("query %q: got %d, want %d", tc.extra, w.Code, tc.status)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/pulls") {
			_, _ = io.WriteString(w, "[]")
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	e := engine.New(engine.Config{Owner: "org", Repo: "app", Base: "main", Reports: reports}, forge.New(srv.URL, "test"), nil)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", path, nil)
	req.Header.Set("Authorization", "Bearer test")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"version":1`) || !strings.Contains(w.Body.String(), `"attempts":[]`) {
		t.Fatalf("empty history: %d %s", w.Code, w.Body.String())
	}
}
