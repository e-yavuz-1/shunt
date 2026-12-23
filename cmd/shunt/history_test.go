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
	"github.com/rbtr/shunt/internal/metrics"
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
		if strings.HasSuffix(r.URL.Path, "/pulls") || strings.HasSuffix(r.URL.Path, "/branch_protections") {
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
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestObserveCommand$")
	cmd.Env = []string{"SHUNT_TEST_CHILD=1", "SHUNT_EXPLAIN_TOKEN=test", "SHUNT_EXPLAIN_URL=" + srv.URL}
	if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), `"ready"`) {
		t.Fatalf("explain: %s %v", out, err)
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

func TestObserveExplainHTTP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Errorf("unexpected write: %s", r.Method)
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/pulls"):
			if r.URL.Query().Get("page") == "2" {
				_, _ = io.WriteString(w, "[]")
				return
			}
			_, _ = io.WriteString(w, `[{"number":1,"state":"open","title":"private-title","head":{"sha":"tip"},"base":{"ref":"main"}}]`)
		case strings.HasSuffix(r.URL.Path, "/timeline"), strings.HasSuffix(r.URL.Path, "/branch_protections"):
			_, _ = io.WriteString(w, "[]")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	reports := &engine.Reports{}
	e := engine.New(engine.Config{Owner: "org", Repo: "app", Base: "main", Reports: reports}, forge.New(srv.URL, "test"), nil)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/explain?owner=org&repo=app&base=main", nil)
	req.Header.Set("Authorization", "Bearer read")
	w := httptest.NewRecorder()
	explainHandler(reports, "read")(w, req)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"code":"unscheduled"`) || strings.Contains(w.Body.String(), "private-title") {
		t.Fatalf("explain returned %d: %s", w.Code, w.Body.String())
	}
}

func TestReportAccess(t *testing.T) {
	mux := http.NewServeMux()
	t.Setenv("SHUNT_TRACE_ATTEMPTS", "0")
	t.Setenv("SHUNT_TRACE_TITLES", "legacy")
	t.Setenv("SHUNT_EXPLAIN_TOKEN", "")
	if reports, err := reportsFromEnv(mux); err != nil || reports != nil {
		t.Fatal("unexpected report configuration")
	}
	const path = "/explain?owner=org&repo=app&base=main"
	if _, route := mux.Handler(httptest.NewRequest("GET", path, nil)); route != "" {
		t.Fatal("registered explain by default")
	}
	t.Setenv("SHUNT_EXPLAIN_TOKEN", "test")
	if _, err := reportsFromEnv(mux); err != nil {
		t.Fatal(err)
	}
	for _, extra := range []string{"&owner=other", "&pr=1", "&bad=%"} {
		req := httptest.NewRequest("GET", path+extra, nil)
		req.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != 400 {
			t.Errorf("unexpected status %d for %q", w.Code, extra)
		}
	}
	req := httptest.NewRequest("GET", path, nil)
	req.Header.Add("Authorization", "Bearer test")
	req.Header.Add("Authorization", "Bearer other")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != 401 {
		t.Errorf("ambiguous authorization returned %d", w.Code)
	}
}

func TestReportRedirect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/explain" {
			t.Error("followed report redirect")
		}
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	defer srv.Close()
	t.Setenv("SHUNT_EXPLAIN_TOKEN", "test")
	t.Setenv("SHUNT_EXPLAIN_URL", srv.URL)
	if err := readReport(t.Context(), "explain", []string{"org", "app", "main"}, io.Discard); err == nil {
		t.Error("accepted report redirect")
	}
}
