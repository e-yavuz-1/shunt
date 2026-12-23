package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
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
