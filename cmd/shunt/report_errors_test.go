package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/engine"
)

func TestReportErrors(t *testing.T) {
	handler := explainHandler(&engine.Reports{TraceAttempts: 1}, "test")
	for _, tc := range []struct {
		path, token, code string
		status            int
	}{
		{"/explain", "", "unauthorized", 401},
		{"/explain", "test", "invalid_filter", 400},
		{"/explain?owner=o&repo=r&base=main", "test", "explain_unavailable", 404},
		{"/history?owner=o&repo=r&base=main", "test", "history_unavailable", 404},
	} {
		req := httptest.NewRequest("GET", tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		w := httptest.NewRecorder()
		handler(w, req)
		if w.Code != tc.status || w.Header().Get("Content-Type") != "application/json" ||
			strings.TrimSpace(w.Body.String()) != `{"error":"`+tc.code+`"}` {
			t.Errorf("%s: %d %s", tc.path, w.Code, w.Body.String())
		}
	}
}

func TestReportCLIErrorCodes(t *testing.T) {
	t.Setenv("SHUNT_EXPLAIN_TOKEN", "test")
	for _, tc := range []struct {
		name, code string
		status     int
	}{
		{"history", "cursor_expired", 410},
		{"explain", "report_busy", 429},
		{"explain", "explain_unavailable", 404},
		{"history", "history_unavailable", 503},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = io.WriteString(w, `{"error":"untrusted server detail"}`)
		}))
		t.Setenv("SHUNT_EXPLAIN_URL", srv.URL)
		err := readReport(t.Context(), tc.name, []string{"o", "r", "main"}, io.Discard)
		srv.Close()
		if err == nil || err.Error() != `{"error":"`+tc.code+`"}` {
			t.Errorf("%s %d: %v", tc.name, tc.status, err)
		}
	}
}

type slowReportWriter struct {
	*httptest.ResponseRecorder
	deadline time.Time
}

func (w *slowReportWriter) SetWriteDeadline(d time.Time) error {
	w.deadline = d
	return nil
}

func TestReportBoundsBlockedWrite(t *testing.T) {
	handler := explainHandler(&engine.Reports{TraceAttempts: 1}, "test")
	for _, path := range []string{"/history", "/explain"} {
		req := httptest.NewRequest("GET", path+"?owner=o&repo=r&base=main", nil)
		req.Header.Set("Authorization", "Bearer test")
		w := &slowReportWriter{ResponseRecorder: httptest.NewRecorder()}
		handler(w, req)
		if w.deadline.IsZero() || w.deadline.After(time.Now().Add(3*time.Minute)) {
			t.Errorf("%s: a blocked write can strand the shared reader slot", path)
		}
	}
}
