package engine

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

func TestBuiltInAdmissionRequiresQueueStatus(t *testing.T) {
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue"}
	for _, tc := range []struct {
		body string
		ok   bool
	}{
		{"", false},
		{"[]", false},
		{`[{"rule_name":"main","status_check_contexts":["queue"]}]`, false},
		{`[{"rule_name":"main","enable_status_check":true,"status_check_contexts":["que*"]}]`, false},
		{`[{"rule_name":"main","enable_status_check":true,"status_check_contexts":["ci","queue"]}]`, true},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tc.body == "" {
				http.NotFound(w, r)
				return
			}
			fmt.Fprint(w, tc.body)
		}))
		defer srv.Close()
		e := New(cfg, forge.New(srv.URL, "token"), newMock(-1))
		if _, err := e.admissionGate(t.Context()); (err == nil) != tc.ok {
			t.Errorf("rules %q: err %v, want accepted=%t", tc.body, err, tc.ok)
		}
	}
	m := newMock(-1)
	if _, err := New(cfg, m, m).admissionGate(t.Context()); err != nil {
		t.Fatalf("external client: %v", err)
	}
}
