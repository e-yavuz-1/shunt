package engine

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

func TestPolicyReview(t *testing.T) {
	cfg := Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue", GateTimeout: time.Minute,
		Policy: Policy{ExternalMerger: true, RejectBouncedHeads: true}}
	t.Run("status write", func(t *testing.T) {
		m := newMock(1, 1)
		e := New(cfg, m, m)
		drive(e, 1)
		m.failStatusState, m.failStatusCount = "failure", 1
		drive(e, 3)
		t.Logf("staged=%v remaining injected errors=%d statuses=%v", m.staged, m.failStatusCount, m.latestStatus)
	})
	t.Run("gate rerun", func(t *testing.T) {
		m := newMock(-1, 1, 2)
		e := New(cfg, m, m)
		reads := 0
		m.beforeRunStatus = func(string) { reads++ }
		drive(e, 2)
		t.Logf("initial merges=%v gate reads=%d", m.merged, reads)
		m.runStatus = "failure"
		drive(e, 1)
		t.Logf("after rerun merges=%v gate reads=%d", m.merged, reads)
	})
	t.Run("gate outage", func(t *testing.T) {
		m := newMock(-1, 1)
		e := New(cfg, m, m)
		drive(e, 1)
		e.active[0].phaseSince = time.Now().Add(-time.Hour)
		m.runStatusErr = fmt.Errorf("unavailable")
		for range 3 {
			t.Logf("poll: %v", e.Reconcile(t.Context()))
		}
		t.Logf("active=%d staged=%v", len(e.active), m.staged)
	})
	t.Run("schedule withdrawn", func(t *testing.T) {
		m := newMock(1, 1)
		e := New(cfg, m, m)
		drive(e, 1)
		m.automerge[1], m.scheduleLive[1] = false, false
		drive(e, 1)
		t.Logf("status after withdrawal=%v", m.latestStatus)
	})
	t.Run("overlapping reviews", func(t *testing.T) {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Query().Get("page") {
			case "1":
				fmt.Fprint(w, `[{"id":1,"user":{"id":1},"state":"APPROVED","official":true}]`)
			case "2":
				fmt.Fprint(w, `[{"id":1,"user":{"id":1},"state":"APPROVED","official":true},{"id":2,"state":"COMMENT"}]`)
			default:
				fmt.Fprint(w, "[]")
			}
		}))
		defer s.Close()
		settings := forge.DefaultConfig()
		settings.StrictPagination = true
		c, err := forge.NewWithConfig(s.URL, "", settings)
		if err != nil {
			t.Fatal(err)
		}
		g := admissionGate{protection: forge.BranchProtection{RequiredApprovals: 2}, logger: slog.New(slog.DiscardHandler)}
		blocked, reason, err := g.blocks(t.Context(), c, "o", "r", 1, "head")
		t.Logf("one review, two required: blocked=%v reason=%q err=%v", blocked, reason, err)
	})
}
