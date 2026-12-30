package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

type releasePages struct {
	*mock
	client *forge.Client
}

func (p releasePages) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	return p.client.ListOpenPRs(ctx, owner, repo, base)
}

type countedRules struct {
	*mock
	reads  int
	onRead func()
}

func (c *countedRules) ProtectedBranch(ctx context.Context, owner, repo, branch string) (forge.BranchProtection, error) {
	if branch == "main" {
		c.reads++
		if c.onRead != nil {
			c.onRead()
		}
	}
	return c.mock.ProtectedBranch(ctx, owner, repo, branch)
}

func TestGuardedReleaseReadBudget(t *testing.T) {
	for _, mode := range []string{"holds", "external", "reject"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1)
			for n := 1; n <= 20; n++ {
				m.addPR(n)
			}
			e, _, _ := holdEngine(t, 0, m)
			if mode != "holds" {
				e.cfg.Policy = Policy{ExternalMerger: mode == "external", RejectBouncedHeads: mode == "reject"}
			}
			c := &countedRules{mock: m}
			e.fc, e.cfg.MaxBatch = c, 10
			for range 12 {
				if err := e.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
				m.advanceNative()
			}
			// One admission, ownership before and after each release, and
			// one branch protection read before each release.
			statuses := 10
			if mode != "holds" {
				statuses += 10 // Rejection checks at admission.
			}
			if len(m.merged) != 10 || m.listCalls != 21 || c.reads != 11 || m.statusReads != statuses {
				t.Fatalf("merged=%v lists=%d rules=%d statuses=%d", m.merged, m.listCalls, c.reads, m.statusReads)
			}
		})
	}
}

func TestNextGuardedReleaseReads(t *testing.T) {
	for _, change := range []string{"none", "withdraw", "push", "retarget", "late withdrawal"} {
		t.Run(change, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			e, _, _ := holdEngine(t, 0, m)
			drive(t, e, 2)
			var gets, schedules int
			m.beforeGetPR = func(n int) {
				if n == 2 {
					gets++
				}
			}
			m.beforeRunStatus = func(string) {
				if change == "push" {
					m.prs[2].Head.Sha = "replacement"
				}
			}
			m.beforeAutomergeState = func(n int) {
				if n == 2 {
					schedules++
					if change == "retarget" {
						m.prs[n].Base.Ref = "other"
					}
					if change == "withdraw" || change == "late withdrawal" && schedules == 2 {
						m.automerge[n] = false
					}
				}
			}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			if change == "none" {
				// One preflight and one native merge poll after release.
				if gets != 2 || schedules != 2 || m.nativePending[2] == "" {
					t.Fatalf("gets=%d schedules=%d pending=%v", gets, schedules, m.nativePending)
				}
			} else if m.nativePending[2] != "" || m.latestStatus(2).Status == "success" {
				t.Fatalf("released after %s", change)
			}
		})
	}
}

func TestMergeDuringHandoffChecks(t *testing.T) {
	m := newMock(-1, 1)
	e, _, _ := holdEngine(t, 0, m)
	drive(t, e, 1)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	e.fc = &countedRules{mock: m, onRead: func() {
		m.advanceNative()
		m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"ci"}}
	}}
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, tr := range e.Transitions() {
		if tr.Kind == "landed" {
			return
		}
	}
	t.Fatal("missed native merge during branch protection lookup")
}

func TestSharedHeadBeforeFirstRelease(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, _, _ := holdEngine(t, 0, m)
	drive(t, e, 1)
	m.addPR(3)
	m.prs[3].Base.Ref, m.prs[3].Head.Sha = "other", m.prs[1].Head.Sha
	drive(t, e, 1)
	if m.prs[1].Merged || m.latestStatus(1).Status == "success" {
		t.Fatal("released a shared head on the first scan")
	}
}

func TestSharedHeadAppearsBetweenReleases(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, _, _ := holdEngine(t, 0, m)
	drive(t, e, 2)
	if !m.prs[1].Merged || m.prs[2].Merged {
		t.Fatal("expected only the first release")
	}
	m.addPR(3)
	m.prs[3].Base.Ref, m.prs[3].Head.Sha = "other", m.prs[2].Head.Sha
	drive(t, e, 2)
	if m.prs[2].Merged || m.latestStatus(2).Status == "success" {
		t.Fatal("reused ownership evidence across a merge")
	}
}

func TestReleaseUsesOneStatusList(t *testing.T) {
	m := newMock(-1, 1)
	e, _, _ := holdEngine(t, 0, m)
	m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"ci"}}
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: "ci", Status: "success"}}
	drive(t, e, 1)
	m.statusReads, m.statusLists = 0, 0
	drive(t, e, 1)
	if len(m.merged) != 1 || m.statusReads != 0 || m.statusLists != 1 {
		t.Fatalf("merged=%v redundant reads=%d lists=%d", m.merged, m.statusReads, m.statusLists)
	}
}

func TestResolveSkipsEmptyOwnershipScan(t *testing.T) {
	m := newMock(-1, 1, 2, 3)
	e, _, _ := holdEngine(t, 0, m)
	m.prs[1].State = "closed"
	m.prs[3].Base.Ref = "other"
	m.prs[3].Head.Sha = m.prs[2].Head.Sha
	for i, nums := range [][]int{{1}, {1, 2}} {
		prs, err := e.resolve(t.Context(), nums)
		if err != nil || len(prs) != 0 || m.listCalls != i {
			t.Fatalf("resolve %v: %v, %v, scans=%d", nums, prs, err, m.listCalls)
		}
	}
}

func TestHoldSharedHeadAdmission(t *testing.T) {
	for _, base := range []string{"main", "other"} {
		m := newMock(-1, 1, 2, 3)
		m.prs[2].Head.Sha = m.prs[1].Head.Sha
		m.prs[2].Base.Ref = base
		e, store, q := holdEngine(t, 0, m)
		drive(t, e, 1)
		view, err := store.Report(q)(t.Context(), true)
		if err != nil {
			t.Fatal(err)
		}
		rows := view.(preview).Rows
		found := false
		for _, row := range rows {
			if row.PR == 1 {
				found = row.Code == "shared_head" && !row.Eligible
			}
		}
		if !found {
			t.Fatalf("preview=%v", rows)
		}
		if fmt.Sprint(m.staged) != "[[3]]" {
			t.Fatalf("base=%s staged=%v", base, m.staged)
		}
	}
}

func TestRejectedSortSurvivesFailedFallback(t *testing.T) {
	m := newMock(-1, 1, 2, 3, 4)
	prs := []forge.PullRequest{*m.prs[1], *m.prs[2], *m.prs[3], *m.prs[4]}
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.URL.Query().Get("sort") == "oldest" {
			w.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		if n == 2 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(prs)
	}))
	defer srv.Close()
	e, _, _ := holdEngine(t, 0, m)
	e.fc = releasePages{m, forge.New(srv.URL, "")}
	e.lastOpen, e.openPrefix = len(prs), numbersOf(prs)
	if _, err := e.batchReader(t.Context(), prs, nil); err == nil || !strings.HasSuffix(err.Error(), "http 403") || calls.Load() != 2 {
		t.Fatalf("failed fallback: requests=%d err=%v", calls.Load(), err)
	}
	if _, err := e.batchReader(t.Context(), prs, nil); err != nil || calls.Load() != 3 {
		t.Fatalf("refresh after rejected sort: requests=%d err=%v", calls.Load(), err)
	}
}

func TestPendingBatchListCost(t *testing.T) {
	for _, tc := range []struct {
		mode                   string
		width, cap, rows, gets int
	}{
		{"front", 4, 100, 4, 1},
		{"sparse", 4, 100, 72, 1},
		{"ignored sort", 4, 100, 76, 2},
		{"rejected sort", 4, 100, 72, 2},
		{"ignored sort", 50, 100, 72, 2},
		{"rejected sort", 50, 100, 72, 2},
		{"default oldest", 4, 100, 72, 2},
		{"default oldest", 50, 100, 72, 2},
		{"strict", 4, 100, 72, 2},
		{"silent cap", 49, 20, 60, 3},
		{"full page", 50, 50, 50, 1},
		{"above boundary", 51, 100, 51, 1},
	} {
		mode := tc.mode
		t.Run(fmt.Sprintf("%s/%d", mode, tc.width), func(t *testing.T) {
			m := newMock(-1)
			for n := 1; n <= 72; n++ {
				m.addPR(n)
			}
			if mode == "sparse" {
				m.scheduleLive[2], m.automerge[2] = false, false
			}
			var rows, gets atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gets.Add(1)
				q := r.URL.Query()
				limit, _ := strconv.Atoi(q.Get("limit"))
				limit = min(tc.cap, limit)
				page, _ := strconv.Atoi(q.Get("page"))
				if q.Get("sort") != "" && mode == "default oldest" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if q.Get("sort") != "" && mode == "rejected sort" {
					w.WriteHeader(http.StatusUnprocessableEntity)
					return
				}
				items := []forge.PullRequest{}
				for i := (page - 1) * limit; i < min(page*limit, 72); i++ {
					n := 72 - i
					if mode == "default oldest" || q.Get("sort") == "oldest" && mode != "ignored sort" {
						n = i + 1
					}
					items = append(items, *m.prs[n])
				}
				rows.Add(int32(len(items)))
				w.Header().Set("X-Total-Count", "72")
				_ = json.NewEncoder(w).Encode(items)
			}))
			defer srv.Close()
			cfg := forge.DefaultConfig()
			cfg.StrictPagination = mode == "strict"
			client, err := forge.NewWithConfig(srv.URL, "", cfg)
			if err != nil {
				t.Fatal(err)
			}
			e, _, _ := holdEngine(t, 0, m)
			e.fc, e.cfg.MaxBatch = releasePages{m, client}, tc.width
			drive(t, e, 1)
			m.runStatus = "running"
			rows.Store(0)
			gets.Store(0)
			drive(t, e, 1)
			if len(e.active) != 1 || len(e.active[0].prs) != tc.width || int(rows.Load()) != tc.rows || int(gets.Load()) != tc.gets {
				t.Fatalf("active=%d refreshed rows=%d requests=%d", len(e.active), rows.Load(), gets.Load())
			}
			if mode == "ignored sort" || mode == "rejected sort" || mode == "default oldest" {
				gets.Store(0)
				drive(t, e, 1)
				if gets.Load() != 1 {
					t.Fatalf("retried unsupported sort: %d requests", gets.Load())
				}
			}
			// A new owner outside the refresh window must still prevent release.
			m.prs[72].Head.Sha, m.prs[72].Base.Ref = m.prs[1].Head.Sha, "other"
			m.runStatus = "success"
			drive(t, e, 1)
			if m.nativePending[1] != "" || m.latestStatus(1).Status == "success" {
				t.Fatal("released a shared head")
			}
		})
	}
}

func TestLargeBatchScanBudget(t *testing.T) {
	for _, tc := range []struct {
		status string
		shared bool
		strict bool
		pages  int32
	}{
		{"running", false, false, 1},
		{"running", false, true, 6},
		{"success", false, false, 5},
		{"success", true, false, 5},
	} {
		t.Run(fmt.Sprint(tc), func(t *testing.T) {
			m := newMock(-1)
			for n := 1; n <= 250; n++ {
				m.addPR(n)
			}
			e, _, _ := holdEngine(t, 0, m)
			e.cfg.MaxBatch = 25
			drive(t, e, 1)
			m.runStatus = tc.status
			if tc.shared {
				m.prs[250].Base.Ref, m.prs[250].Head.Sha = "other", m.prs[1].Head.Sha
			}
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				page, _ := strconv.Atoi(r.URL.Query().Get("page"))
				items := []forge.PullRequest{}
				for n := (page-1)*50 + 1; n <= min(page*50, 250); n++ {
					items = append(items, *m.prs[n])
				}
				w.Header().Set("X-Total-Count", "250")
				_ = json.NewEncoder(w).Encode(items)
			}))
			defer srv.Close()
			cfg := forge.DefaultConfig()
			cfg.RatePerSecond, cfg.StrictPagination = 10000, tc.strict
			client, err := forge.NewWithConfig(srv.URL, "", cfg)
			if err != nil {
				t.Fatal(err)
			}
			e.fc = releasePages{m, client}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := tc.status == "success" && !tc.shared
			if (m.nativePending[1] != "") != want || calls.Load() != tc.pages {
				t.Fatalf("release=%v pages=%d, want release=%t pages=%d", m.nativePending, calls.Load(), want, tc.pages)
			}
		})
	}
}

func TestReleasePageCount(t *testing.T) {
	for _, tc := range []struct {
		name, first, second string
		calls               int
		release             bool
	}{
		{"single page", "1", "", 1, true},
		{"capped", "2", "2", 2, true},
		{"last page conflict", "2", "2", 2, false},
		{"changing count", "3", "2", 4, false}, // One full retry, then fail closed.
		{"increasing count", "2", "3", 4, false},
		{"shifted page", "2", "2", 2, false},
		{"truncated", "3", "3", 3, false},
		{"strict truncated", "3", "3", 3, false},
		{"strict complete", "2", "2", 3, true},
		{"missing count", "", "", 3, true},
		{"malformed count", "bad", "2", 3, true},
		{"next link", "1", "1", 2, false},
		{"empty middle", "", "", 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMock(-1, 1)
			e, _, _ := holdEngine(t, 0, m)
			drive(t, e, 1)
			m.addPR(2)
			m.prs[2].Base.Ref = "other"
			if tc.name == "last page conflict" || tc.name == "next link" {
				m.prs[2].Head.Sha = m.prs[1].Head.Sha
			}
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				page, _ := strconv.Atoi(r.URL.Query().Get("page"))
				count := tc.second
				if page == 1 {
					count = tc.first
					if tc.name == "next link" {
						w.Header().Set("Link", `<?page=2>; rel="next"`)
					}
				}
				if count != "" {
					w.Header().Set("X-Total-Count", count)
				}
				if tc.name == "empty middle" && page == 2 {
					w.Header().Set("Link", `<?page=3>; rel="next"`)
					fmt.Fprint(w, "[]")
					return
				}
				items := []forge.PullRequest{}
				if page == 1 || page == 2 && tc.name != "single page" {
					// An insertion and removal can keep the count stable
					// while moving the first PR onto the next page.
					if tc.name == "shifted page" {
						page = 1
					}
					items = append(items, *m.prs[page])
				}
				_ = json.NewEncoder(w).Encode(items)
			}))
			defer srv.Close()
			cfg := forge.DefaultConfig()
			cfg.StrictPagination = tc.name == "strict truncated" || tc.name == "strict complete"
			client, err := forge.NewWithConfig(srv.URL, "", cfg)
			if err != nil {
				t.Fatal(err)
			}
			e.fc = releasePages{m, client}
			err = e.Reconcile(t.Context())
			if tc.release && err != nil || (m.nativePending[1] != "") != tc.release || int(calls.Load()) != tc.calls {
				t.Fatalf("release=%v pages=%d err=%v", m.nativePending, calls.Load(), err)
			}
		})
	}
}

func TestReleaseScan(t *testing.T) {
	for _, tc := range []struct {
		name                string
		conflict, cap, want int
	}{
		{"early conflict", 2, 50, 1},
		{"missing head", -1, 50, 1},
		{"late conflict", 72, 20, 4},
		{"unique", 0, 100, 2},
		{"capped", 0, 20, 5},
		{"rejected limit", 0, 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMock(-1, 1)
			e, _, _ := holdEngine(t, 0, m)
			drive(t, e, 1)
			for i := 2; i <= 72; i++ {
				m.addPR(i)
				m.prs[i].Base.Ref = "other"
				if tc.conflict == -1 && i == 2 {
					m.prs[i].Head.Sha = ""
				}
				if i == tc.conflict {
					m.prs[i].Head.Sha = m.prs[1].Head.Sha
				}
			}
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				page, _ := strconv.Atoi(r.URL.Query().Get("page"))
				limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
				size := min(tc.cap, limit)
				if tc.cap == 0 {
					if limit > 50 {
						w.WriteHeader(http.StatusUnprocessableEntity)
						return
					}
					size = limit
				}
				items := []forge.PullRequest{}
				for n := (page-1)*size + 1; n <= min(page*size, 72); n++ {
					items = append(items, *m.prs[n])
				}
				_ = json.NewEncoder(w).Encode(items)
			}))
			defer srv.Close()
			e.fc = releasePages{m, forge.New(srv.URL, "")}
			err := e.Reconcile(t.Context())
			if tc.conflict == -1 && err == nil {
				t.Fatal("incomplete release evidence")
			}
			if tc.conflict != -1 && err != nil {
				t.Fatal(err)
			}
			if (m.nativePending[1] != "") != (tc.conflict == 0) || int(calls.Load()) != tc.want {
				t.Fatalf("release=%v pages=%d, want %d", m.nativePending, calls.Load(), tc.want)
			}
		})
	}
}

type advancingList struct{ *mock }

func (m advancingList) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	m.branchHead = "advanced"
	return m.mock.ListOpenPRs(ctx, owner, repo, base)
}

func TestBaseChangesDuringReleaseScan(t *testing.T) {
	m := newMock(-1, 1)
	e, _, _ := holdEngine(t, 0, m)
	drive(t, e, 1)
	e.fc = advancingList{m}
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m.branchHead != "advanced" || m.nativePending[1] != "" {
		t.Fatalf("base=%s release=%v", m.branchHead, m.nativePending)
	}
}

type withdrawnSchedule struct{ *mock }

func (m withdrawnSchedule) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	m.automerge[1], m.scheduleLive[1] = false, false
	return m.mock.ListOpenPRs(ctx, owner, repo, base)
}

func TestScheduleWithdrawnDuringReleaseScan(t *testing.T) {
	m := newMock(-1, 1)
	e, _, _ := holdEngine(t, 0, m)
	drive(t, e, 1)
	e.fc = withdrawnSchedule{m}
	drive(t, e, 1)
	if m.automerge[1] || m.latestStatus(1).Status == "success" {
		t.Fatal("released after withdrawal", m.statuses)
	}
}

type changedGate struct{ *mock }

func (f changedGate) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	f.runStatus = "failure"
	return f.mock.ListOpenPRs(ctx, owner, repo, base)
}

func TestGateFailsDuringReleaseScan(t *testing.T) {
	m := newMock(-1, 1)
	e, _, _ := holdEngine(t, 0, m)
	drive(t, e, 1)
	e.fc = changedGate{m}
	drive(t, e, 1)
	if m.runStatus != "failure" {
		t.Fatal("scan not reached")
	}
	if m.latestStatus(1).Status == "success" || m.nativePending[1] != "" {
		t.Fatal("released after staging failed during scan")
	}
}
