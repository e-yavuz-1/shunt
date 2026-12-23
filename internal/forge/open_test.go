package forge

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestRecoveryOpenPages(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		prs := make([]PullRequest, 50)
		for i := range prs {
			prs[i].Number = i + 1
			prs[i].Base.Ref = "other"
		}
		if r.URL.Query().Get("page") == "2" {
			prs = prs[:1]
			prs[0].Number = 51
			prs[0].Base.Ref = "main"
		}
		_ = json.NewEncoder(w).Encode(prs)
	}))
	defer srv.Close()
	prs, err := New(srv.URL, "test").ListOpenPRs(t.Context(), "o", "r", "main")
	if err != nil || len(prs) != 1 || prs[0].Number != 51 {
		t.Fatalf("last page: %v, %v", prs, err)
	}
}

func TestSharedHeadAcrossShortPages(t *testing.T) {
	for _, last := range []string{"[]", "null", ""} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Query().Get("page") {
			case "1", "2":
				_, _ = w.Write([]byte(`[{"number":` + r.URL.Query().Get("page") + `,"head":{"sha":"shared"}}]`))
			default:
				_, _ = w.Write([]byte(last))
			}
		}))
		prs, err := New(srv.URL, "test").ListOpenPRs(t.Context(), "o", "r", "")
		srv.Close()
		if last == "[]" && (err != nil || len(prs) != 2) || last != "[]" && err == nil {
			t.Errorf("last page %q: %v, %v", last, prs, err)
		}
	}
}

func TestOpenPageFallback(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("limit") == "100" {
			attempts.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if attempts.Load() == 1 {
			w.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		_, _ = w.Write([]byte("[]"))
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	if _, err := c.ListOpenPRs(t.Context(), "o", "r", ""); err == nil {
		t.Fatal("accepted a rejected fallback")
	}
	for range 2 {
		if _, err := c.ListOpenPRs(t.Context(), "o", "r", ""); err != nil {
			t.Fatal(err)
		}
	}
	if attempts.Load() != 2 {
		t.Fatalf("rejected page size tried %d times", attempts.Load())
	}
}

func TestIncompleteReleasePage(t *testing.T) {
	for _, missing := range []string{`{"number":2}`, `{"head":{"sha":"other"}}`, "null"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("page") == "1" {
				_, _ = w.Write([]byte(`[{"number":1,"head":{"sha":"target"}},` + missing + "]"))
				return
			}
			_, _ = w.Write([]byte("[]"))
		}))
		pr := PullRequest{Number: 1}
		pr.Head.Sha = "target"
		_, err := New(srv.URL, "").ListOpenPRs(WithReleaseHead(t.Context(), pr), "o", "r", "")
		srv.Close()
		if err == nil {
			t.Errorf("accepted incomplete row %s", missing)
		}
	}
}
