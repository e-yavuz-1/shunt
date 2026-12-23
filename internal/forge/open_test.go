package forge

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
