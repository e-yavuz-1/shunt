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
