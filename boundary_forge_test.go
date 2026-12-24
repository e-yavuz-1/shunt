package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestBoundaryPages(t *testing.T) {
	for _, mode := range []string{"timeline","reviews","legacy"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request) {
				page := r.URL.Query().Get("page")
				switch mode {
				case "timeline":
					w.Header().Set("X-Total-Count","1")
					switch page {
					case "1": fmt.Fprint(w,`[{"id":1,"type":"pull_scheduled_merge"}]`)
					case "2": fmt.Fprint(w,`[{"id":2,"type":"pull_cancel_scheduled_merge"}]`)
					default: fmt.Fprint(w,"[]")
					}
				case "reviews":
					switch page {
					case "1":
						w.Header().Set("Link",`<?page=2>; rel="next"`)
						fmt.Fprint(w,`[{"id":1,"official":true,"state":"APPROVED"}]`)
					case "2": fmt.Fprint(w,`[{"id":2,"official":true,"state":"REQUEST_CHANGES"}]`)
					default: fmt.Fprint(w,"[]")
					}
				case "legacy":
					w.Header().Set("X-Total-Count","1")
					if page=="1" {
						fmt.Fprint(w,`{"workflow_runs":[{"id":1,"workflow_id":"unit","commit_sha":"tip","prettyref":"stage","event":"push","index_in_repo":1,"status":"success"}]}`)
					} else { fmt.Fprint(w,`{"workflow_runs":[]}`) }
				}
			}))
			defer server.Close()
			c:=New(server.URL,"test")
			c.cfg.StrictPagination=mode!="reviews"
			switch mode {
			case "timeline":
				state,err:=c.AutomergeState(t.Context(),"o","r",1)
				if err==nil && state.Scheduled { t.Error("missed withdrawal under strict pagination") }
			case "reviews":
				rows,err:=c.ListReviews(t.Context(),"o","r",1)
				if err==nil && len(rows)<2 { t.Errorf("missed rejection: %v",rows) }
			case "legacy":
				status,err:=c.RunStatus(t.Context(),"o","r","tip","stage")
				if status!="success" { t.Error("header-only total",status,err) }
			}
		})
	}
}
