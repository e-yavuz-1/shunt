package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLabelCatalogFindsNameAfterShortPage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("page") {
		case "1":
			fmt.Fprint(w, `[{"id":1,"name":"queued"}]`)
		case "2":
			fmt.Fprint(w, `[{"id":2,"name":"merged"}]`)
		default:
			fmt.Fprint(w, `[]`)
		}
	}))
	defer srv.Close()
	c := New(srv.URL, "").BackgroundClient()
	c.limiter = newTokenBucket(100, 100)
	for _, name := range []string{"queued", "merged"} {
		labels, err := c.repoLabels(t.Context(), "/repos/o/r", []string{name})
		if err != nil || labels[name].ID == 0 {
			t.Fatalf("missing %q after server capped page size: %v, %v", name, labels, err)
		}
	}
}
