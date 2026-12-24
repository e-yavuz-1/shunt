package engine

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func TestLabelDiscoveryRejectsSharedHead(t *testing.T) {
	const first = `{"number":1,"state":"open","base":{"ref":"main"},"head":{"sha":"same"},"labels":[{"name":"waiting"}]}`
	const second = `{"number":2,"state":"open","base":{"ref":"other"},"head":{"sha":"same"}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/pulls" {
			t.Errorf("unexpected lookup for shared head: %s", r.URL.Path)
		}
		switch r.URL.Query().Get("page") {
		case "1":
			fmt.Fprintf(w, "[%s]", first)
		case "2":
			fmt.Fprintf(w, "[%s]", second)
		default:
			fmt.Fprint(w, "[]")
		}
	}))
	defer srv.Close()
	c := forge.New(srv.URL, "")
	var prs []forge.LabelPR
	if err := json.Unmarshal([]byte("["+first+","+second+"]"), &prs); err != nil {
		t.Fatal(err)
	}
	for _, scan := range []labelScan{{}, {prs: prs, after: 1}} {
		m := &labelMock{newMock(-1), make(chan string, 2)}
		cfg := Config{Owner: "o", Repo: "r", Base: "main", QueueLabels: &QueueLabels{Queued: []string{"waiting"}}}
		e := New(cfg, m, m)
		defer e.StopLabels()
		cfg.Policy.Holds = &hold.Store{}
		e.labels.waiting[1] = true
		if err := e.labels.discover(c, cfg, e.logger, scan); err != nil {
			t.Fatal(err)
		}
		if e.labels.waiting[1] {
			t.Fatal("shared head remained queued")
		}
		m.expect(t, "1 same []")
	}
}
