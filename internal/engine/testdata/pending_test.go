package forge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"
)

// Check the pending read path against a fully populated disposable repository.
func TestPendingPages(t *testing.T) {
	instance, owner := os.Getenv("SHUNT_FORGE_INSTANCE"), os.Getenv("SHUNT_FORGE_OWNER")
	repo := os.Getenv("SHUNT_BATCH_REPO")
	if instance != "http://127.0.0.1:3000" || repo != "shunt-batch" {
		t.Fatal("missing disposable forge")
	}
	c := New(instance, os.Getenv("SHUNT_FORGE_TOKEN"))
	var pages []*bytes.Buffer
	count := func(page *bytes.Buffer) int {
		var rows []json.RawMessage
		if err := json.Unmarshal(page.Bytes(), &rows); err != nil {
			t.Fatal(err)
		}
		return len(rows)
	}
	c.http.Transport = cancelTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/repos/"+owner+"/"+repo+"/pulls" {
			t.Fatal("unexpected request")
		}
		resp, err := http.DefaultTransport.RoundTrip(r)
		if err == nil {
			page := new(bytes.Buffer)
			pages = append(pages, page)
			resp.Body = struct {
				io.Reader
				io.Closer
			}{io.TeeReader(resp.Body, page), resp.Body}
		}
		return resp, err
	})
	all, err := c.ListOpenPRs(WithHeadCheck(t.Context(), 0, ""), owner, repo, "")
	capacity, _ := strconv.Atoi(os.Getenv("CAP"))
	if err != nil || len(all) != 150 || capacity < 1 || len(pages) != (150+capacity-1)/capacity || count(pages[0]) != capacity {
		t.Fatalf("admission rows=%d calls=%d err=%v", len(all), len(pages), err)
	}
	heads := make(map[int]string)
	for _, pr := range all {
		heads[pr.Number] = pr.Head.Sha
	}
	for _, width := range []int{49, 50, 51, 100} {
		numbers := make([]int, width)
		for i := range numbers {
			numbers[i] = i+1
		}
		ctx := WithBatchLookup(t.Context(), numbers, true)
		pages = nil
		start := time.Now()
		rows, err := c.ListOpenPRs(ctx, owner, repo, "")
		elapsed := time.Since(start)
		if err != nil {
			t.Fatal(err)
		}
		have := make(map[int]string)
		for _, pr := range rows {
			have[pr.Number] = pr.Head.Sha
		}
		for _, n := range numbers {
			if have[n] == "" || have[n] != heads[n] {
				t.Fatal("missing or stale head", n)
			}
		}
		received := 0
		for _, page := range pages {
			received += count(page)
		}
		fmt.Printf("refresh width=%d requests=%d received=%d rows=%d us=%d\n", width, len(pages), received, len(rows), elapsed.Microseconds())
	}
}
