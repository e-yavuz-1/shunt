package forge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

// Replay the same uncompressed JSON without a network or a live forge.
func BenchmarkOwnershipPages(b *testing.B) {
	for _, size := range []int{50, 100, 500} {
		for _, body := range []int{64, 8192} {
			b.Run(fmt.Sprintf("cap%d/body%d", size, body), func(b *testing.B) {
				var rows []map[string]any
				for n := 1; n <= 150; n++ {
					rows = append(rows, map[string]any{
						"number": n, "state": "open", "merged": false, "title": "Change title",
						"updated_at": "2026-01-01T01:02:03Z", "body": strings.Repeat("b", body),
						"head": map[string]string{"sha": fmt.Sprintf("%040x", n), "ref": "branch"},
						"base": map[string]string{"ref": "main"}, "metadata": strings.Repeat("x", 4096),
					})
				}
				var pages [][]byte
				for i := 0; i < len(rows); i += size {
					page, err := json.Marshal(rows[i:min(i+size, len(rows))])
					if err != nil {
						b.Fatal(err)
					}
					pages = append(pages, page)
				}
				c := New("https://example.org", "")
				c.limiter = newTokenBucket(1000000, 1000000)
				c.prPageSize.Store(int32(size))
				c.largePRProbe.Store(true)
				var calls int
				c.http.Transport = cancelTransport(func(r *http.Request) (*http.Response, error) {
					n, _ := strconv.Atoi(r.URL.Query().Get("page"))
					if r.URL.Query().Get("limit") != strconv.Itoa(size) || n < 1 || n > len(pages) {
						b.Fatal("unexpected page", r.URL.RawQuery)
					}
					calls++
					return &http.Response{StatusCode: 200, Header: http.Header{"X-Total-Count": {"150"}},
						Body: io.NopCloser(bytes.NewReader(pages[n-1])), ContentLength: -1}, nil
				})
				ctx := WithHeadCheck(b.Context(), 150, fmt.Sprintf("%040x", 150))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, err := c.ListOpenPRs(ctx, "owner", "repo", "")
					if err != nil || len(out) != 1 || out[0].Number != 150 || out[0].Base.Ref != "main" || out[0].State != "open" {
						b.Fatal("missing owner", err)
					}
				}
				if calls != b.N*len(pages) {
					b.Fatal("unexpected request count", calls)
				}
			})
		}
	}
}

// Exercise the real client with a fixed, in-memory response source. Count only
// ownership requests, with a fresh list before and after each of 49 merges.
func TestLandingPageCounts(t *testing.T) {
	for _, cap := range []int{50, 100, 200, 500} {
		rows := make([]PullRequest, 150)
		for i := range rows {
			rows[i].Number = i + 1
			rows[i].Head.Sha = fmt.Sprintf("%040x", i+1)
			rows[i].State, rows[i].Base.Ref = "open", "main"
		}
		c := New("https://example.org", "")
		c.limiter = newTokenBucket(1000000, 1000000)
		calls, rejects, checks, read := 0, 0, 0, 0
		c.http.Transport = cancelTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			page, _ := strconv.Atoi(r.URL.Query().Get("page"))
			size, _ := strconv.Atoi(r.URL.Query().Get("limit"))
			if page <= 0 || size <= 0 || r.Method != http.MethodGet || r.URL.Query().Get("state") != "open" {
				t.Fatal("unexpected request")
			}
			if size > cap && cap > 100 {
				rejects++
				return &http.Response{StatusCode: 422, Body: http.NoBody}, nil
			}
			size = min(size, cap)
			start := min((page-1)*size, len(rows))
			if start != read || start >= len(rows) {
				t.Fatalf("noncontiguous page %d at %d, read %d", page, start, read)
			}
			read = min(start+size, len(rows))
			pageData, err := json.Marshal(rows[start:read])
			if err != nil {
				t.Fatal(err)
			}
			return &http.Response{StatusCode: 200, Header: http.Header{"X-Total-Count": {strconv.Itoa(len(rows))}},
				Body: io.NopCloser(bytes.NewReader(pageData)), ContentLength: -1}, nil
		})
		admit := WithHeadCheck(t.Context(), 0, "")
		if all, err := c.ListOpenPRs(admit, "o", "r", ""); err != nil || len(all) != 150 {
			t.Fatal("admission", len(all), err)
		}
		if read != len(rows) {
			t.Fatal("incomplete admission")
		}
		calls, rejects, read = 0, 0, 0
		for n := 1; n <= 49; n++ {
			ctx := WithHeadCheck(t.Context(), n, rows[0].Head.Sha)
			owners, err := c.ListOpenPRs(ctx, "o", "r", "")
			if err != nil || len(owners) != 1 || owners[0].Number != n || owners[0].Base.Ref != "main" ||
				owners[0].Head.Sha != rows[0].Head.Sha || owners[0].State != "open" || owners[0].Merged || read != len(rows) {
				t.Fatal("pre", n, err)
			}
			checks++
			read = 0
			rows = rows[1:]
			if owners, err = c.ListOpenPRs(ctx, "o", "r", ""); err != nil || len(owners) != 0 || read != len(rows) {
				t.Fatal("post", n, err)
			}
			checks++
			read = 0
		}
		fmt.Printf("cap=%d checks=%d requests=%d rejected=%d remaining=%d\n", cap, checks, calls, rejects, len(rows))
	}
}
