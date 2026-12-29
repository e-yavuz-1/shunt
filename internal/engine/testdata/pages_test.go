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
