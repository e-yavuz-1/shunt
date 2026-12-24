package main

import (
	"context"
	"crypto/hmac"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/rbtr/shunt/internal/engine"
	"github.com/rbtr/shunt/internal/metrics"
)

func reportsFromEnv(mux *http.ServeMux) (*engine.Reports, error) {
	token := strings.TrimSpace(os.Getenv("SHUNT_EXPLAIN_TOKEN"))
	count, err := strconv.ParseUint(env("SHUNT_TRACE_ATTEMPTS", "0"), 10, 16)
	if err != nil || count > 256 {
		return nil, errors.New("SHUNT_TRACE_ATTEMPTS must be between 0 and 256")
	}
	style := env("SHUNT_TRACE_TITLES", "legacy")
	if style != "legacy" && (style != "compact" || count == 0) {
		return nil, errors.New("SHUNT_TRACE_TITLES must be legacy or compact with history enabled")
	}
	if token == "" {
		if count != 0 {
			return nil, errors.New("history requires SHUNT_EXPLAIN_TOKEN")
		}
		return nil, nil
	}
	reports := &engine.Reports{TraceAttempts: int(count), CompactTitles: style == "compact"}
	handler := explainHandler(reports, token)
	mux.HandleFunc("GET /explain", handler)
	if count > 0 {
		mux.HandleFunc("GET /history", handler)
	}
	return reports, nil
}

func historyFilter(q url.Values) (engine.HistoryFilter, bool) {
	f := engine.HistoryFilter{Limit: 10}
	for key, values := range q {
		if len(values) != 1 || values[0] == "" {
			return f, false
		}
		switch key {
		case "owner", "repo", "base":
		case "pr", "limit":
			n, err := strconv.ParseUint(values[0], 10, 31)
			if err != nil || n == 0 || key == "limit" && n > 50 {
				return f, false
			}
			if key == "pr" {
				f.PR = int(n)
			} else {
				f.Limit = int(n)
			}
		case "verify":
			if values[0] != "tree" || !q.Has("attempt") {
				return f, false
			}
			f.Verify = true
		case "commit":
			f.Commit = values[0]
		case "attempt":
			f.Attempt = values[0]
		case "batch":
			f.Batch = values[0]
		case "before":
			f.Before = values[0]
		default:
			return f, false
		}
	}
	return f, q.Has("owner") && q.Has("repo") && q.Has("base")
}

func reportError(code string) error {
	data, _ := json.Marshal(map[string]string{"error": code})
	return errors.New(string(data))
}

// Derive CLI errors from the same status codes without echoing server bodies.
func reportFailure(name string, status int) error {
	switch status {
	case http.StatusBadRequest:
		return reportError("invalid_filter")
	case http.StatusUnauthorized:
		return reportError("unauthorized")
	case http.StatusTooManyRequests:
		return reportError("report_busy")
	case http.StatusGone:
		return reportError("cursor_expired")
	case http.StatusNotFound, http.StatusServiceUnavailable:
		return reportError(name + "_unavailable")
	default:
		return reportError("request_failed")
	}
}

func explainHandler(reports *engine.Reports, token string) http.HandlerFunc {
	// Bound the demand on the shared forge client.
	busy := make(chan struct{}, 1)
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		fail := func(status int) {
			w.WriteHeader(status)
			_, _ = fmt.Fprintln(w, reportFailure(strings.TrimPrefix(r.URL.Path, "/"), status))
		}
		if token == "" || len(r.Header.Values("Authorization")) != 1 || !hmac.Equal([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) {
			fail(http.StatusUnauthorized)
			return
		}
		select {
		case busy <- struct{}{}:
			defer func() { <-busy }()
		default:
			fail(http.StatusTooManyRequests)
			return
		}
		// A request context deadline cannot interrupt a blocked response write.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(2*time.Minute + 10*time.Second))
		q, queryErr := url.ParseQuery(r.URL.RawQuery)
		key := metrics.Labels{Owner: q.Get("owner"), Repo: q.Get("repo"), Base: q.Get("base")}
		filter, ok := historyFilter(q)
		if queryErr != nil || !ok || r.URL.Path == "/explain" && len(q) != 3 {
			fail(http.StatusBadRequest)
			return
		}
		if r.URL.Path == "/history" {
			ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
			defer cancel()
			page, err := reports.History(ctx, key, filter)
			switch {
			case errors.Is(err, engine.ErrHistoryCursor):
				fail(http.StatusGone)
			case errors.Is(err, engine.ErrNoReport):
				fail(http.StatusNotFound)
			case err != nil:
				fail(http.StatusServiceUnavailable)
			default:
				_ = json.NewEncoder(w).Encode(page)
			}
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
		defer cancel()
		rows, err := reports.Explain(ctx, key)
		if errors.Is(err, engine.ErrNoReport) {
			fail(http.StatusNotFound)
			return
		}
		if err != nil {
			fail(http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(rows)
	}
}

func readReport(ctx context.Context, name string, args []string, out io.Writer) error {
	if len(args) < 3 || name == "explain" && len(args) != 3 {
		return reportError("invalid_arguments")
	}
	q := url.Values{"owner": {args[0]}, "repo": {args[1]}, "base": {args[2]}}
	for _, arg := range args[3:] {
		key, value, _ := strings.Cut(arg, "=")
		q.Add(key, value)
	}
	if _, ok := historyFilter(q); !ok {
		return reportError("invalid_filter")
	}
	token := strings.TrimSpace(os.Getenv("SHUNT_EXPLAIN_TOKEN"))
	if token == "" {
		return reportError("missing_token")
	}
	u, err := url.Parse(env("SHUNT_EXPLAIN_URL", "http://127.0.0.1:8080"))
	if err != nil || u.Host == "" || u.User != nil || u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "::1")) {
		return reportError("invalid_url")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/" + name
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return reportError("invalid_url")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := http.Client{Timeout: 2 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return reportError("request_failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return reportFailure(name, resp.StatusCode)
	}
	var result any = new([]engine.Explanation)
	if name == "history" {
		result = new(engine.HistoryPage)
	}
	if err := json.NewDecoder(resp.Body).Decode(result); err != nil {
		return reportError("invalid_response")
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(result)
}
