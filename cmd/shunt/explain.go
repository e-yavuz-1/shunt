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

func explainHandler(reports *engine.Reports, token string) http.HandlerFunc {
	// Bound the demand on the shared forge client.
	busy := make(chan struct{}, 1)
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		fail := func(code int, reason string) {
			if r.URL.Path == "/history" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(code)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": reason})
				return
			}
			http.Error(w, reason, code)
		}
		if token == "" || len(r.Header.Values("Authorization")) != 1 || !hmac.Equal([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) {
			fail(http.StatusUnauthorized, "unauthorized")
			return
		}
		select {
		case busy <- struct{}{}:
			defer func() { <-busy }()
		default:
			if r.URL.Path == "/history" {
				fail(http.StatusTooManyRequests, "report_busy")
			} else {
				fail(http.StatusTooManyRequests, "report in progress")
			}
			return
		}
		q, queryErr := url.ParseQuery(r.URL.RawQuery)
		key := metrics.Labels{Owner: q.Get("owner"), Repo: q.Get("repo"), Base: q.Get("base")}
		filter, ok := historyFilter(q)
		if queryErr != nil || !ok || r.URL.Path == "/explain" && len(q) != 3 {
			fail(http.StatusBadRequest, "invalid_filter")
			return
		}
		if r.URL.Path == "/history" {
			ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
			defer cancel()
			page, err := reports.History(ctx, key, filter)
			switch {
			case errors.Is(err, engine.ErrHistoryCursor):
				fail(http.StatusGone, "cursor_expired")
			case errors.Is(err, engine.ErrNoReport):
				fail(http.StatusNotFound, "history_unavailable")
			case err != nil:
				fail(http.StatusServiceUnavailable, "history_unavailable")
			default:
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(page)
			}
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
		defer cancel()
		rows, err := reports.Explain(ctx, key)
		if errors.Is(err, engine.ErrNoReport) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, "forge evidence unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(rows)
	}
}

func readReport(ctx context.Context, name string, args []string, out io.Writer) error {
	if name == "explain" && len(args) != 3 {
		return errors.New("usage: shunt explain OWNER REPO BASE")
	}
	if len(args) < 3 {
		return errors.New("usage: shunt history OWNER REPO BASE [key=value ...]")
	}
	q := url.Values{"owner": {args[0]}, "repo": {args[1]}, "base": {args[2]}}
	for _, arg := range args[3:] {
		key, value, _ := strings.Cut(arg, "=")
		q.Add(key, value)
	}
	if name == "history" {
		if _, ok := historyFilter(q); !ok {
			return errors.New("invalid history filter")
		}
	}
	token := strings.TrimSpace(os.Getenv("SHUNT_EXPLAIN_TOKEN"))
	if token == "" {
		return errors.New("SHUNT_EXPLAIN_TOKEN required")
	}
	u, err := url.Parse(env("SHUNT_EXPLAIN_URL", "http://127.0.0.1:8080"))
	if err != nil || u.Host == "" || u.User != nil || u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "::1")) {
		return errors.New("SHUNT_EXPLAIN_URL requires HTTPS or loopback HTTP")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/" + name
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return fmt.Errorf("invalid %s request", name)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := http.Client{Timeout: 2 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("%s request failed", name)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned HTTP %d", name, resp.StatusCode)
	}
	var result any = new([]engine.Explanation)
	if name == "history" {
		result = new(engine.HistoryPage)
	}
	if err := json.NewDecoder(resp.Body).Decode(result); err != nil {
		return fmt.Errorf("invalid %s response", name)
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(result)
}
