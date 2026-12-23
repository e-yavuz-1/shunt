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
	"strings"
	"time"

	"github.com/rbtr/shunt/internal/engine"
	"github.com/rbtr/shunt/internal/metrics"
)

func explainHandler(reports *engine.Reports, token string) http.HandlerFunc {
	// Bound the demand on the shared forge client.
	busy := make(chan struct{}, 1)
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if token == "" || !hmac.Equal([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		select {
		case busy <- struct{}{}:
			defer func() { <-busy }()
		default:
			http.Error(w, "report in progress", http.StatusTooManyRequests)
			return
		}
		q := r.URL.Query()
		key := metrics.Labels{Owner: q.Get("owner"), Repo: q.Get("repo"), Base: q.Get("base")}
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

func explain(ctx context.Context, args []string, out io.Writer) error {
	if len(args) != 3 {
		return errors.New("usage: shunt explain OWNER REPO BASE")
	}
	token := strings.TrimSpace(os.Getenv("SHUNT_EXPLAIN_TOKEN"))
	if token == "" {
		return errors.New("SHUNT_EXPLAIN_TOKEN required")
	}
	u, err := url.Parse(env("SHUNT_EXPLAIN_URL", "http://127.0.0.1:8080"))
	if err != nil || u.Host == "" || u.User != nil || u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "::1")) {
		return errors.New("SHUNT_EXPLAIN_URL requires HTTPS or loopback HTTP")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/explain"
	u.RawQuery = url.Values{"owner": {args[0]}, "repo": {args[1]}, "base": {args[2]}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return errors.New("invalid explain request")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := http.Client{Timeout: 2 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return errors.New("explain request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("explain returned HTTP %d", resp.StatusCode)
	}
	var rows []engine.Explanation
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		return errors.New("invalid explain response")
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(rows)
}
