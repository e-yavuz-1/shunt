package forge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	processLimiterMu sync.Mutex
	processLimiter   *tokenBucket
)

func sharedLimiter(cfg Config) *tokenBucket {
	processLimiterMu.Lock()
	defer processLimiterMu.Unlock()
	if processLimiter == nil {
		processLimiter = newTokenBucket(cfg.RatePerSecond, cfg.RateBurst)
	}
	return processLimiter
}

type admissionKey struct{}

// WithAdmission reserves a bounded turn for schedule checks before staging.
func WithAdmission(ctx context.Context) context.Context {
	return context.WithValue(ctx, admissionKey{}, true)
}

type tokenBucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time

	labelWaiters int
	queueWaiters int
	untilLabel   int
	admission    int
}

func newTokenBucket(rate float64, burst int) *tokenBucket {
	return &tokenBucket{
		rate:       rate,
		burst:      float64(burst),
		tokens:     float64(burst),
		last:       time.Now(),
		untilLabel: 4, // Give the first label an early turn.
	}
}

func (b *tokenBucket) wait(ctx context.Context, background bool) error {
	// Count both kinds of waiter so even a single-token bucket can
	// favor the queue without blocking labels when the queue is idle.
	b.mu.Lock()
	waiters := &b.queueWaiters
	if background {
		waiters = &b.labelWaiters
	}
	*waiters++
	defer func() {
		*waiters--
		b.mu.Unlock()
	}()
	for {
		now := time.Now()
		b.tokens = min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
		b.last = now
		labelTurn := b.labelWaiters > 0 && b.untilLabel == 0
		threshold := 1.0
		reserveForQueue := !labelTurn && (b.burst > 1 || b.queueWaiters > 0)
		if background && reserveForQueue || !background && labelTurn {
			threshold = 2
		}
		if b.tokens >= threshold {
			b.tokens--
			if background {
				b.untilLabel = 10
				b.admission = 0
				if landing, ok := ctx.Value(transientLabel{}).(*atomic.Bool); ok && landing.Load() {
					b.untilLabel = 2
				}
			} else if b.untilLabel > 0 {
				// Allow one page of schedules and their empty timeline pages.
				if ctx.Value(admissionKey{}) != nil && b.admission < 2*issuePageLimit {
					b.admission++
				} else {
					b.untilLabel--
				}
			}
			return nil
		}
		missing := min(b.burst, threshold-b.tokens)
		wait := time.Duration(missing / b.rate * float64(time.Second))
		b.mu.Unlock()

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			b.mu.Lock()
			return ctx.Err()
		case <-timer.C:
			b.mu.Lock()
		}
	}
}

type outageCircuit struct {
	mu          sync.Mutex
	until       time.Time
	backoff     time.Duration
	probing     bool
	rateLimited time.Time
	local       bool
	retryRepo   map[string]time.Time
}

func (c *Client) request(ctx context.Context, method, path string, body any) ([]byte, int, error) {
	return c.requestHeaders(ctx, method, path, body, nil)
}

func (c *Client) requestHeaders(ctx context.Context, method, path string, body any, headers *http.Header) ([]byte, int, error) {
	return c.requestChecked(ctx, method, path, body, headers, nil)
}

func (c *Client) requestChecked(ctx context.Context, method, path string, body any, headers *http.Header, check func() error) ([]byte, int, error) {
	var payload []byte
	var err error
	if body != nil {
		payload, err = json.Marshal(body)
		if err != nil {
			return nil, 0, err
		}
	}

	for attempt := 0; ; attempt++ {
		if err := c.allow(ctx, path); err != nil {
			return nil, 0, err
		}
		// Finish time-sensitive writes promptly after low-priority checks.
		// The write still consumes a token from the same process-wide limit.
		background := c.background && !(method == http.MethodPost && (strings.HasSuffix(path, "/labels") || strings.HasSuffix(path, "/cancel")))
		if err := c.limiter.wait(ctx, background); err != nil {
			return nil, 0, err
		}
		if err := c.allow(ctx, path); err != nil {
			return nil, 0, err
		}
		if check != nil {
			if err := check(); err != nil {
				return nil, 0, err
			}
		}

		data, status, header, err := c.send(ctx, method, c.apiBase+path, payload, true)
		if err != nil {
			if ctx.Err() != nil {
				return nil, 0, ctx.Err()
			}
			if c.retryableMethod(method) && attempt < c.cfg.RetryAttempts {
				if err := sleepContext(ctx, c.retryDelay(attempt)); err != nil {
					return nil, 0, err
				}
				continue
			}
			return nil, 0, c.unavailableAfterFailure(err)
		}

		if status >= 200 && status < 300 && status != http.StatusPartialContent {
			if headers != nil {
				*headers = header
			}
			return data, status, nil
		}
		statusErr := &httpStatusError{method: method, path: path, status: status, body: data}
		if status == http.StatusTooManyRequests {
			retryAt := c.setRateLimited(time.Now(), header)
			return nil, status, unavailable(statusErr, retryAt)
		}
		if status >= 500 && status < 600 {
			if c.retryableMethod(method) && attempt < c.cfg.RetryAttempts {
				if err := sleepContext(ctx, c.retryDelay(attempt)); err != nil {
					return nil, 0, err
				}
				continue
			}
			return nil, status, c.unavailableAfterFailure(statusErr)
		}
		return nil, status, statusErr
	}
}

func (c *Client) retryableMethod(method string) bool {
	return method == http.MethodGet || method == http.MethodHead
}

func (c *Client) retryDelay(attempt int) time.Duration {
	delay := c.cfg.RetryInitial
	for range attempt {
		if delay >= c.cfg.RetryMax/2 {
			return c.cfg.RetryMax
		}
		delay *= 2
	}
	return min(delay, c.cfg.RetryMax)
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Client) send(ctx context.Context, method, endpoint string, payload []byte, auth bool) ([]byte, int, http.Header, error) {
	var body io.Reader
	if payload != nil {
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, 0, nil, err
	}
	if auth {
		req.Header.Set("Authorization", "token "+c.token)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, nil, err
	}
	var data []byte
	var readErr error
	// Error responses may outlive the scan through httpStatusError.
	if page, ok := ctx.Value(prPageKey{}).(*bytes.Buffer); ok && resp.StatusCode == http.StatusOK {
		page.Reset()
		_, readErr = page.ReadFrom(resp.Body)
		data = page.Bytes()
	} else {
		data, readErr = io.ReadAll(resp.Body)
	}
	closeErr := resp.Body.Close()
	if readErr != nil {
		return nil, 0, resp.Header, readErr
	}
	if closeErr != nil {
		return nil, 0, resp.Header, closeErr
	}
	return data, resp.StatusCode, resp.Header, nil
}

func repositoryPrefix(path string) string {
	rest, ok := strings.CutPrefix(path, "/repos/")
	if ok {
		_, rest, _ = strings.Cut(rest, "/")
		if _, tail, found := strings.Cut(rest, "/"); found {
			return path[:len(path)-len(tail)]
		}
	}
	return ""
}

func (c *Client) allow(ctx context.Context, path string) error {
	for {
		now := time.Now()
		c.outage.mu.Lock()
		until := c.outage.until
		// A repository 5xx may be local. Let another repository trigger
		// one early health probe, never bypassing an instance cooldown.
		if len(c.outage.retryRepo) > 0 {
			if retryAt := c.outage.retryRepo[repositoryPrefix(path)]; now.Before(retryAt) {
				c.outage.mu.Unlock()
				return unavailable(nil, retryAt)
			}
		}
		if now.Before(until) && (!c.outage.local || now.Before(c.outage.rateLimited)) {
			retryAt := c.outage.until
			c.outage.mu.Unlock()
			return unavailable(nil, retryAt)
		}
		if !c.outage.until.IsZero() {
			if c.outage.probing {
				retryAt := c.outage.until
				c.outage.mu.Unlock()
				return unavailable(nil, retryAt)
			}
			c.outage.probing = true
			c.outage.mu.Unlock()

			err := c.probe(ctx)

			c.outage.mu.Lock()
			c.outage.probing = false
			if err != nil && ctx.Err() != nil {
				// Caller cancellation says nothing about forge health.
				c.outage.mu.Unlock()
				return ctx.Err()
			}
			if err != nil {
				retryAt := c.openOutageLocked(time.Now())
				c.outage.mu.Unlock()
				return unavailable(err, retryAt)
			}
			// A request already in flight may have opened a newer outage.
			if c.outage.until != until {
				retryAt := c.outage.until
				c.outage.mu.Unlock()
				return unavailable(nil, retryAt)
			}
			c.outage.until = time.Time{}
			c.outage.local = false
			c.outage.backoff = c.cfg.OutageInitial
			if time.Now().Before(c.outage.rateLimited) {
				retryAt := c.outage.rateLimited
				c.outage.mu.Unlock()
				return unavailable(ErrRateLimited, retryAt)
			}
			c.outage.mu.Unlock()
			return nil
		}
		if now.Before(c.outage.rateLimited) {
			retryAt := c.outage.rateLimited
			c.outage.mu.Unlock()
			return unavailable(ErrRateLimited, retryAt)
		}
		c.outage.mu.Unlock()
		return nil
	}
}

func (c *Client) probe(ctx context.Context) error {
	if err := c.limiter.wait(ctx, c.background); err != nil {
		return err
	}
	_, status, header, err := c.send(ctx, http.MethodGet, c.instanceBase+"/api/healthz", nil, false)
	if err != nil {
		return err
	}
	if status >= 200 && status < 300 {
		return nil
	}
	if status != http.StatusNotFound {
		return c.probeFailure("/api/healthz", status, header)
	}

	if err := c.limiter.wait(ctx, c.background); err != nil {
		return err
	}
	_, status, header, err = c.send(ctx, http.MethodGet, c.apiBase+"/version", nil, true)
	if err != nil {
		return err
	}
	if status < 200 || status >= 300 {
		return c.probeFailure("/version", status, header)
	}
	return nil
}

func (c *Client) probeFailure(path string, status int, header http.Header) error {
	if status == http.StatusTooManyRequests {
		c.setRateLimited(time.Now(), header)
		return ErrRateLimited
	}
	// The resource request has not been sent. A probe cannot confirm its result.
	return fmt.Errorf("health probe %s: http %d", path, status)
}

func (c *Client) unavailableAfterFailure(cause error) error {
	c.outage.mu.Lock()
	global := !c.outage.until.IsZero() && !c.outage.local
	now := time.Now()
	retryAt := c.openOutageLocked(now)
	if failure, ok := cause.(*httpStatusError); ok && !global {
		if repo := repositoryPrefix(failure.path); repo != "" {
			c.outage.local = true
			// A healthy instance probe cannot clear a repository's cooldown.
			if c.outage.retryRepo == nil {
				c.outage.retryRepo = make(map[string]time.Time)
			}
			maps.DeleteFunc(c.outage.retryRepo, func(_ string, t time.Time) bool { return !now.Before(t) })
			c.outage.retryRepo[repo] = retryAt
		}
	}
	c.outage.mu.Unlock()
	return unavailable(cause, retryAt)
}

func (c *Client) openOutageLocked(now time.Time) time.Time {
	c.outage.local = false
	c.outage.until = now.Add(c.outage.backoff)
	if c.outage.rateLimited.After(c.outage.until) {
		c.outage.until = c.outage.rateLimited
	}
	if c.outage.backoff >= c.cfg.OutageMax/2 {
		c.outage.backoff = c.cfg.OutageMax
	} else {
		c.outage.backoff *= 2
	}
	return c.outage.until
}

func (c *Client) setRateLimited(now time.Time, header http.Header) time.Time {
	retryAt := now.Add(c.cfg.RetryInitial)
	if retryAfter := strings.TrimSpace(header.Get("Retry-After")); retryAfter != "" {
		if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
			retryAt = now.Add(time.Duration(seconds) * time.Second)
		} else if when, err := http.ParseTime(retryAfter); err == nil && when.After(now) {
			retryAt = when
		}
	}

	c.outage.mu.Lock()
	if retryAt.After(c.outage.rateLimited) {
		c.outage.rateLimited = retryAt
	}
	retryAt = c.outage.rateLimited
	c.outage.mu.Unlock()
	return retryAt
}

func unavailable(cause error, retryAt time.Time) error {
	return &UnavailableError{Cause: cause, RetryAt: retryAt}
}

type httpStatusError struct {
	method string
	path   string
	status int
	body   []byte
}

func (e *httpStatusError) HTTPStatus() int { return e.status }

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("%s %s: http %d", e.method, e.path, e.status)
}

func (e *httpStatusError) Is(target error) bool {
	return target == ErrRateLimited && e.status == http.StatusTooManyRequests
}
