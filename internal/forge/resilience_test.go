package forge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestMain(m *testing.M) {
	// Local HTTP fixtures need no production pacing. Tests of rate limits
	// install their own buckets. Live forge tests keep the normal defaults.
	if os.Getenv("SHUNT_FORGE_INTEGRATION") != "1" {
		cfg := testResilienceConfig()
		processLimiter = newTokenBucket(cfg.RatePerSecond, cfg.RateBurst)
	}
	m.Run()
}

func TestTransientLabelBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var landing atomic.Bool
		ctx := WithTransientLabel(t.Context(), &landing)
		b := newTokenBucket(1, 4)
		c := &Client{limiter: b}
		for i, want := range []int{10, 2, 10} {
			landing.Store(i > 0)
			if i == 2 {
				ctx = t.Context() // confirmed merge
			}
			if err := b.wait(ctx, true); err != nil {
				t.Fatal(err)
			}
			if b.untilLabel != want || c.LabelCapacity() != (i < 2) {
				t.Fatalf("step %d: interval=%d spare=%v", i, b.untilLabel, c.LabelCapacity())
			}
		}
		time.Sleep(time.Second)
		if !c.LabelCapacity() {
			t.Fatal("refilled bucket still serializes labels")
		}
	})
}

func TestAdmissionYieldsToLabels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTokenBucket(1, 1)
		ctx := WithAdmission(t.Context())
		budget := 2*issuePageLimit + b.untilLabel
		for i := 1; i <= budget; i++ {
			if err := b.wait(ctx, false); err != nil {
				t.Fatal(err)
			}
			if (b.untilLabel == 0) != (i == budget) {
				t.Fatalf("unexpected label turn after %d requests", i)
			}
		}
	})
}

func TestLabelProgressUnderContinuousQueueTraffic(t *testing.T) {
	for _, burst := range []int{1, 4} {
		t.Run(fmt.Sprintf("burst=%d", burst), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTokenBucket(1, burst)
				b.tokens = 0
				start := time.Now()
				done := make(chan time.Duration, 1)
				go func() {
					if err := b.wait(t.Context(), true); err != nil {
						t.Error(err)
					}
					done <- time.Since(start)
				}()
				synctest.Wait()
				for range 8 {
					if err := b.wait(t.Context(), false); err != nil {
						t.Fatal(err)
					}
				}
				if elapsed := <-done; elapsed > 5*time.Second {
					t.Errorf("label waited %s under sustained traffic", elapsed)
				}
				if elapsed := time.Since(start); elapsed != 9*time.Second {
					t.Errorf("nine requests at 1/s took %s", elapsed)
				}
			})
		})
	}
}

func TestQueueBudgetUnderSustainedLabelTraffic(t *testing.T) {
	for _, burst := range []int{1, 4} {
		t.Run(fmt.Sprintf("burst=%d", burst), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTokenBucket(1, burst)
				b.tokens = 0
				start := time.Now()
				done := make(chan struct{})
				go func() {
					defer close(done)
					for range 20 {
						if err := b.wait(t.Context(), true); err != nil {
							t.Error(err)
							return
						}
					}
				}()
				synctest.Wait()
				for range 120 {
					if err := b.wait(t.Context(), false); err != nil {
						t.Fatal(err)
					}
				}
				// Reserve ten queue grants per label under contention.
				if elapsed := time.Since(start); elapsed != 132*time.Second {
					t.Errorf("120 queue requests at 1/s took %s with labels pending", elapsed)
				}
				<-done
			})
		})
	}
}

func TestReadRetriesRetryableServerFailure(t *testing.T) {
	resetProcessLimiter(t)
	var requests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/repos/o/r/pulls" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if requests == 1 {
			http.Error(w, "temporary failure", http.StatusBadGateway)
			return
		}
		_, _ = w.Write([]byte(`[]`))
	}))
	defer srv.Close()

	client := newTestClient(t, srv.URL, testResilienceConfig())
	if _, err := client.ListOpenPRs(context.Background(), "o", "r", ""); err != nil {
		t.Fatalf("ListOpenPRs: %v", err)
	}
	if requests != 2 {
		t.Fatalf("requests = %d, want 2", requests)
	}
}

func TestMutationDoesNotRetryServerFailure(t *testing.T) {
	resetProcessLimiter(t)
	var requests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		http.Error(w, "temporary failure", http.StatusBadGateway)
	}))
	defer srv.Close()

	client := newTestClient(t, srv.URL, testResilienceConfig())
	err := client.SetCommitStatus(context.Background(), "o", "r", "abc", "queue", "pending", "", "")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("SetCommitStatus error = %v, want unavailable", err)
	}
	var unavailableErr *UnavailableError
	if !errors.As(err, &unavailableErr) {
		t.Fatalf("SetCommitStatus error = %v, want UnavailableError", err)
	}
	if requests != 1 {
		t.Fatalf("requests = %d, want 1", requests)
	}
}

func TestRepositoryFailureDoesNotBlockHealthyQueue(t *testing.T) {
	var calls atomic.Int32
	resetProcessLimiter(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/broken/raw/.shunt.yml":
			calls.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		case "/api/healthz":
			w.WriteHeader(http.StatusNoContent)
		case "/api/v1/repos/o/healthy/pulls":
			fmt.Fprint(w, "[]")
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
	}))
	defer srv.Close()
	cfg := testResilienceConfig()
	cfg.OutageInitial, cfg.OutageMax = time.Minute, time.Minute
	c := newTestClient(t, srv.URL, cfg)
	for range 2 {
		if _, err := c.ReadFile(t.Context(), "o", "broken", "main", ".shunt.yml"); err == nil {
			t.Fatal("accepted missing configuration")
		}
		if _, err := c.ListOpenPRs(t.Context(), "o", "healthy", ""); err != nil {
			t.Fatalf("unrelated queue blocked: %v", err)
		}
	}
	if got := int(calls.Load()); got != cfg.RetryAttempts+1 {
		t.Fatalf("healthy probe reset broken repository backoff: %d calls", got)
	}
}

func TestOperatorCannotConsumeLastQueueToken(t *testing.T) {
	resetProcessLimiter(t)
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()
	cfg := testResilienceConfig()
	cfg.RatePerSecond, cfg.RateBurst = 0.01, 2
	c := newTestClient(t, srv.URL, cfg)
	c.limiter.tokens = 1
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	if _, err := c.Operator(ctx, "invalid"); err == nil || calls.Load() != 0 || c.limiter.tokens < 1 {
		t.Fatalf("operator used queue reserve: calls=%d err=%v", calls.Load(), err)
	}
}

func TestCircuitQuietsRequestsProbesAndRecovers(t *testing.T) {
	resetProcessLimiter(t)
	cfg := testResilienceConfig()
	cfg.RetryAttempts = 0
	cfg.OutageInitial, cfg.OutageMax = time.Minute, time.Minute

	var mu sync.Mutex
	apiRequests := 0
	healthRequests := 0
	healthStarted := make(chan struct{})
	releaseHealth := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls":
			mu.Lock()
			apiRequests++
			n := apiRequests
			mu.Unlock()
			if n == 1 {
				http.Error(w, "temporary failure", http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`[]`))
		case "/api/healthz":
			mu.Lock()
			healthRequests++
			mu.Unlock()
			close(healthStarted)
			<-releaseHealth
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	client := newTestClient(t, srv.URL, cfg)
	if _, err := client.ListOpenPRs(context.Background(), "o", "r", ""); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("initial ListOpenPRs error = %v, want unavailable", err)
	}
	if _, err := client.ListOpenPRs(context.Background(), "o", "r", ""); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("quiet ListOpenPRs error = %v, want unavailable", err)
	}

	expireCircuit(client)
	first := make(chan error, 1)
	go func() {
		_, err := client.ListOpenPRs(context.Background(), "o", "r", "")
		first <- err
	}()
	<-healthStarted

	_, secondErr := client.ListOpenPRs(context.Background(), "o", "r", "")
	if !errors.Is(secondErr, ErrUnavailable) {
		t.Fatalf("concurrent ListOpenPRs error = %v, want unavailable", secondErr)
	}
	close(releaseHealth)
	if err := <-first; err != nil {
		t.Fatalf("probe ListOpenPRs: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if healthRequests != 1 {
		t.Fatalf("health requests = %d, want 1", healthRequests)
	}
	if apiRequests != 2 {
		t.Fatalf("API requests = %d, want 2", apiRequests)
	}
}

func TestCancelledRecoveryProbeDoesNotExtendOutage(t *testing.T) {
	resetProcessLimiter(t)
	started := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/healthz" {
			select {
			case <-started:
				w.WriteHeader(http.StatusNoContent)
			default:
				close(started)
				<-r.Context().Done()
			}
			return
		}
		fmt.Fprint(w, "[]")
	}))
	defer srv.Close()
	cfg := testResilienceConfig()
	cfg.OutageInitial, cfg.OutageMax = time.Minute, time.Minute
	c := newTestClient(t, srv.URL, cfg).BackgroundClient()
	expireCircuit(c)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := c.OpenLabelPRs(ctx, "o", "r")
		done <- err
	}()
	select {
	case <-started:
		cancel()
	case <-ctx.Done():
		t.Fatal("probe did not start")
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled probe: %v", err)
	}
	if _, err := c.OpenLabelPRs(t.Context(), "o", "r"); err != nil {
		t.Fatalf("next scan blocked by cancelled probe: %v", err)
	}
}

func TestHealthProbeUsesRootURLAndVersionFallback(t *testing.T) {
	resetProcessLimiter(t)
	var rootRequests, versionRequests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/healthz":
			rootRequests++
			if got := r.Header.Get("Authorization"); got != "" {
				t.Fatalf("root health authorization = %q, want empty", got)
			}
			http.NotFound(w, r)
		case "/api/v1/version":
			versionRequests++
			if got := r.Header.Get("Authorization"); got != "token token" {
				t.Fatalf("version authorization = %q", got)
			}
			w.WriteHeader(http.StatusNoContent)
		case "/api/v1/repos/o/r/pulls":
			_, _ = w.Write([]byte(`[]`))
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	client := newTestClient(t, srv.URL, testResilienceConfig())
	expireCircuit(client)
	if _, err := client.ListOpenPRs(context.Background(), "o", "r", ""); err != nil {
		t.Fatalf("ListOpenPRs: %v", err)
	}
	if rootRequests != 1 || versionRequests != 1 {
		t.Fatalf("root/version requests = %d/%d, want 1/1", rootRequests, versionRequests)
	}
}

func TestMissingProbeDoesNotConfirmDeletion(t *testing.T) {
	resetProcessLimiter(t)
	var versions, deletes int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodDelete:
			deletes++
		case r.URL.Path == "/api/v1/version":
			versions++
		case r.URL.Path != "/api/healthz":
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	c := newTestClient(t, srv.URL, testResilienceConfig())
	if err := c.DeleteBranch(t.Context(), "o", "r", "topic"); err != nil {
		t.Fatalf("already deleted branch: %v", err)
	}
	expireCircuit(c)
	if ok, err := c.CancelAutomerge(t.Context(), "o", "r", 7); ok || !errors.Is(err, ErrUnavailable) || errors.Is(err, ErrNotFound) {
		t.Errorf("CancelAutomerge = %v, %v, want false and unavailable", ok, err)
	}
	expireCircuit(c)
	var status *httpStatusError
	if err := c.DeleteBranch(t.Context(), "o", "r", "topic"); !errors.Is(err, ErrUnavailable) || errors.As(err, &status) {
		t.Errorf("DeleteBranch = %v, want unavailable without a resource response (got %v)", err, status)
	}
	if versions != 2 || deletes != 1 {
		t.Fatalf("version probes/deletes = %d/%d, want 2/1", versions, deletes)
	}
}

func TestProbeConflictDoesNotConfirmSchedule(t *testing.T) {
	resetProcessLimiter(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/healthz" {
			t.Errorf("unexpected request to %s", r.URL.Path)
		}
		http.Error(w, "already scheduled", http.StatusConflict)
	}))
	defer srv.Close()
	c := newTestClient(t, srv.URL, testResilienceConfig())
	expireCircuit(c)
	got, err := c.ScheduleAutomerge(t.Context(), "o", "r", 7, "merge", "head")
	if got.Eligible || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("ScheduleAutomerge = %+v, %v, want ineligible and unavailable", got, err)
	}
}

func TestHealthProbeDoesNotFallbackAfterNon404(t *testing.T) {
	resetProcessLimiter(t)
	var versionRequests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/healthz":
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		case "/api/v1/version":
			versionRequests++
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	client := newTestClient(t, srv.URL, testResilienceConfig())
	expireCircuit(client)
	if _, err := client.ListOpenPRs(context.Background(), "o", "r", ""); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("ListOpenPRs error = %v, want unavailable", err)
	}
	if versionRequests != 0 {
		t.Fatalf("version requests = %d, want 0", versionRequests)
	}
}

func TestRateLimitCooldownSurvivesHealthProbe(t *testing.T) {
	resetProcessLimiter(t)
	var apiRequests, healthRequests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls":
			apiRequests++
			w.Header().Set("Retry-After", "1")
			http.Error(w, "slow down", http.StatusTooManyRequests)
		case "/api/healthz":
			healthRequests++
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Fatalf("unexpected request path: %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	client := newTestClient(t, srv.URL, testResilienceConfig())
	if _, err := client.ListOpenPRs(context.Background(), "o", "r", ""); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("initial ListOpenPRs error = %v, want rate limited", err)
	}
	expireCircuit(client)
	if _, err := client.ListOpenPRs(context.Background(), "o", "r", ""); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("post-health ListOpenPRs error = %v, want rate limited", err)
	}
	if healthRequests != 1 {
		t.Fatalf("health requests = %d, want 1", healthRequests)
	}
	if apiRequests != 1 {
		t.Fatalf("API requests = %d, want 1", apiRequests)
	}
}

func TestLimiterIsSharedAcrossClients(t *testing.T) {
	resetProcessLimiter(t)
	cfg := testResilienceConfig()
	first := newTestClient(t, "https://example.invalid", cfg)
	second := newTestClient(t, "https://example.invalid", cfg)
	if first.limiter != second.limiter {
		t.Fatal("clients did not share the process limiter")
	}
}

func TestConfigValidate(t *testing.T) {
	if err := DefaultConfig().Validate(); err != nil {
		t.Fatalf("default config: %v", err)
	}
	cfg := DefaultConfig()
	cfg.OutageMax = cfg.OutageInitial - time.Second
	if err := cfg.Validate(); err == nil {
		t.Fatal("Validate accepted reversed outage durations")
	}
	if _, err := NewWithConfig("https://example.invalid", "token", cfg); err == nil {
		t.Fatal("NewWithConfig accepted invalid configuration")
	}
}

func testResilienceConfig() Config {
	return Config{
		RatePerSecond: 1000,
		RateBurst:     100,
		RetryInitial:  time.Millisecond,
		RetryMax:      time.Millisecond,
		RetryAttempts: 1,
		OutageInitial: 10 * time.Millisecond,
		OutageMax:     20 * time.Millisecond,
	}
}

func newTestClient(t *testing.T, instanceURL string, cfg Config) *Client {
	t.Helper()
	client, err := NewWithConfig(instanceURL, "token", cfg)
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	return client
}

func expireCircuit(client *Client) {
	client.outage.mu.Lock()
	client.outage.until = time.Now().Add(-time.Millisecond)
	clear(client.outage.retryRepo)
	client.outage.backoff = client.cfg.OutageInitial
	client.outage.mu.Unlock()
}

func resetProcessLimiter(t *testing.T) {
	t.Helper()
	processLimiterMu.Lock()
	previous := processLimiter
	processLimiter = nil
	processLimiterMu.Unlock()
	t.Cleanup(func() {
		processLimiterMu.Lock()
		processLimiter = previous
		processLimiterMu.Unlock()
	})
}

func TestConcurrentOpenPRPages(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/repos/o/denied/pulls" {
			http.Error(w, "denied", http.StatusForbidden)
			return
		}
		w.Header().Set("X-Total-Count", "2")
		n := r.URL.Query().Get("page")
		fmt.Fprintf(w, `[{"number":%s,"head":{"sha":%q}}]`, n, r.URL.Path+n)
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	_, err := c.ListOpenPRs(WithHeadCheck(t.Context(), 0, ""), "o", "denied", "")
	var denied *httpStatusError
	if !errors.As(err, &denied) {
		t.Fatalf("expected a failed listing, got %v", err)
	}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			repo := strconv.Itoa(i)
			prefix := "/api/v1/repos/o/" + repo + "/pulls"
			rows, err := c.ListOpenPRs(WithHeadCheck(t.Context(), 0, ""), "o", repo, "")
			if err != nil || len(rows) != 2 || rows[0].Head.Sha != prefix+"1" || rows[1].Head.Sha != prefix+"2" {
				t.Errorf("repo %s: rows=%v err=%v", repo, rows, err)
			}
		})
	}
	wg.Wait()
	if string(denied.body) != "denied\n" {
		t.Fatal("a later scan overwrote an earlier error")
	}
}

func TestHeadScanDuringMerge(t *testing.T) {
	t.Run("plain", func(t *testing.T) { testHeadScan(t, false) })
	t.Run("labels", func(t *testing.T) { testHeadScan(t, true) })
}

func testHeadScan(t *testing.T, labels bool) {
	for _, mode := range []string{"stable", "shared", "churn"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				call := calls.Add(1)
				if call > 4 {
					t.Error("unbounded scan retry")
					http.Error(w, "unexpected request", 400)
					return
				}
				if r.URL.Query().Get("page") == "1" {
					total := "3"
					if call == 3 && mode != "churn" {
						total = "2"
					}
					w.Header().Set("X-Total-Count", total)
					fmt.Fprint(w, `[{"number":1,"head":{"sha":"tip"}}]`)
					return
				}
				w.Header().Set("X-Total-Count", "2")
				sha := "other"
				if call == 4 && mode == "shared" {
					sha = "tip"
				}
				fmt.Fprintf(w, `[{"number":2,"head":{"sha":%q}}]`, sha)
			}))
			defer srv.Close()
			ctx := WithHeadCheck(t.Context(), 1, "tip")
			var prs []PullRequest
			var err error
			client := New(srv.URL, "token")
			if labels {
				var rows []LabelPR
				rows, err = client.OpenLabelPRs(ctx, "o", "r")
				for _, row := range rows {
					prs = append(prs, row.PullRequest)
				}
			} else {
				prs, err = client.ListOpenPRs(ctx, "o", "r", "")
			}
			if calls.Load() != 4 || mode == "stable" && (err != nil || len(prs) != 1 || prs[0].Number != 1) ||
				mode == "shared" && !errors.Is(err, ErrSharedHead) || mode == "churn" && (err == nil || len(prs) != 0) {
				t.Fatalf("calls=%d prs=%v err=%v", calls.Load(), prs, err)
			}
		})
	}
}

func TestHeadCheckFields(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Total-Count", "1")
		fmt.Fprint(w, `[{"number":2,"state":"open","merged":true,"title":"title","body":"details","head":{"sha":"tip"},"base":{"ref":"main"}}]`)
	}))
	defer srv.Close()
	client := New(srv.URL, "")
	for _, sha := range []string{"tip", ""} {
		rows, err := client.ListOpenPRs(WithHeadCheck(t.Context(), 2, sha), "o", "r", "main")
		if err != nil || len(rows) != 1 || rows[0].Number != 2 || rows[0].Head.Sha != "tip" || rows[0].State != "open" || rows[0].Base.Ref != "main" || !rows[0].Merged {
			t.Fatalf("ownership check: %v, %v", rows, err)
		}
		if sha != "" && (rows[0].Body != "" || rows[0].Title != "") {
			t.Fatal("ownership scan retained unrelated PR text")
		}
		if sha == "" && (rows[0].Body != "details" || rows[0].Title != "title") {
			t.Fatal("admission lost PR text")
		}
	}
}

func TestHeadCheckPageIsolation(t *testing.T) {
	for _, size := range []int{50, 100} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			first := make([]PullRequest, size)
			for i := range first {
				first[i].Number, first[i].Head.Sha = i+1, strconv.Itoa(i+1)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Total-Count", strconv.Itoa(size+1))
				if r.URL.Query().Get("page") == "1" {
					_ = json.NewEncoder(w).Encode(first)
					return
				}
				if r.URL.Path == "/api/v1/repos/o/missing/pulls" {
					fmt.Fprintf(w, `[{"number":%d}]`, size+1)
					return
				}
				fmt.Fprintf(w, `[{"number":%d,"head":{"sha":"2"}}]`, size+1)
			}))
			defer srv.Close()
			c := New(srv.URL, "")
			ctx := WithHeadCheck(t.Context(), 2, "2")
			if _, err := c.ListOpenPRs(ctx, "o", "missing", ""); err == nil || err.Error() != "missing pull request head" {
				t.Fatalf("last row without a head: %v", err)
			}
			if _, err := c.ListOpenPRs(ctx, "o", "shared", ""); !errors.Is(err, ErrSharedHead) {
				t.Fatalf("shared head on last page: %v", err)
			}
		})
	}
}

func TestLargeGreenQueuePages(t *testing.T) {
	for _, tc := range []struct {
		cap    int
		total  bool
		reject int
		want   int32
	}{
		{300, true, 0, 167}, // Three initial pages, then 164 fresh reads.
		{300, false, 0, 332},
		{300, true, 422, 167},
		{250, true, 400, 167},
		{100, true, 0, 385},
		{100, true, 422, 386},
		{50, false, 0, 825},
	} {
		t.Run(fmt.Sprint(tc), func(t *testing.T) {
			resetProcessLimiter(t)
			items := make([]PullRequest, 250)
			for i := range items {
				items[i].Number, items[i].Head.Sha = i+1, strconv.Itoa(i+1)
			}
			var pages, merged atomic.Int32
			var extra atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				pages.Add(1)
				page, _ := strconv.Atoi(r.URL.Query().Get("page"))
				limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
				if limit > tc.cap && tc.reject != 0 {
					w.WriteHeader(tc.reject)
					return
				}
				size := min(tc.cap, limit)
				open := items[merged.Load():]
				if extra.Load() {
					other := items[0]
					other.Number, other.Base.Ref = 251, "other"
					open = append(open, other)
				}
				if len(open) == 100 {
					// A new owner can appear without an extra PR.
					open = append([]PullRequest(nil), open...)
					open[99].Head.Sha = open[0].Head.Sha
				}
				if tc.total {
					w.Header().Set("X-Total-Count", strconv.Itoa(len(open)))
				}
				start := min((page-1)*size, len(open))
				_ = json.NewEncoder(w).Encode(open[start:min(start+size, len(open))])
			}))
			defer srv.Close()
			c := newTestClient(t, srv.URL, testResilienceConfig())
			for n := 1; n <= 150; n++ {
				if n%10 == 1 {
					rows, err := c.ListOpenPRs(WithHeadCheck(t.Context(), 0, ""), "o", "r", "")
					if err != nil || len(rows) != 251-n {
						t.Fatalf("admission %d: %d rows, %v", n, len(rows), err)
					}
				}
				rows, err := c.ListOpenPRs(WithHeadCheck(t.Context(), n, strconv.Itoa(n)), "o", "r", "")
				if err != nil || len(rows) != 1 || rows[0].Number != n {
					t.Fatalf("release %d: %v, %v", n, rows, err)
				}
				merged.Add(1)
			}
			if pages.Load() != tc.want {
				t.Fatalf("pages=%d, want %d", pages.Load(), tc.want)
			}
			ctx := WithHeadCheck(t.Context(), 151, items[150].Head.Sha)
			if _, err := c.ListOpenPRs(ctx, "o", "r", ""); !errors.Is(err, ErrSharedHead) {
				t.Fatalf("missed shared head after merge: %v", err)
			}
			merged.Store(0)
			extra.Store(true)
			ctx = WithHeadCheck(t.Context(), 1, items[0].Head.Sha)
			for i := range 3 {
				pages.Store(0)
				if _, err := c.ListOpenPRs(ctx, "o", "r", ""); !errors.Is(err, ErrSharedHead) {
					t.Fatalf("missed a new owner beyond the previous total: %v", err)
				}
				if tc.cap == 250 && pages.Load() != [3]int32{2, 3, 2}[i] {
					t.Fatalf("scan %d: expected one rejected probe and reuse of 250, got %d requests", i, pages.Load())
				}
			}
		})
	}
}

func TestListOpenPRsReadsEveryPage(t *testing.T) {
	resetProcessLimiter(t)
	var pages []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page := r.URL.Query().Get("page")
		pages = append(pages, page)
		var n, first int
		switch page {
		case "1":
			n, first = issuePageLimit, 1
		case "2":
			n, first = 3, issuePageLimit+1
		default:
			t.Fatalf("unexpected page %q", page)
		}
		body := "["
		for i := 0; i < n; i++ {
			if i > 0 {
				body += ","
			}
			body += fmt.Sprintf(`{"number":%d,"base":{"ref":"main"}}`, first+i)
		}
		_, _ = w.Write([]byte(body + "]"))
	}))
	defer srv.Close()

	client := newTestClient(t, srv.URL, testResilienceConfig())
	prs, err := client.ListOpenPRs(context.Background(), "o", "r", "main")
	if err != nil {
		t.Fatalf("ListOpenPRs: %v", err)
	}
	if len(prs) != issuePageLimit+3 {
		t.Fatalf("got %d pull requests, want %d", len(prs), issuePageLimit+3)
	}
	if len(pages) != 2 {
		t.Fatalf("pages requested = %v, want [1 2]", pages)
	}
}

func TestProbeCannotClearNewerOutage(t *testing.T) {
	resetProcessLimiter(t)
	started, finish := make(chan struct{}), make(chan struct{})
	failed := make(chan error, 1)
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/healthz" {
			close(finish)
			if err := <-failed; !errors.Is(err, ErrUnavailable) {
				t.Errorf("overlapping request: %v", err)
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if requests.Add(1) == 1 {
			close(started)
			<-finish
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, "[]")
	}))
	defer srv.Close()
	cfg := testResilienceConfig()
	cfg.RetryAttempts = 0
	cfg.OutageInitial, cfg.OutageMax = time.Minute, time.Minute
	c := newTestClient(t, srv.URL, cfg)
	go func() {
		_, err := c.ListOpenPRs(t.Context(), "o", "r", "")
		failed <- err
	}()
	<-started
	expireCircuit(c)
	_, err := c.ListOpenPRs(t.Context(), "o", "r", "")
	if !errors.Is(err, ErrUnavailable) || requests.Load() != 1 {
		t.Fatalf("stale probe reopened API: requests=%d err=%v", requests.Load(), err)
	}
}

func TestProbeRespectsRetryAfter(t *testing.T) {
	resetProcessLimiter(t)
	var probes atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probes.Add(1)
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()
	c := newTestClient(t, srv.URL, testResilienceConfig())
	expireCircuit(c)
	before := time.Now()
	var outage *UnavailableError
	if err := c.allow(t.Context(), ""); !errors.As(err, &outage) || outage.RetryAt.Before(before.Add(time.Minute)) {
		t.Fatalf("probe ignored Retry-After: %v", err)
	}
	if err := c.allow(t.Context(), ""); !errors.Is(err, ErrUnavailable) || probes.Load() != 1 {
		t.Fatalf("probed during cooldown: requests=%d err=%v", probes.Load(), err)
	}
}
