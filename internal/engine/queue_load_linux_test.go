package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/hold"
)

type loadPR struct {
	forge.PullRequest
	Labels []map[string]any `json:"labels"`
}

type loadForge struct {
	sync.Mutex
	failGate, throttleProbe bool
	unavailable, throttled int
	routes map[string]int
	offset int
	previous []loadPR
	prs                        []loadPR
	eligible, count, writes    int
	misses, failures, merged   int
	tip, gate, branch, profile string
	faults                     map[int]bool
	start, first, last         time.Time
	stage                      []int64
	applied                    [5]int
	late, lookups              int
	seen                       map[int]uint
}

var catalog = []map[string]any{
	{"id": 1, "name": "waiting"}, {"id": 2, "name": "testing"},
	{"id": 3, "name": "done"}, {"id": 4, "name": "release"},
	{"id": 5, "name": "other"},
}

func (f *loadForge) BuildStaging(_ context.Context, _, _, branch string, refs []gitops.MergedRef) (string, int, error) {
	f.Lock()
	defer f.Unlock()
	f.branch = branch
	for range refs {
		f.stage = append(f.stage, time.Since(f.start).Microseconds())
	}
	return "staged", 0, nil
}

func (f *loadForge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/repos/example/project/")
	if f.profile == "slow" {
		time.Sleep(time.Millisecond)
		if strings.Contains(path, "labels") {
			time.Sleep(9 * time.Millisecond)
		}
	}
	f.Lock()
	defer f.Unlock()
	f.count++
	if path == "actions/runs" && f.failGate {
		f.failGate = false
		f.unavailable++
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if r.URL.Path == "/api/healthz" {
		if f.throttleProbe {
			f.throttleProbe = false
			f.throttled++
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(200)
		return
	}
	send := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	parts := strings.Split(path+"/", "/")
	n, _ := strconv.Atoi(strings.TrimPrefix(parts[1], "h"))
	if f.routes == nil {
		f.routes = make(map[string]int)
	}
	key := parts[0]
	if key == "issues" {
		key = parts[2]
		if key == "timeline" && page > 1 {
			key = "timelineNext"
		}
	} else if path == "pulls" {
		key = "open"
	}
	f.routes[r.Method+"-"+key]++
	n -= f.offset
	switch {
	case path == "pulls":
		var open []loadPR
		for _, p := range f.prs {
			if !p.Merged {
				open = append(open, p)
			}
		}
		send(open[min(len(open), (page-1)*50):min(len(open), page*50)])
	case parts[0] == "pulls" && n <= 0:
		if n+len(f.previous) <= 0 {
			f.misses++
			http.NotFound(w, r)
			return
		}
		send(f.previous[n+len(f.previous)-1])
	case parts[0] == "pulls":
		send(f.prs[n-1])
	case strings.HasSuffix(path, "/timeline"):
		if page == 1 && n > len(f.prs)-f.eligible {
			fmt.Fprint(w, `[{"id":1,"type":"pull_scheduled_merge"}]`)
		} else {
			fmt.Fprint(w, "[]")
		}
	case path == "branch_protections", parts[0] == "commits", strings.HasSuffix(path, "/comments"):
		fmt.Fprint(w, "[]")
	case parts[0] == "branches":
		send(map[string]any{"commit": map[string]string{"id": f.tip}})
	case path == "actions/runs":
		fmt.Fprintf(w, `{"total_count":1,"workflow_runs":[{"id":1,"event":"push","commit_sha":"staged","prettyref":%q,"index_in_repo":1,"workflow_id":"gate","status":%q,"html_url":"run"}]}`, f.branch, f.gate)
	case parts[0] == "statuses":
		var body struct{ State string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.State != "success" || n != len(f.prs)-f.eligible+1+f.merged || f.gate != "success" {
			f.misses++
			w.WriteHeader(400)
			return
		}
		p := &f.prs[n-1]
		p.Merged, p.State = true, "closed"
		p.MergeCommitSHA = fmt.Sprint("m", n)
		p.MergeParentSHA, f.tip = f.tip, p.MergeCommitSHA
		f.merged++
		f.last = time.Now()
		if f.merged == 1 {
			f.first = f.last
		}
	case strings.HasPrefix(path, "git/commits/m"):
		id, _ := strconv.Atoi(strings.TrimPrefix(parts[2], "m"))
		fmt.Fprintf(w, `{"sha":%q,"parents":[{"sha":%q}]}`, parts[2], f.prs[id-1].MergeParentSHA)
	case path == "labels":
		f.lookups++
		send(catalog)
	case strings.HasPrefix(path, "issues/") && parts[2] == "labels":
		p := &f.prs[n-1]
		f.writes++
		if f.profile == "throttled" && f.failures == 0 && r.Method == "POST" {
			f.failures++
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		if (f.profile == "outage" && f.failures == 0 || f.profile == "extended" && f.failures < 3) && r.Method == "POST" {
			f.failures++
			w.WriteHeader(503)
			return
		}
		if (f.profile == "soak" && (f.offset/len(f.prs))%25 == 0 && n == len(f.prs) || f.profile == "fault" || f.profile == "restart" || f.profile == "persistent") && p.Merged && n%4 == 0 && (!f.faults[n] || f.profile == "persistent") && r.Method == "POST" {
			f.faults[n] = true
			f.failures++
			w.WriteHeader(422)
			return
		}
		switch r.Method {
		case "POST":
			var body struct{ Labels []int }
			_ = json.NewDecoder(r.Body).Decode(&body)
			for _, id := range body.Labels {
				if (id == 3 || id == 4) && !p.Merged {
					f.misses++
				}
				if f.seen != nil {
					f.seen[n] |= 1 << id
				}
				f.applied[id]++
				if id < 3 && p.Merged {
					f.late++
				}
				p.Labels = append(p.Labels, catalog[id-1])
			}
			if p.Merged && f.failures == 0 && (f.profile == "lost" || f.profile == "timeout") {
				f.failures++
				if f.profile == "timeout" {
					f.Unlock()
					select {
					case <-r.Context().Done():
					case <-time.After(35 * time.Second):
					}
					f.Lock()
				}
				panic(http.ErrAbortHandler)
			}
		case "DELETE":
			id, _ := strconv.Atoi(parts[3])
			for i, l := range p.Labels {
				if l["id"] == id {
					p.Labels = append(p.Labels[:i], p.Labels[i+1:]...)
					break
				}
			}
		default:
			f.misses++
		}
		send(p.Labels)
	default:
		f.misses++
		http.Error(w, "unexpected route", 400)
	}
}

func TestQueueLoad(t *testing.T) {
	profile := os.Getenv("LOAD_PROFILE")
	if profile == "" {
		t.Skip("opt-in load test")
	}
	size := 2
	if profile == "dense" || profile == "busy" {
		size = 8
	}
	f := &loadForge{prs: make([]loadPR, 36*size), eligible: 22 * size, profile: profile, gate: "running", tip: "base", faults: map[int]bool{}}
	if os.Getenv("CHECK_TRANSITIONS") == "1" {
		f.seen = make(map[int]uint)
	}
	if profile == "default" {
		f.prs = f.prs[:6]
		f.eligible = 4
	}
	for i := range f.prs {
		p := &f.prs[i]
		p.Number, p.State, p.Base.Ref, p.Head.Sha = i+1, "open", "main", fmt.Sprint("h", i+1)
		p.Labels = []map[string]any{catalog[4]}
	}
	server := httptest.NewServer(f)
	defer server.Close()
	settings := forge.DefaultConfig()
	if profile != "default" && profile != "stock" {
		settings.RatePerSecond, settings.RateBurst = 100000, 20
	}
	if profile == "outage" || profile == "lost" || profile == "timeout" || profile == "extended" {
		settings.OutageInitial = 200 * time.Millisecond
	}
	if profile == "limited" || profile == "paced" || profile == "busy" {
		settings.RatePerSecond, settings.RateBurst = 200, 4
	}
	recovery := os.Getenv("LOAD_RECOVERY") == "1" && profile == "soak"
	if recovery {
		settings.RetryAttempts = 0
		settings.OutageInitial = 20*time.Millisecond
		settings.OutageMax = 80*time.Millisecond
	}
	mode := os.Getenv("POLICIES")
	fmt.Println("MODE", mode)
	if mode == "on" || mode == "controls" {
		var err error
		settings.Required, err = settings.Required.WithAlternatives("gate|quick:build")
		if err != nil {
			t.Fatal(err)
		}
	}
	c, err := forge.NewWithConfig(server.URL, "", settings)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Owner: "example", Repo: "project", Base: "main", StatusCtx: "queue", StagingBranch: "stage", Logger: slog.New(slog.DiscardHandler)}
	cfg.Checkpoint = &memoryCheckpointStore{}
	if mode == "on" || mode == "controls" {
		store, err := hold.Open(t.TempDir()+"/controls.db", 0)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		store.MaxTests, store.RetryBudget = 1, 3
		cfg.Policy.Holds = store
	}
	on := mode == "labels" || mode == "on"
	if on {
		cfg.QueueLabels = &QueueLabels{Queued: []string{"waiting"}, Testing: []string{"testing"}, Merged: []string{"done", "release"}}
	}
	if on && profile == "missing" {
		cfg.QueueLabels.Merged = append(cfg.QueueLabels.Merged, "missing")
	}
	if profile == "restart" {
		cfg.Checkpoint = &memoryCheckpointStore{}
		if on {
			cfg.QueueLabels = &QueueLabels{Merged: []string{"done", "release"}}
		}
	}
	cfg.MaxBatch = f.eligible / 2
	e := New(cfg, c, f)
	defer func() { e.StopLabels() }()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	tick := func() {
		if err := e.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var totalCore time.Duration
	run := func() {
		f.Lock()
		f.start = time.Now()
		f.Unlock()
		for range 2 {
			f.Lock()
			f.gate = "running"
			f.Unlock()
			tick()
			if profile == "paced" {
				time.Sleep(1200 * time.Millisecond)
			}
			tick()
			if profile == "paced" {
				time.Sleep(1200 * time.Millisecond)
			}
			if profile == "steady" {
				for range 4 {
					tick()
				}
			}
			f.Lock()
			f.gate = "success"
			interrupt := recovery && f.merged == 0
			throttle := interrupt && (f.offset/len(f.prs))%10 == 0
			f.failGate, f.throttleProbe = interrupt, throttle
			f.Unlock()
			if interrupt {
				tick()
				f.Lock()
				if f.failGate || f.merged != 0 { t.Errorf("gate outage missed or released a PR") }
				f.Unlock()
				time.Sleep(40*time.Millisecond)
				if throttle {
					tick()
					time.Sleep(120*time.Millisecond)
					tick()
					f.Lock()
					if f.throttleProbe || f.merged != 0 { t.Errorf("probe throttle missed or released a PR") }
					f.Unlock()
					time.Sleep(time.Second)
				}
			}
			tick()
		}
		core := time.Since(f.start)
		totalCore += core
		retries := 0
		beforeRestart := 0
		for on {
			q := e.labels
			q.mu.Lock()
			busy, failed := q.running, len(q.failed)
			q.mu.Unlock()
			if ctx.Err() != nil {
				t.Fatal(ctx.Err())
			}
			if busy {
				time.Sleep(time.Millisecond)
				continue
			}
			if failed == 0 || retries == 12 || profile == "missing" && retries == 1 || profile == "persistent" && retries == 3 {
				break
			}
			retries++
			if profile == "outage" || profile == "lost" || profile == "timeout" || profile == "extended" {
				time.Sleep(250 * time.Millisecond)
			}
			if profile == "throttled" {
				time.Sleep(time.Second)
			}
			if profile == "restart" {
				beforeRestart = failed
				e.StopLabels()
				e = New(cfg, c, f)
				defer e.StopLabels()
			}
			tick()
		}
		elapsed := time.Since(f.start)
		f.Lock()
		defer f.Unlock()
		wrong := 0
		for _, p := range f.prs {
			names := ""
			for _, l := range p.Labels {
				names += l["name"].(string) + " "
			}
			want := "other "
			if on && p.Merged {
				want += "done release "
			}
			if names != want {
				wrong++
			}
		}
		var u syscall.Rusage
		_ = syscall.Getrusage(syscall.RUSAGE_SELF, &u)
		if len(f.stage) != f.eligible || f.merged != f.eligible || f.misses != 0 {
			t.Fatalf("staged=%d merged=%d unexpected=%d", len(f.stage), f.merged, f.misses)
		}
		if profile == "soak" {
			if wrong > 0 || f.late > 0 || on && f.applied[3] != f.offset/len(f.prs)*f.eligible+f.eligible {
				t.Fatalf("wrong=%d late=%d delivered=%d", wrong, f.late, f.applied[3])
			}
			return
		}
		if f.seen != nil {
			missed := [5]int{}
			for n := len(f.prs) - f.eligible + 1; n <= len(f.prs); n++ {
				for id := 1; id <= 4; id++ {
					if (id != 1 || n > len(f.prs)-cfg.MaxBatch) && f.seen[n]&(1<<id) == 0 {
						missed[id]++
					}
				}
			}
			fmt.Println("COVERAGE", profile, missed, f.late)
		}
		fmt.Printf("ROUTES %s %t %v\n", profile, on, f.routes)
		fmt.Printf("DELIVERY %s %t %d %d %d %d %d %d\n", profile, on, f.applied[1], f.applied[2], f.applied[3], f.lookups, f.late, beforeRestart)
		fmt.Printf("SAMPLE %s %t %d %d %d %d %d %d %d %d %d %d %d %d %d %d\n",
			profile, on, core.Microseconds(), elapsed.Microseconds(), (u.Utime.Nano()+u.Stime.Nano())/1000, u.Maxrss, f.count, f.writes,
			f.stage[0], f.stage[len(f.stage)-1], f.first.Sub(f.start).Microseconds(), f.last.Sub(f.start).Microseconds(), f.failures, retries, wrong, f.merged)
		if on && (profile == "throttled" || profile == "outage") && f.failures != 1 {
			t.Fatal("did not exercise transient failure")
		}
		if profile == "restart" {
			if wrong != 0 {
				t.Fatalf("pending before restart %d, missing after restart %d", beforeRestart, wrong)
			}
			return
		}
		if on && (profile == "lost" || profile == "timeout") && (f.failures != 1 || f.applied[3] != f.eligible) {
			t.Fatal("missing or repeated write after lost response")
		}
		if on && profile == "extended" && f.failures != 3 {
			t.Fatal("did not exercise repeated downtime")
		}
		if profile == "persistent" {
			if on && wrong != f.eligible/4 {
				t.Fatalf("unexpected number of missing labels: %d", wrong)
			}
			return
		}
		if wrong > 0 || (on && profile == "fault" && f.failures == 0) {
			t.Fatal("label convergence check failed")
		}
	}
	if profile != "soak" {
		run()
		return
	}
	start := time.Now()
	var calls, cycles int
	var u syscall.Rusage
	var mem runtime.MemStats
	next := 0
	fixed := os.Getenv("FIXED_CYCLES") == "1"
	duration := 360
	if recovery { duration = 1200 }
	for !fixed && next <= duration || fixed && cycles < 1000 {
		run()
		cycles++
		if cycles%50 == 0 {
			e.StopLabels()
			e = New(cfg, c, f)
		}
		f.Lock()
		calls += f.count
		f.previous = append(f.previous[:0], f.prs...)
		f.offset += len(f.prs)
		clear(f.faults)
		f.count, f.merged, f.tip, f.stage = 0, 0, "base", nil
		for i := range f.prs {
			p := &f.prs[i]
			p.Number = f.offset+i+1
			p.Head.Sha = fmt.Sprint("h", p.Number)
			p.Merged, p.State, p.Labels = false, "open", []map[string]any{catalog[4]}
			p.MergeCommitSHA, p.MergeParentSHA = "", ""
		}
		f.Unlock()
		if !fixed && time.Since(start) >= time.Duration(next)*time.Second || fixed && cycles%250 == 0 {
			next += 120
			runtime.GC()
			runtime.ReadMemStats(&mem)
			_ = syscall.Getrusage(syscall.RUSAGE_SELF, &u)
			fmt.Println("EXPECTED", cycles*f.eligible/2, cycles*f.eligible)
			fmt.Println("INTERRUPTIONS", f.unavailable, f.throttled)
			fmt.Printf("COUNTS %v failures=%d writes=%d late=%d\n", f.applied, f.failures, f.writes, f.late)
			fmt.Printf("SOAK %t %d %d %d %d %d %d %d %d\n", on, totalCore.Milliseconds(), time.Since(start).Milliseconds(), cycles, calls, runtime.NumGoroutine(), mem.HeapAlloc, u.Maxrss, (u.Utime.Nano()+u.Stime.Nano())/1000000)
		}
	}
}
