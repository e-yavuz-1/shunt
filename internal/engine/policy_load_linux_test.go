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
	"github.com/rbtr/shunt/internal/hold"
	"github.com/rbtr/shunt/internal/gitops"
)

type loadPR struct {
	forge.PullRequest
	Labels []map[string]any `json:"labels"`
}

type loadForge struct {
	sync.Mutex
	firstCalls, secondCalls int
	seen [5]map[int]bool
	routes map[string]int
	end int
	cancels int
	offset int
	prs                        []loadPR
	eligible, count, writes    int
	misses, failures, merged   int
	tip, gate, branch, profile string
	faults                     map[int]bool
	start, first, last         time.Time
	stage                      []int64
	applied                    [5]int
	late, lookups              int
}

var catalog = []map[string]any{
	{"id": 1, "name": "waiting"}, {"id": 2, "name": "testing"},
	{"id": 3, "name": "done"}, {"id": 4, "name": "release"},
	{"id": 5, "name": "other"},
}

func (f *loadForge) BuildStaging(_ context.Context, _, _, branch string, refs []gitops.MergedRef) (string, int, error) {
	f.Lock()
	defer f.Unlock()
	if len(f.stage)>0 { f.secondCalls=f.count }
	f.branch = branch
	f.end = refs[len(refs)-1].PR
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
	if r.URL.Path == "/api/healthz" {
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
	case f.profile == "retry" && path == "pulls" && f.failures == 0:
		f.failures++
		w.WriteHeader(503)
	case path == "pulls":
		open := []loadPR{}
		for _, p := range f.prs {
			if !p.Merged {
				open = append(open, p)
			}
		}
		send(open[min(len(open), (page-1)*50):min(len(open), page*50)])
	case parts[0] == "pulls":
		send(f.prs[n-1])
	case strings.HasSuffix(path, "/timeline"):
		if page == 1 && n > len(f.prs)-f.eligible {
			fmt.Fprintf(w, `[{"id":1,"type":"pull_push","body":"{\"commit_ids\":[\"h%d\"]}"},{"id":2,"type":"pull_scheduled_merge"}]`,n)
		} else {
			fmt.Fprint(w, "[]")
		}
	case path == "branch_protections", parts[0] == "commits", strings.HasSuffix(path, "/comments"):
		fmt.Fprint(w, "[]")
	case parts[0] == "branches":
		send(map[string]any{"commit": map[string]string{"id": f.tip}})
	case path == "actions/runs":
		if page > 1 {fmt.Fprint(w, `{"workflow_runs":[],"total_count":1}`); return}
		fmt.Fprintf(w, `{"total_count":1,"workflow_runs":[{"id":1,"commit_sha":"staged","prettyref":%q,"index_in_repo":1,"workflow_id":"gate","status":%q,"html_url":"run","event":"push","trigger_event":"push","trigger_user":{"login":"bot"}}]}`, f.branch, f.gate)
	case path == "actions/runs/1/jobs":
		fmt.Fprint(w, `[{"run_id":1,"attempt":1,"name":"build","status":"success"}]`)
	case path == "actions/runs/1/cancel":
		f.cancels++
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
			f.firstCalls=f.count
		}
	case strings.HasPrefix(path, "git/commits/m"):
		id, _ := strconv.Atoi(strings.TrimPrefix(parts[2], "m"))
		fmt.Fprintf(w,`{"sha":%q,"commit":{"tree":{"sha":"t%d"}},"parents":[{"sha":%q}]}`,parts[2],id,f.prs[id-1].MergeParentSHA)
	case strings.HasPrefix(path,"git/commits/s"):
		id:=f.end
		if parts[2]!="staged"{id,_=strconv.Atoi(parts[2][1:])}
		fmt.Fprintf(w,`{"sha":%q,"commit":{"tree":{"sha":"t%d"}},"parents":[{"sha":"s%d"},{"sha":"h%d"}]}`,parts[2],id,id-1,id)
	case path == "labels" && page>1:
		fmt.Fprint(w,"[]")
	case path == "labels":
		f.lookups++
		send(catalog)
	case strings.HasPrefix(path, "issues/") && parts[2] == "labels":
		p := &f.prs[n-1]
		f.writes++
		switch r.Method {
		case "POST":
			var body struct{ Labels []int }
			_ = json.NewDecoder(r.Body).Decode(&body)
			for _, id := range body.Labels {
				if (id == 3 || id == 4) && !p.Merged {
					f.misses++
				}
				if f.seen[id]==nil { f.seen[id]=map[int]bool{} }
				f.seen[id][n]=true
				f.applied[id]++
				if id < 3 && p.Merged {
					f.late++
				}
				p.Labels = append(p.Labels, catalog[id-1])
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
	if profile == "idle" { f.prs=[]loadPR{};f.eligible=0 }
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
	mode:=os.Getenv("POLICIES")
	has:=func(feature string)bool{return mode=="all"||mode==feature}
	settings.StrictPagination=has("pages")
	settings.RequireScheduleHead=has("schedule")
	if has("checks"){ settings.Required,_=forge.ParseRequiredChecks("gate","gate:build") }
	c, err := forge.NewWithConfig(server.URL, "", settings)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Owner: "example", Repo: "project", Base: "main", StatusCtx: "queue", StagingBranch: "stage", Logger: slog.New(slog.DiscardHandler)}
	cfg.BotUser="bot"
	cfg.Policy=Policy{RejectBouncedHeads:has("reject"),ExternalMerger:has("external"),VerifyMergeTrees:has("trees")}
	if has("cancel"){cfg.Policy.StaleWorkflows="gate"}
	if mode=="holds" || mode=="both" {
		store, err := hold.Open(t.TempDir()+"/holds.db", 3)
		if err != nil { t.Fatal(err) }
		defer store.Close()
		store.ResetOnSuccess = true
		cfg.Policy.Holds = store
	}
	on := mode=="labels" || mode=="both"
	if on {
		cfg.QueueLabels = &QueueLabels{Queued: []string{"waiting"}, Testing: []string{"testing"}, Merged: []string{"done", "release"}}
	}
	cfg.MaxBatch=f.eligible/2
	e:=New(cfg,c,f)
	defer e.StopLabels()
	tick:=func(){if err:=e.Reconcile(t.Context());err!=nil{t.Fatal(err)}}
	var before,after runtime.MemStats
	runtime.ReadMemStats(&before)
	var start,end syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF,&start)
	f.start=time.Now()
	switch profile {
	case "idle":
		for range 100 {tick()}
	case "stale":
		tick()
		f.prs[len(f.prs)-1-f.eligible/2].Head.Sha="replacement"
		tick()
	default:
		for range 2 {
			f.Lock();f.gate="running";f.Unlock()
			tick();tick()
			f.Lock();f.gate="success";f.Unlock()
			tick()
		}
	}
	core:=time.Since(f.start)
	if on{waitForScan(t,e.labels)}
	elapsed:=time.Since(f.start)
	_ = syscall.Getrusage(syscall.RUSAGE_SELF,&end)
	runtime.ReadMemStats(&after)
	f.Lock()
	defer f.Unlock()
	first,last:=int64(0),int64(0)
	if f.merged>0{first=f.first.Sub(f.start).Microseconds();last=f.last.Sub(f.start).Microseconds()}
	cpu:=(end.Utime.Nano()+end.Stime.Nano()-start.Utime.Nano()-start.Stime.Nano())/1000
	fmt.Println("LOAD",profile,mode,core.Microseconds(),elapsed.Microseconds(),cpu,end.Maxrss,after.TotalAlloc-before.TotalAlloc,after.Mallocs-before.Mallocs,f.count,first,last,f.merged,f.cancels,f.failures,f.writes,f.misses,f.stage[len(f.stage)/2],f.applied[1],f.applied[2],f.applied[3],f.late)
	fmt.Println("COUNTS",profile,mode,f.routes)
	fmt.Println("BUDGET",profile,mode,f.firstCalls,f.secondCalls)
	if on && (profile=="limited" || profile=="busy") {
		for i:=len(f.prs)-f.eligible+1;i<=len(f.prs);i++{
			if !f.seen[2][i] || !f.seen[3][i] || f.seen[1][i] != (i>len(f.prs)-f.eligible/2) { t.Errorf("missing transition on PR %d",i) }
		}
		if profile=="limited" && (f.firstCalls>148 || f.secondCalls>585) {t.Errorf("request budget exceeded at first release or next staging: %d, %d",f.firstCalls,f.secondCalls)}
	}
	if on && profile=="limited" && (f.applied[1]!=f.eligible/2 || f.applied[2]!=f.eligible || f.late!=0) {
		t.Errorf("queued=%d/%d testing=%d/%d late=%d",f.applied[1],f.eligible/2,f.applied[2],f.eligible,f.late)
	}
	if profile=="stale"{
		if f.merged!=0||has("cancel")!=(f.cancels==1){t.Fatal("stale outcome")}
	} else if len(f.stage)!=f.eligible||f.merged!=f.eligible||f.misses!=0 || on && f.applied[3]!=f.eligible{t.Fatalf("stage %d delivered %d",len(f.stage),f.applied[3])}
}
