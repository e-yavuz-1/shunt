package engine

import (
 "encoding/json"
 "fmt"
 "log/slog"
 "math/rand/v2"
 "strings"
 "testing"

 "github.com/rbtr/shunt/internal/forge"
)

func BenchmarkReadAttempt(b *testing.B) {
 e:=traceEngine(newMock(-1),256)
 jobs:=map[string]string{}
 for j:=0;j<32;j++ { jobs[fmt.Sprintf("job-%d",j)]="success" }
 for i:=0;i<256;i++ {
  a:=Attempt{ID:fmt.Sprintf("attempt-%08d",i), StagingSHA:strings.Repeat("a",40), Decision:"merged",Gate:"success"}
  for j:=0;j<10;j++ {a.Members=append(a.Members,TraceMember{PR:j+1,SHA:strings.Repeat("b",40)})}
  a.Runs=[]forge.RunEvidence{{ID:int64(i+1),Jobs:jobs}}
  e.history.Attempts=append(e.history.Attempts,a)
 }
 e.history.dirty=true
 e.publishReport()
 key:=e.metricLabels()
 data:=e.history.encode()
 b.Run("full-decode",func(b *testing.B){
  for b.Loop(){
   var j journal
   if err:=json.Unmarshal(data,&j);err!=nil||j.find("attempt-00000042")==nil{b.Fatal(err)}
  }
 })
 b.Run("report",func(b *testing.B){
  for b.Loop(){
   p,err:=e.cfg.Reports.History(b.Context(),key,HistoryFilter{Attempt:"attempt-00000042"})
   if err!=nil||len(p.Attempts)!=1||p.Attempts[0].ID!="attempt-00000042"{b.Fatal(err)}
  }
 })
}

// Vary the fault boundary while keeping the sequence reproducible.
func TestExtendedReleaseFaultSequence(t *testing.T) {
	rng := rand.New(rand.NewPCG(171, 421))
	for trial := range 10000 {
		m := newMock(-1, 1, 2)
		store := &retryCheckpoint{}
		cfg := traceEngine(m, 4).cfg
		cfg.Logger = slog.New(slog.DiscardHandler)
		cfg.Checkpoint, cfg.Policy.VerifyMergeTrees = store, true
		st := &treeStager{mock: m}
		if trial%2 == 0 {
			st.mode = "different"
		}
		f := lostResponse{m}
		e := New(cfg, f, st)
		drive(e, 1)
		for tick := range 20 {
			if tick < 10 {
				switch rng.IntN(5) {
				case 0:
					m.runStatusErr = forge.ErrUnavailable
				case 1:
					m.getPRErrors[1+rng.IntN(2)]++
				case 2:
					store.fail = true
				case 3:
					e = New(cfg, f, st)
				}
			}
			drive(e, 1)
			m.runStatusErr, store.fail = nil, false
			if tick >= 10 || rng.IntN(2) == 0 {
				m.advanceNative()
			}
		}
		mismatch := strings.Contains(e.treeHold, "merge_tree_mismatch")
		if len(m.staged) != 1 || mismatch != (trial%2 == 0) || len(m.merged) != 1+trial%2 || m.merged[0] != 1 {
			t.Fatalf("trial %d: hold=%q stages=%v merged=%v", trial, e.treeHold, m.staged, m.merged)
		}
	}
}
