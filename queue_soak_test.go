package engine

import (
 "errors"
 "testing"
 "time"
)

func TestJournalSoak(t *testing.T) {
 m := newMock(-1)
 e, _, _ := holdEngine(t, 0, m)
 e.cfg.Checkpoint = &memoryCheckpointStore{}
 e.cfg.Reports = &Reports{TraceAttempts:32}
 start := time.Now()
 ticks := 0
 for b := 0; b < 500; b++ {
  for i:=1;i<=10;i++ { m.addPR(10*b+i) }
  m.listErr = errors.New("temporary outage")
  if err:=e.Reconcile(t.Context()); err==nil || len(m.staged)!=b { t.Fatalf("outage batch %d: %v", b,err) }
  m.listErr=nil
  for i:=0;i<20;i++ {
   if err:=e.Reconcile(t.Context()); err!=nil { t.Fatal(b,i,err) }
   ticks++
   for _,tr:=range e.Transitions(){ if tr.Kind=="landed" {e.AckTransitions([]string{tr.EventID})} }
   m.advanceNative()
   if i==1 {e=New(e.cfg,m,m)}
  }
  if len(m.staged)!=b+1 || len(m.merged)!=(b+1)*10 || len(e.history.Attempts)!=min(b+1,32) { t.Fatalf("batch %d stages %d merged %d history %d",b,len(m.staged),len(m.merged),len(e.history.Attempts)) }
  for i:=10*b;i<10*b+10;i++ { if m.merged[i]!=i+1 { t.Fatalf("order at %d", i) }; delete(m.prs,i+1) }
  if e.history.Attempts[len(e.history.Attempts)-1].Decision!="merged" {t.Fatalf("history at %d", b)}
 }
 t.Logf("soak ticks=%d stages=%d outages=500 restarts=500 landed=%d retained=%d elapsed=%s",ticks,len(m.staged),len(m.merged),len(e.history.Attempts),time.Since(start))
}
