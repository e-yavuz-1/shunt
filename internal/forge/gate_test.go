package forge

import (
	"context"
	"encoding/json"
	"testing"
)

func TestGiteaGateEvidence(t *testing.T) {
	const identity = `"id":7,"path":".gitea/workflows/check.yml","run_number":3,"head_branch":"stage","head_sha":"tip"`
	for _, tc := range []struct {
		fields string
		want   string
	}{
		{`"event":"push","status":"completed","conclusion":"success"`, "success"},
		{`"event":"push","status":"completed","conclusion":"failure"`, "failure"},
		{`"event":"push","status":"completed","conclusion":"skipped"`, ""},
		{`"event":"push","status":"completed"`, ""},
		{`"event":"push","status":"in_progress","conclusion":"success"`, "running"},
		{`"event":"workflow_dispatch","status":"completed","conclusion":"success"`, ""},
	} {
		var run workflowRun
		if err := json.Unmarshal([]byte("{"+identity+","+tc.fields+"}"), &run); err != nil {
			t.Fatal(err)
		}
		if got := aggregateMatchingRuns([]workflowRun{run}, "tip", "stage"); got != tc.want || run.WorkflowID != "check.yml" {
			t.Errorf("%s: got %q for %q, want %q", tc.fields, got, run.WorkflowID, tc.want)
		}
	}
	for _, extra := range []string{"", `,"event":"push","commit_sha":"other"`} {
		var run workflowRun
		if json.Unmarshal([]byte("{"+identity+extra+"}"), &run) == nil {
			t.Errorf("accepted ambiguous run: %s", extra)
		}
	}
}

func TestGateUsesLatestPush(t *testing.T) {
	const run = `"path":".gitea/workflows/check.yml","head_branch":"stage","head_sha":"tip","status":"completed"`
	var runs []workflowRun
	if err := json.Unmarshal([]byte(`[
		{`+run+`,"id":1,"event":"push","run_number":1,"conclusion":"success"},
		{`+run+`,"id":2,"event":"push","run_number":2,"run_attempt":2,"conclusion":"failure"},
		{`+run+`,"id":2,"event":"push","run_number":2,"run_attempt":1,"conclusion":"success"},
		{`+run+`,"id":3,"event":"schedule","run_number":3,"conclusion":"success"}
	]`), &runs); err != nil {
		t.Fatal(err)
	}
	const want = "failure"
	for range 2 {
		if got := aggregateMatchingRuns(runs, "tip", "stage"); got != want {
			t.Errorf("gate = %q, want %q", got, want)
		}
		runs[1], runs[2] = runs[2], runs[1]
	}
	if aggregateMatchingRuns(runs, "old", "stage") != "" || aggregateMatchingRuns(runs, "tip", "other") != "" {
		t.Error("unrelated run matched")
	}
}

func TestSkippedGateDoesNotPass(t *testing.T) {
	run := workflowRun{CommitSHA: "tip", PrettyRef: "stage", WorkflowID: "ci.yml", IndexInRepo: 1, Status: "skipped"}
	if got := aggregateMatchingRuns([]workflowRun{run}, "tip", "stage"); got != "" {
		t.Errorf("skipped workflow = %q, want no verdict", got)
	}
	task := workflowTask{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci.yml", RunNumber: 1, Status: "skipped"}
	c := newRunStatusTestClient(t, tasksResponse{WorkflowRuns: []workflowTask{task}})
	if got, err := c.RunStatus(context.Background(), "o", "r", "tip", "stage"); err != nil || got != "" {
		t.Errorf("skipped tasks = %q, %v, want no verdict", got, err)
	}
}
