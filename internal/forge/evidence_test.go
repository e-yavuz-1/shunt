package forge

import (
	"encoding/json"
	"slices"
	"testing"
)

func TestTraceRunEvidence(t *testing.T) {
	gate, err := ParseGate("build", "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range []*Gate{nil, gate} {
		c := newRunStatusDualEndpointClient(t, runsResponse{TotalCount: 4, WorkflowRuns: []workflowRun{
			{ID: 5, Attempt: 2, HTMLURL: "https://forge.example.org/o/r/actions/runs/9", IndexInRepo: 9, Event: "push", CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "build", Status: "success"},
			{ID: 4, IndexInRepo: 4, Event: "push", CommitSHA: "sha", PrettyRef: "other", WorkflowID: "build", Status: "failure"},
			{ID: 3, IndexInRepo: 3, Event: "push", CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "build", Status: "failure"},
			{ID: 2, IndexInRepo: 2, Event: "push", CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "docs", Status: "skipped"},
		}}, tasksResponse{})
		c.cfg.Gate = g
		var got []RunEvidence
		ctx := WithRunEvidence(t.Context(), &got, "https://forge.example.org/o/r")
		status, err := c.RunStatus(ctx, "o", "r", "sha", "stage")
		want := []RunEvidence{{ID: 2, Status: "skipped"}, {ID: 5, Attempt: 2, Index: 9, Status: "success"}}
		if err != nil || status != "success" || !slices.Equal(got, want) {
			t.Fatalf("status %q, evidence %v, error %v", status, got, err)
		}
	}
}

func TestTraceEvidenceLimits(t *testing.T) {
	var got []RunEvidence
	measureRuns(WithRunEvidence(t.Context(), &got, "https://forge.example.org/o/r"), map[string]workflowRun{
		"a": {ID: 7, IndexInRepo: 9, HTMLURL: "https://other.example.org/o/r/actions/runs/9", Status: "@someone"},
		"b": {Status: "success"},
	})
	if !slices.Equal(got, []RunEvidence{{ID: 7, Status: "unknown"}}) {
		t.Fatalf("unexpected evidence %v", got)
	}
	var pr PullRequest
	if err := json.Unmarshal([]byte(`{"merge_commit_sha":"merged"}`), &pr); err != nil || pr.MergeCommitSHA != "merged" {
		t.Fatalf("missing merge revision %q, %v", pr.MergeCommitSHA, err)
	}
}
