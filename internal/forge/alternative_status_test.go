package forge

import "testing"

func TestAlternativeTerminalStatus(t *testing.T) {
	gate, err := ParseGate("", "", "full|quick")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ full, quick, want string }{
		{"failure", "cancelled", "cancelled"},
		{"error", "failure", "error"},
		{"cancelled", "error", "error"},
		{"failure", "failure", "failure"},
		{"error", "success", "success"},
		{"success", "cancelled", "success"},
		{"running", "cancelled", ""},
		{"error", "skipped", ""},
	} {
		c := newRunStatusDualEndpointClient(t, runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
			{ID: 1, CommitSHA: "sha", PrettyRef: "stage", IndexInRepo: 1, WorkflowID: "full", Status: tc.full, Event: "push"},
			{ID: 2, CommitSHA: "sha", PrettyRef: "stage", IndexInRepo: 2, WorkflowID: "quick", Status: tc.quick, Event: "push"},
		}}, tasksResponse{})
		c.cfg.Gate = gate
		if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil || got != tc.want {
			t.Errorf("full=%s quick=%s: got %q err=%v, want %q", tc.full, tc.quick, got, err, tc.want)
		}
	}
}
