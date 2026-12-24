package forge

import (
	"cmp"
	"context"
	"fmt"
	"slices"
)

// RunEvidence identifies the execution observed by one gate poll.
// A missing attempt number means the forge did not supply one.
type RunEvidence struct {
	Incomplete bool              `json:"incomplete,omitempty"`
	Workflow   string            `json:"workflow,omitempty"`
	Jobs       map[string]string `json:"jobs,omitempty"`

	ID      int64  `json:"id"`
	Attempt int    `json:"attempt,omitempty"`
	Index   int    `json:"index,omitempty"`
	URL     string `json:"url,omitempty"`
	Status  string `json:"status"`
}

type evidenceKey struct{}

type evidenceTarget struct {
	runs *[]RunEvidence
	root string
}

// WithRunEvidence captures the latest matched runs without another forge read.
// Use a separate destination for each RunStatus call.
func WithRunEvidence(ctx context.Context, runs *[]RunEvidence, root string) context.Context {
	return context.WithValue(ctx, evidenceKey{}, evidenceTarget{runs, root})
}

func collectEvidence(ctx context.Context, runs map[string]workflowRun) {
	if dst, ok := ctx.Value(evidenceKey{}).(evidenceTarget); ok && dst.runs != nil {
		observed := make([]RunEvidence, 0, len(runs))
		for _, run := range runs {
			if run.ID <= 0 {
				continue
			}
			status := run.Status
			switch status {
			case "waiting", "queued", "running", "success", "failure", "error", "cancelled", "skipped":
			default:
				status = "unknown"
			}
			v := RunEvidence{ID: run.ID, Attempt: max(0, run.Attempt), Status: status}
			if len(run.WorkflowID) <= 256 {
				v.Workflow = run.WorkflowID
			} else {
				v.Incomplete = true
			}
			if dst.root != "" && run.IndexInRepo > 0 && run.HTMLURL == fmt.Sprintf("%s/actions/runs/%d", dst.root, run.IndexInRepo) {
				v.Index = run.IndexInRepo
			}
			observed = append(observed, v)
		}
		slices.SortFunc(observed, func(a, b RunEvidence) int { return cmp.Compare(a.ID, b.ID) })
		*dst.runs = observed
	}
}

type gateJob struct {
	RunID   int64 `json:"run_id"`
	Attempt int   `json:"attempt"`
	Name    string
	Status  string
}

func currentJobs(ctx context.Context, run workflowRun, jobs []gateJob) map[string]string {
	var evidence *RunEvidence
	if dst, ok := ctx.Value(evidenceKey{}).(evidenceTarget); ok && dst.runs != nil {
		for i := range *dst.runs {
			if (*dst.runs)[i].ID == run.ID {
				evidence = &(*dst.runs)[i]
				break
			}
		}
	}
	// Some servers expose the attempt only on the complete jobs array.
	attempt := run.Attempt
	for _, job := range jobs {
		if job.RunID != run.ID || job.Attempt < 1 || run.Attempt > 0 && job.Attempt > run.Attempt {
			if evidence != nil {
				evidence.Incomplete = true
			}
			return nil
		}
		attempt = max(attempt, job.Attempt)
	}
	statuses := make(map[string]string)
	for _, job := range jobs {
		if job.Attempt == attempt {
			status := job.Status
			switch status {
			case "success", "failure", "cancelled", "skipped", "error", "running", "waiting", "queued":
			default:
				status = "unknown"
			}
			if _, duplicate := statuses[job.Name]; duplicate {
				status = "ambiguous"
			}
			statuses[job.Name] = status
		}
	}
	if evidence != nil {
		evidence.Attempt = attempt
		evidence.Incomplete = evidence.Incomplete || len(statuses) > 64
		for name := range statuses {
			if len(name) > 256 {
				evidence.Incomplete = true
				break
			}
		}
		if !evidence.Incomplete {
			evidence.Jobs = statuses
		}
	}
	return statuses
}
