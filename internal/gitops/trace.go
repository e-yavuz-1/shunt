package gitops

import (
	"context"
	"fmt"
)

// Trace describes a single staging call. BaseSHA and TreeSHA are optional
// observations, never inputs to merge or release decisions.
type Trace struct {
	Batch   string
	Number  int
	Split   int
	Compact bool
	BaseSHA string
	TreeSHA string
}

type traceKey struct{}

func WithTrace(ctx context.Context, t *Trace) context.Context {
	return context.WithValue(ctx, traceKey{}, t)
}

// Keep only generated identifiers in the subject. P numbers avoid creating
// issue references for every member of a large queue.
func (t Trace) subject(refs []MergedRef) string {
	if t.Batch == "" || len(refs) == 0 {
		return ""
	}
	for _, c := range t.Batch {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9') {
			return ""
		}
	}
	title := fmt.Sprintf("MQ-%.10s %d PR", t.Batch, len(refs))
	if len(refs) != 1 {
		title += "s"
	}
	if t.Split == 1 || t.Split == 2 {
		title += fmt.Sprintf(" split %d/2", t.Split)
	}
	if t.Number > 1 {
		title += fmt.Sprintf(" attempt %d", t.Number)
	}
	preview := title
	for i, ref := range refs[:min(3, len(refs))] {
		preview += fmt.Sprintf(" P%d", ref.PR)
		candidate := preview
		if more := len(refs) - i - 1; more > 0 {
			candidate += fmt.Sprintf(" +%d", more)
		}
		if len(candidate) > 72 {
			break
		}
		title = candidate
	}
	return title
}
