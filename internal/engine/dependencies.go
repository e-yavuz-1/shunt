package engine

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/rbtr/shunt/internal/forge"
)

// A prerequisite must already be merged on this base. Sharing a staging
// attempt is insufficient because a split may change the merge order.
func dependencyBlocker(ctx context.Context, fc ForgeAPI, owner, repo string, root forge.PullRequest) (string, error) {
	if root.Body == "" {
		return "", nil
	}
	seen := map[int]bool{}
	checked := map[int]bool{}
	wait := ""
	var visit func(forge.PullRequest) (string, error)
	visit = func(pr forge.PullRequest) (string, error) {
		seen[pr.Number] = true
		defer delete(seen, pr.Number)
		for line := range strings.SplitSeq(pr.Body, "\n") {
			value, ok := strings.CutPrefix(strings.TrimSpace(line), "Depends-On:")
			if !ok {
				continue
			}
			for raw := range strings.SplitSeq(value, ",") {
				ref, ok := strings.CutPrefix(strings.TrimSpace(raw), "#")
				n, err := strconv.Atoi(ref)
				if !ok || err != nil || n < 1 || strconv.Itoa(n) != ref {
					return "invalid dependency declaration", nil
				}
				if seen[n] {
					return fmt.Sprintf("dependency cycle at #%d", n), nil
				}
				if checked[n] {
					continue
				}
				if len(seen) >= 32 || len(checked) >= 128 {
					return "dependency depth exceeded", nil
				}
				checked[n] = true
				next, err := fc.GetPR(ctx, owner, repo, n)
				if errors.Is(err, forge.ErrNotFound) {
					return fmt.Sprintf("missing dependency #%d", n), nil
				}
				if err != nil {
					return "", err
				}
				if next.Number != n || next.Base.Ref != root.Base.Ref || !next.Merged && next.State != "open" {
					return fmt.Sprintf("unavailable dependency #%d", n), nil
				}
				if !next.Merged {
					if why, err := visit(next); err != nil || why != "" {
						return why, err
					}
					wait = fmt.Sprintf("waiting for dependency #%d", n)
				}
			}
		}
		return "", nil
	}
	if why, err := visit(root); err != nil || why != "" {
		return why, err
	}
	return wait, nil
}
