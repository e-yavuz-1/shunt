package engine

import (
	"context"
	"errors"

	"github.com/rbtr/shunt/internal/gitops"
)

type branchReader interface {
	BranchSHA(context.Context, string, string, string) (string, error)
}

// The built-in stager captures the local checkout, without a forge read.
// A custom stager paired with a revision-aware forge gets a pre-build pin.
func (e *Engine) stageContext(ctx context.Context, base *string) (context.Context, error) {
	reader, ok := e.fc.(branchReader)
	if !ok {
		return ctx, nil
	}
	if _, builtin := e.st.(*gitops.Stager); builtin {
		return gitops.WithBaseSHA(ctx, base), nil
	}
	sha, err := reader.BranchSHA(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
	if err != nil {
		return ctx, err
	}
	if sha == "" {
		return ctx, errors.New("missing staging base")
	}
	*base = sha
	return ctx, nil
}

func (e *Engine) baseMatches(ctx context.Context, a *activeBatch) (bool, error) {
	reader, ok := e.fc.(branchReader)
	if !ok {
		return true, nil
	}
	tip, err := reader.BranchSHA(ctx, e.cfg.Owner, e.cfg.Repo, e.cfg.Base)
	if err != nil || tip == "" || a.testedBase == "" {
		return false, err
	}
	if !a.partial {
		return tip == a.testedBase, nil
	}
	// The expected merge must be the only advance. A missing merge SHA,
	// intervening commit or multi-commit rebase requires a new suffix test.
	commits, ok := e.fc.(interface {
		FirstParent(context.Context, string, string, string) (string, error)
	})
	if !ok || tip != a.mergedTip {
		return false, nil
	}
	parent, err := commits.FirstParent(ctx, e.cfg.Owner, e.cfg.Repo, tip)
	return parent == a.testedBase, err
}
