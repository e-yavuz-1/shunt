package mq

import (
	"context"
	"testing"
)

type releaseClient struct{ ForgeClient }

func (releaseClient) LatestCommitStatus(context.Context, string, string, string, string) (CommitStatus, bool, error) {
	return CommitStatus{Status: "success"}, true, nil
}

func (c releaseClient) LatestCommitStatusWithTarget(ctx context.Context, owner, repo, sha, name string) (CommitStatus, string, bool, error) {
	status, ok, err := c.LatestCommitStatus(ctx, owner, repo, sha, name)
	return status, "https://example.org/o/r/commit/stage", ok, err
}

func TestAdapterKeepsReleaseIdentity(t *testing.T) {
	client := releaseClient{}
	for _, tc := range []struct {
		client ForgeClient
		target string
	}{
		{client, "https://example.org/o/r/commit/stage"},
		{struct{ ForgeClient }{client}, ""},
	} {
		a := adapter{fc: tc.client}
		got, found, err := a.LatestCommitStatus(t.Context(), "o", "r", "head", "queue")
		if err != nil || !found || got.Status != "success" || got.TargetURL != tc.target || a.HasStatusTarget() != (tc.target != "") {
			t.Fatalf("release status = %+v, found=%v, err=%v", got, found, err)
		}
	}
}
