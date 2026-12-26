package mq

import (
	"context"
	"encoding/json"
	"testing"
)

type statusClient struct {
	ForgeClient
	status CommitStatus
}

func (c statusClient) LatestCommitStatus(context.Context, string, string, string, string) (CommitStatus, bool, error) {
	return c.status, true, nil
}

func (c statusClient) CommitStatuses(context.Context, string, string, string) ([]CommitStatus, error) {
	return []CommitStatus{c.status}, nil
}

func TestAdapterKeepsReleaseIdentity(t *testing.T) {
	const target = "https://example.org/o/r/commit/stage"
	var c statusClient
	if err := json.Unmarshal([]byte(`{"status":"success","target_url":"`+target+`"}`), &c.status); err != nil {
		t.Fatal(err)
	}
	a := adapter{fc: c}
	got, found, err := a.LatestCommitStatus(t.Context(), "o", "r", "head", "queue")
	if err != nil || !found || got.TargetURL != target {
		t.Errorf("latest release target = %q, found=%v, err=%v", got.TargetURL, found, err)
	}
	list, err := a.CommitStatuses(t.Context(), "o", "r", "head")
	if err != nil || len(list) != 1 || list[0].TargetURL != target {
		t.Fatalf("release history = %v, err=%v", list, err)
	}
}
