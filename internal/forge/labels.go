package forge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

type label struct {
	ID        int64  `json:"id"`
	Name      string `json:"name"`
	Exclusive bool   `json:"exclusive"`
}

// LabelClient shares the process rate limit but keeps label failures out of
// the merge client's outage circuit.
func (c *Client) LabelClient() *Client {
	client := newClient(c.instanceBase, c.token, c.cfg)
	client.background = true
	return client
}

type labelCatalog struct {
	repo    string
	expires time.Time
	labels  map[string]label
}

func (c *Client) repoLabels(ctx context.Context, repo string) (map[string]label, error) {
	if cached := c.catalog.Load(); cached != nil && cached.repo == repo && time.Now().Before(cached.expires) {
		return cached.labels, nil
	}
	labels := make(map[string]label)
	for page := 1; ; page++ {
		var batch []label
		path := fmt.Sprintf("%s/labels?page=%d&limit=%d", repo, page, issuePageLimit)
		if err := c.do(ctx, http.MethodGet, path, nil, &batch); err != nil {
			return nil, err
		}
		for _, l := range batch {
			labels[l.Name] = l
		}
		if len(batch) < issuePageLimit {
			if c.background {
				c.catalog.Store(&labelCatalog{repo, time.Now().Add(30 * time.Second), labels})
			}
			return labels, nil
		}
	}
}

func conflicts(l label, others []label) bool {
	scope, _, scoped := strings.Cut(l.Name, "/")
	return scoped && slices.ContainsFunc(others, func(other label) bool {
		return other.ID != l.ID && (l.Exclusive || other.Exclusive) && strings.HasPrefix(other.Name, scope+"/")
	})
}

type LabelPR struct {
	PullRequest
	Labels []label `json:"labels"`
}

func (c *Client) OpenLabelPRs(ctx context.Context, owner, repo string) ([]LabelPR, error) {
	return openPRs[LabelPR](ctx, c, owner, repo)
}

func (pr LabelPR) NeedsLabels(managed, want []string) bool {
	for _, l := range pr.Labels {
		if slices.Contains(managed, l.Name) && !slices.Contains(want, l.Name) {
			return true
		}
	}
	for _, name := range want {
		if !slices.ContainsFunc(pr.Labels, func(l label) bool { return l.Name == name }) {
			return true
		}
	}
	return false
}

// SyncPRLabels only changes individual issue associations. Never replace the
// full set: another user may have edited it since the read.
func (c *Client) SyncPRLabels(ctx context.Context, owner, repo, base string, num int, sha string, merged bool, managed, want []string) error {
	root := "/repos/" + repoPath(owner, repo)
	// Resolve names before reading the PR so a slow catalog lookup cannot
	// invalidate the state or exclusive labels used for the write.
	var available map[string]label
	if len(want) > 0 {
		var err error
		available, err = c.repoLabels(ctx, root)
		if err != nil {
			return err
		}
	}
	var pr LabelPR
	if err := c.do(ctx, http.MethodGet, fmt.Sprintf("%s/pulls/%d", root, num), nil, &pr); err != nil {
		return err
	}
	if pr.Base.Ref != base {
		return nil
	}
	if merged && (!pr.Merged || sha == "" || pr.Head.Sha != sha) {
		return errors.New("merge not confirmed for label update")
	}
	if !merged && ((sha != "" && pr.Head.Sha != sha) || (len(want) > 0 && (pr.Merged || pr.State != "open"))) {
		return nil
	}
	path := fmt.Sprintf("%s/issues/%d/labels", root, num)
	var keep []label
	var firstErr error
	for _, l := range pr.Labels {
		if slices.Contains(managed, l.Name) && !slices.Contains(want, l.Name) {
			err := c.do(ctx, http.MethodDelete, fmt.Sprintf("%s/%d", path, l.ID), nil, nil)
			if err == nil {
				continue
			}
			firstErr = err
		}
		keep = append(keep, l)
	}
	var add []int64
	for _, name := range want {
		if slices.ContainsFunc(keep, func(l label) bool { return l.Name == name }) {
			continue
		}
		l, ok := available[name]
		if !ok {
			c.catalog.Store(nil)
		}
		if !ok || conflicts(l, keep) {
			firstErr = errors.New("label missing or exclusive scope occupied")
			continue
		}
		add = append(add, l.ID)
		keep = append(keep, l)
	}
	if len(add) > 0 {
		if err := c.do(ctx, http.MethodPost, path, map[string][]int64{"labels": add}, nil); err != nil {
			c.catalog.Store(nil)
			return err
		}
	}
	return firstErr
}
