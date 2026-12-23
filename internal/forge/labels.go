package forge

import (
	"context"
	"errors"
	"fmt"
	"maps"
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

// BackgroundClient shares the rate limit but isolates background failures.
func (c *Client) BackgroundClient() *Client {
	client := newClient(c.instanceBase, c.token, c.cfg)
	client.background = true
	return client
}

type labelCatalog struct {
	repo    string
	expires time.Time
	labels  map[string]label
	next    int
}

func (c *Client) repoLabels(ctx context.Context, repo string, want []string) (map[string]label, error) {
	if cached := c.catalog.Load(); cached != nil && cached.repo == repo && time.Now().Before(cached.expires) {
		// A rename preserves the ID. Verify a cached positive before reading
		// the PR, and use one catalog refresh for multiple positive hits.
		var hit label
		for _, name := range want {
			if l, ok := cached.labels[name]; ok {
				if hit.ID != 0 {
					return c.loadLabels(ctx, repo, want, nil)
				}
				hit = l
			}
		}
		if hit.ID != 0 {
			var current label
			path := fmt.Sprintf("%s/labels/%d", repo, hit.ID)
			if err := c.do(ctx, http.MethodGet, path, nil, &current); err != nil {
				c.catalog.CompareAndSwap(cached, nil)
				return nil, err
			}
			if current != hit {
				c.catalog.CompareAndSwap(cached, nil)
				return nil, errors.New("cached label changed")
			}
		}
		if cached.next == 0 || hasLabels(cached.labels, want) {
			return cached.labels, nil
		}
		return c.loadLabels(ctx, repo, want, cached)
	}
	return c.loadLabels(ctx, repo, want, nil)
}

func hasLabels(labels map[string]label, want []string) bool {
	for _, name := range want {
		if _, ok := labels[name]; !ok {
			return false
		}
	}
	return true
}

func (c *Client) loadLabels(ctx context.Context, repo string, want []string, cached *labelCatalog) (map[string]label, error) {
	catalog := labelCatalog{repo: repo, labels: make(map[string]label), next: 1}
	if cached != nil {
		catalog = *cached
		catalog.labels = maps.Clone(cached.labels)
	}
	labels := catalog.labels
	for page := catalog.next; ; page++ {
		var batch []label
		path := fmt.Sprintf("%s/labels?limit=%d&page=%d", repo, issuePageLimit, page)
		if err := c.do(ctx, http.MethodGet, path, nil, &batch); err != nil {
			return nil, err
		}
		if len(batch) == 0 {
			catalog.next = 0
			break
		}
		before := len(labels)
		for _, l := range batch {
			labels[l.Name] = l
		}
		if len(labels) == before {
			return nil, errors.New("repeated label page")
		}
		// Servers can cap page size. Resume only if another name is needed.
		if hasLabels(labels, want) {
			catalog.next = page + 1
			break
		}
	}
	if c.background {
		if cached == nil {
			catalog.expires = time.Now().Add(30 * time.Second)
		}
		c.catalog.Store(&catalog)
	}
	return labels, nil
}

func conflicts(l label, others []label) bool {
	scope, _, scoped := strings.Cut(l.Name, "/")
	return scoped && slices.ContainsFunc(others, func(other label) bool {
		return other.ID != l.ID && (l.Exclusive || other.Exclusive) && strings.HasPrefix(other.Name, scope+"/")
	})
}

func (p PullRequest) HasAnyLabel(names []string) bool {
	return slices.ContainsFunc(p.Labels, func(l label) bool { return slices.Contains(names, l.Name) })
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
		available, err = c.repoLabels(ctx, root, want)
		if err != nil {
			return err
		}
	}
	read := func() (PullRequest, bool, error) {
		pr, err := c.GetPR(ctx, owner, repo, num)
		if err != nil || pr.Base.Ref != base {
			return pr, false, err
		}
		if merged && (!pr.Merged || sha == "" || pr.Head.Sha != sha) {
			return pr, false, errors.New("merge not confirmed for label update")
		}
		if !merged && ((sha != "" && pr.Head.Sha != sha) || (len(want) > 0 && (pr.Merged || pr.State != "open"))) {
			return pr, false, nil
		}
		return pr, true, nil
	}
	pr, ok, err := read()
	if !ok {
		return err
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
	missing := func(name string) bool {
		return !slices.ContainsFunc(keep, func(l label) bool { return l.Name == name })
	}
	// A removal can race with a new head or an exclusive label change.
	if len(keep) != len(pr.Labels) && slices.ContainsFunc(want, missing) {
		pr, ok, err = read()
		if !ok {
			return err
		}
		keep = pr.Labels
	}
	var add []int64
	for _, name := range want {
		if !missing(name) {
			continue
		}
		l, ok := available[name]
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
