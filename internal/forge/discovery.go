package forge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// RepoRef identifies a repository discovered for queue management.
type RepoRef struct {
	Owner         string
	Name          string
	DefaultBranch string
}

type repoSearchItem struct {
	Name          string `json:"name"`
	DefaultBranch string `json:"default_branch"`
	Archived      bool   `json:"archived"`
	Owner         struct {
		Login string `json:"login"`
	} `json:"owner"`
}

type repoSearchResp struct {
	Data []repoSearchItem `json:"data"`
}

// SearchReposByTopic returns non-archived repos carrying the given topic.
func (c *Client) SearchReposByTopic(ctx context.Context, topic string) ([]RepoRef, error) {
	const limit = 50
	var out []RepoRef
	next := pages[repoSearchResp](ctx, c, "/repos/search?q="+url.QueryEscape(topic)+"&topic=true", limit)
	for {
		r, err := next()
		if err != nil {
			return nil, err
		}
		for _, it := range r.Data {
			if !it.Archived {
				out = append(out, RepoRef{Owner: it.Owner.Login, Name: it.Name, DefaultBranch: it.DefaultBranch})
			}
		}
		if c.cfg.StrictPagination && r.Data == nil {
			return nil, fmt.Errorf("missing repository search results")
		}
		if c.lastPage(len(r.Data), limit) {
			return out, nil
		}
	}
}

// BranchProtection is the subset of a Forgejo branch-protection rule we manage.
type BranchProtection struct {
	RuleName                string   `json:"rule_name"`
	EnableStatusCheck       bool     `json:"enable_status_check"`
	StatusCheckContexts     []string `json:"status_check_contexts"`
	EnablePush              bool     `json:"enable_push"`
	EnablePushWhitelist     bool     `json:"enable_push_whitelist"`
	PushWhitelistUsernames  []string `json:"push_whitelist_usernames"`
	PushWhitelistTeams      []string `json:"push_whitelist_teams"`
	PushWhitelistDeployKeys bool     `json:"push_whitelist_deploy_keys"`

	// Admission-gate fields: a PR that cannot satisfy these is barred from
	// the queue before it wastes a staging/CI run.
	RequiredApprovals             int64 `json:"required_approvals"`
	EnableApprovalsWhitelist      bool  `json:"enable_approvals_whitelist"`
	BlockOnRejectedReviews        bool  `json:"block_on_rejected_reviews"`
	BlockOnOfficialReviewRequests bool  `json:"block_on_official_review_requests"`
	IgnoreStaleApprovals          bool  `json:"ignore_stale_approvals"`
	DismissStaleApprovals         bool  `json:"dismiss_stale_approvals"`
}

// Hook is the subset of a Forgejo/Gitea repository webhook we manage.
type Hook struct {
	ID     int64             `json:"id"`
	Type   string            `json:"type"`
	Config map[string]string `json:"config"`
	Events []string          `json:"events"`
	Active bool              `json:"active"`
}

var shuntWebhookEvents = []string{
	"auto_merge_pull_request",
	"pull_request",
	"pull_request_sync",
	"pull_request_review_approved",
	"pull_request_review_rejected",
	"pull_request_review_comment",
	"push",
	"status",
}

// EnsureBranchProtection makes sure base requires statusCtx and that direct
// pushes remain restricted. shunt only pushes staging branches, so any legacy
// base-branch push grant for botUser is removed; other grants are preserved.
func (c *Client) EnsureBranchProtection(ctx context.Context, owner, repo, base, statusCtx, botUser string) (changed bool, err error) {
	// The exact endpoint can return a rule shadowed by an earlier wildcard.
	bp, err := c.ProtectedBranch(ctx, owner, repo, base)
	if err != nil {
		return false, err
	}
	path := repoPath(owner, repo)
	branch := url.PathEscape(base)
	if bp.RuleName == "" {
		// Confirm absence before creating a rule.
		getErr := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/branch_protections/%s", path, branch), nil, &bp)
		if getErr == nil {
			return false, errors.New("inconsistent branch protection listing")
		}
		var status *httpStatusError
		if !errors.As(getErr, &status) || status.status != http.StatusNotFound {
			return false, getErr
		}
		body := map[string]any{
			"rule_name":                  base,
			"enable_status_check":        true,
			"status_check_contexts":      []string{statusCtx},
			"enable_push":                true,
			"enable_push_whitelist":      true,
			"push_whitelist_usernames":   []string{},
			"push_whitelist_teams":       []string{},
			"push_whitelist_deploy_keys": false,
			"required_approvals":         0,
			"block_on_outdated_branch":   false,
		}
		return true, c.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/branch_protections", path), body, nil)
	}
	if bp.RuleName != base {
		return false, fmt.Errorf("refusing to edit protection %q for %q", bp.RuleName, base)
	}
	ctxs := append([]string(nil), bp.StatusCheckContexts...)
	wl := withoutString(bp.PushWhitelistUsernames, botUser)
	need := false
	if !contains(ctxs, statusCtx) {
		ctxs = append(ctxs, statusCtx)
		need = true
	}
	if len(wl) != len(bp.PushWhitelistUsernames) {
		need = true
	}
	if !bp.EnableStatusCheck || !bp.EnablePush || !bp.EnablePushWhitelist {
		need = true
	}
	if !need {
		return false, nil
	}
	body := map[string]any{
		"enable_status_check":      true,
		"status_check_contexts":    ctxs,
		"enable_push":              true,
		"enable_push_whitelist":    true,
		"push_whitelist_usernames": wl,
	}
	return true, c.do(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/branch_protections/%s", path, branch), body, nil)
}

// EnsureStagingBranchProtection makes sure only botUser may push shunt-owned
// staging branches for base.
func (c *Client) EnsureStagingBranchProtection(ctx context.Context, owner, repo, base, botUser string) (changed bool, err error) {
	rule := stagingBranchProtectionRule(base)
	bp, err := c.ProtectedBranch(ctx, owner, repo, rule)
	if err != nil {
		return false, err
	}
	path := repoPath(owner, repo)
	branch := url.PathEscape(rule)
	if bp.RuleName == "" {
		// Confirm absence by name before creating a rule.
		_, err := c.doRaw(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/branch_protections/%s", path, branch), nil)
		if err == nil {
			return false, errors.New("inconsistent staging protection listing")
		}
		if !errors.Is(err, ErrNotFound) {
			return false, err
		}
		return true, c.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/branch_protections", path), stagingBranchProtectionBody(rule, botUser, true), nil)
	}
	if bp.RuleName != rule {
		return false, fmt.Errorf("protection %q overlaps staging rule %q", bp.RuleName, rule)
	}
	if bp.EnablePush &&
		bp.EnablePushWhitelist &&
		sameStringSet(bp.PushWhitelistUsernames, []string{botUser}) &&
		len(bp.PushWhitelistTeams) == 0 &&
		!bp.PushWhitelistDeployKeys {
		return false, nil
	}
	return true, c.do(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/branch_protections/%s", path, branch), stagingBranchProtectionBody(rule, botUser, false), nil)
}

func stagingBranchProtectionRule(base string) string {
	return "mq/" + base + "/staging*"
}

func stagingBranchProtectionBody(rule, botUser string, includeRule bool) map[string]any {
	body := map[string]any{
		"enable_push":                true,
		"enable_push_whitelist":      true,
		"push_whitelist_usernames":   []string{botUser},
		"push_whitelist_teams":       []string{},
		"push_whitelist_deploy_keys": false,
		"required_approvals":         0,
		"block_on_outdated_branch":   false,
	}
	if includeRule {
		body["rule_name"] = rule
	}
	return body
}

// EnsureWebhook makes sure the repository has one active shunt webhook pointing
// at targetURL. It only manages hooks with the same URL, so unrelated operator
// hooks are left alone.
func (c *Client) EnsureWebhook(ctx context.Context, owner, repo, targetURL, secret string) (changed bool, err error) {
	targetURL = strings.TrimSpace(targetURL)
	if targetURL == "" {
		return false, nil
	}
	path := repoPath(owner, repo)
	hooks, err := listPages[Hook](ctx, c, fmt.Sprintf("/repos/%s/hooks", path))
	if err != nil {
		return false, err
	}
	for _, hook := range hooks {
		if !isGiteaWebhook(hook.Type) || hook.Config["url"] != targetURL {
			continue
		}
		if c.webhookMatches(hook, targetURL, secret) {
			return false, nil
		}
		return true, c.do(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/hooks/%d", path, hook.ID), c.webhookBody(targetURL, secret, false), nil)
	}
	return true, c.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/hooks", path), c.webhookBody(targetURL, secret, true), nil)
}

func isGiteaWebhook(hookType string) bool {
	return hookType == "gitea" || hookType == "forgejo"
}

func (c *Client) webhookEvents() []string {
	if c.cfg.HoldComments {
		return append(append([]string(nil), shuntWebhookEvents...), "issue_comment")
	}
	return shuntWebhookEvents
}

func (c *Client) webhookBody(targetURL, secret string, includeType bool) map[string]any {
	body := map[string]any{
		"active": true,
		"events": c.webhookEvents(),
		"config": map[string]string{
			"url":          targetURL,
			"content_type": "json",
			"secret":       secret,
		},
	}
	if includeType {
		body["type"] = "gitea"
	}
	return body
}

func (c *Client) webhookMatches(hook Hook, targetURL, secret string) bool {
	returnedSecret, hasReturnedSecret := hook.Config["secret"]
	return hook.Active &&
		sameStringSet(hook.Events, c.webhookEvents()) &&
		hook.Config["url"] == targetURL &&
		hook.Config["content_type"] == "json" &&
		(!hasReturnedSecret || returnedSecret == secret)
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func withoutString(s []string, v string) []string {
	out := make([]string, 0, len(s))
	for _, x := range s {
		if x != v {
			out = append(out, x)
		}
	}
	return out
}

func sameStringSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	counts := make(map[string]int, len(a))
	for _, v := range a {
		counts[v]++
	}
	for _, v := range b {
		counts[v]--
	}
	for _, n := range counts {
		if n != 0 {
			return false
		}
	}
	return true
}
