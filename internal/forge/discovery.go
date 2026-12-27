package forge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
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
	var r repoSearchResp
	if err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/search?q=%s&topic=true&limit=50", url.QueryEscape(topic)), nil, &r); err != nil {
		return nil, err
	}
	var out []RepoRef
	for _, it := range r.Data {
		if it.Archived {
			continue
		}
		out = append(out, RepoRef{Owner: it.Owner.Login, Name: it.Name, DefaultBranch: it.DefaultBranch})
	}
	return out, nil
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

func matchBranchRule(name, branch string) (bool, error) {
	if name == "" || strings.ContainsAny(name, `\[]{}`) || strings.Contains(name, "**") {
		return false, fmt.Errorf("unsupported branch protection rule %q", name)
	}
	// Discovery asks about the whole staging prefix, not a sample ref.
	// A rule overlaps if it can match the prefix and the remaining pattern
	// contains no slash. Literal branch names cannot contain '*'.
	if prefix, staging := strings.CutSuffix(branch, "*"); staging {
		if !strings.ContainsAny(name, "*?") {
			return strings.HasPrefix(strings.ToLower(name), strings.ToLower(prefix)), nil
		}
		last := strings.LastIndexByte(name, '/') + 1
		for i := range name[last:] {
			if match, err := path.Match(name[:last+i], prefix); match || err != nil {
				return match, err
			}
		}
		return path.Match(name, prefix)
	}
	if strings.ContainsAny(name, "*?") {
		// Wildcards are case-sensitive and cannot cross a slash.
		return path.Match(name, branch)
	}
	return strings.EqualFold(name, branch), nil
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
	var bp BranchProtection
	path := repoPath(owner, repo)
	branch := url.PathEscape(base)
	getErr := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/branch_protections/%s", path, branch), nil, &bp)
	if getErr != nil {
		if !errors.Is(getErr, ErrNotFound) {
			return false, getErr
		}
		// A missing exact rule may still be covered by a shared rule.
		rule, err := c.ProtectedBranch(ctx, owner, repo, base)
		if err != nil {
			return false, err
		}
		if rule.RuleName != "" {
			return false, fmt.Errorf("refusing to shadow protection %q for %q", rule.RuleName, base)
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
	if bp.RuleName != "" && bp.RuleName != base {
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
	// Legacy responses without a name can establish a no-op, never a write.
	if need && bp.RuleName == "" {
		return false, errors.New("missing branch protection rule name")
	}
	// Even a compliant exact rule can be shadowed by a shared push grant.
	rule, err := c.ProtectedBranch(ctx, owner, repo, base)
	if err != nil {
		return false, err
	}
	if rule.RuleName != base {
		return false, fmt.Errorf("exact protection for %q is not effective", base)
	}
	// Compare every field the patch replaces against the later list read.
	if bp.EnableStatusCheck != rule.EnableStatusCheck || bp.EnablePush != rule.EnablePush ||
		bp.EnablePushWhitelist != rule.EnablePushWhitelist ||
		!sameStringSet(bp.StatusCheckContexts, rule.StatusCheckContexts) ||
		!sameStringSet(bp.PushWhitelistUsernames, rule.PushWhitelistUsernames) {
		return false, fmt.Errorf("branch protection changed during discovery for %q", base)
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
		err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/branch_protections/%s", path, branch), nil, &bp)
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
	var hooks []Hook
	if err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/hooks", path), nil, &hooks); err != nil {
		return false, err
	}
	for _, hook := range hooks {
		if !isGiteaWebhook(hook.Type) || hook.Config["url"] != targetURL {
			continue
		}
		if webhookMatches(hook, targetURL, secret) {
			return false, nil
		}
		return true, c.do(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/hooks/%d", path, hook.ID), webhookBody(targetURL, secret, false), nil)
	}
	return true, c.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/hooks", path), webhookBody(targetURL, secret, true), nil)
}

func isGiteaWebhook(hookType string) bool {
	return hookType == "gitea" || hookType == "forgejo"
}

func webhookBody(targetURL, secret string, includeType bool) map[string]any {
	body := map[string]any{
		"active": true,
		"events": shuntWebhookEvents,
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

func webhookMatches(hook Hook, targetURL, secret string) bool {
	returnedSecret, hasReturnedSecret := hook.Config["secret"]
	return hook.Active &&
		sameStringSet(hook.Events, shuntWebhookEvents) &&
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
