package forge

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
)

// Operator resolves a personal token on the configured instance only.
func (c *Client) Operator(ctx context.Context, token string) (string, error) {
	user := newClient(c.instanceBase, token, c.cfg)
	user.http.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var account struct{ Login string }
	err := user.do(ctx, http.MethodGet, "/user", nil, &account)
	return account.Login, err
}

func (c *Client) Role(ctx context.Context, owner, repo, login string) (string, error) {
	var result struct{ Permission string }
	path := "/repos/" + repoPath(owner, repo) + "/collaborators/" + url.PathEscape(login) + "/permission"
	err := c.do(ctx, http.MethodGet, path, nil, &result)
	return result.Permission, err
}

func (c *Client) TeamMember(ctx context.Context, team int, login string) bool {
	ok, _ := c.teamMember(ctx, team, login)
	return ok
}

func (c *Client) teamMember(ctx context.Context, team int, login string) (bool, error) {
	path := fmt.Sprintf("/teams/%d/members/%s", team, url.PathEscape(login))
	_, status, err := c.request(ctx, http.MethodGet, path, nil)
	if status == http.StatusNotFound {
		return false, nil
	}
	return err == nil && (status == http.StatusOK || status == http.StatusNoContent), err
}
