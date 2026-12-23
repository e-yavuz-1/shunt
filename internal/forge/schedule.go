package forge

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
)

type ScheduleRule struct {
	Users []string `json:"users"`
	Bots  []string `json:"bots"`
	Teams []int    `json:"teams"`
}

type ScheduleRules map[string]ScheduleRule

func ParseScheduleActors(raw string) (*ScheduleRules, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	d := json.NewDecoder(strings.NewReader(raw))
	d.DisallowUnknownFields()
	var rules ScheduleRules
	invalid := errors.New("invalid SHUNT_SCHEDULE_ACTORS")
	if d.Decode(&rules) != nil || len(rules) == 0 || d.Decode(new(any)) != io.EOF {
		return nil, invalid
	}
	for key, rule := range rules {
		repo, base, _ := strings.Cut(key, "@")
		owner, name, _ := strings.Cut(repo, "/")
		if owner == "" || name == "" || strings.Contains(name, "/") || base == "" ||
			strings.ContainsAny(key, " *?\\") || len(rule.Users)+len(rule.Bots)+len(rule.Teams) == 0 {
			return nil, invalid
		}
		for _, id := range rule.Teams {
			if id < 1 {
				return nil, invalid
			}
		}
	}
	return &rules, nil
}

func validHead(sha string) bool {
	_, err := hex.DecodeString(sha)
	return (len(sha) == 40 || len(sha) == 64) && err == nil && strings.Trim(sha, "0") != ""
}

func (r ScheduleRule) allows(ctx context.Context, c *Client, login string) (bool, error) {
	if login == "" || login == "." || login == ".." || strings.ContainsAny(login, "/\\:") {
		return false, nil
	}
	if slices.Contains(r.Users, login) || slices.Contains(r.Bots, login) {
		return true, nil
	}
	var lookupErr error
	for _, id := range r.Teams {
		ok, err := c.teamMember(ctx, id, login)
		if ok {
			return true, nil
		}
		if err != nil {
			lookupErr = err
		}
	}
	return false, lookupErr
}
