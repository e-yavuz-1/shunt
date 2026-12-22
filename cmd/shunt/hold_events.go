package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func (h *controls) comment(ctx context.Context, w http.ResponseWriter, body []byte) {
	var payload struct {
		Action     string
		Sender     struct{ Login string }
		Repository struct {
			FullName string `json:"full_name"`
		}
		Issue   struct{ Number int }
		Comment forge.IssueComment
	}
	if json.Unmarshal(body, &payload) != nil {
		respond(w, 400, "invalid_payload")
		return
	}
	comment := payload.Comment
	command, ok := strings.CutPrefix(comment.Body, "/shunt ")
	if payload.Action != "created" || !ok {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	if comment.ID <= 0 || payload.Issue.Number <= 0 || comment.User.Login == "" || payload.Sender.Login != comment.User.Login {
		respond(w, 403, "invalid_author")
		return
	}
	action, args, _ := strings.Cut(command, " ")
	op, err := decodeOperation(strings.NewReader(args))
	if err != nil || op.Queue != (hold.Queue{}) || op.ID != "" || op.Action != "" || op.PR != 0 {
		respond(w, 400, "invalid_command")
		return
	}
	owner, repo, ok := strings.Cut(payload.Repository.FullName, "/")
	if !ok || owner == "" || repo == "" || strings.Contains(repo, "/") || owner == ".." || repo == ".." {
		respond(w, 400, "invalid_repository")
		return
	}
	pr, err := h.client.GetPR(ctx, owner, repo, payload.Issue.Number)
	if err != nil || pr.Number != payload.Issue.Number || pr.Base.Ref == "" {
		respond(w, 409, "unknown_pr")
		return
	}
	op.Queue = hold.Queue{Owner: owner, Repo: repo, Base: pr.Base.Ref}
	op.ID = fmt.Sprintf("comment:%d", comment.ID)
	op.Action = strings.ReplaceAll(action, "-", "_")
	if op.Scope == "pr" || op.Scope == "sha" {
		op.PR = pr.Number
	}
	h.execute(ctx, w, comment.User.Login, op)
}

func configureHoldEvents(ctx context.Context, s *hold.Store) error {
	target, secret := os.Getenv("SHUNT_HOLD_EVENTS_URL"), os.Getenv("SHUNT_HOLD_EVENTS_SECRET")
	durable, err := envBool("SHUNT_HOLD_EVENTS_DURABLE", false)
	if err != nil {
		return err
	}
	if target == "" && secret == "" && !durable {
		return nil
	}
	u, err := url.Parse(target)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || secret == "" {
		return errors.New("hold events require HTTPS and a signing secret")
	}
	client := &http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	if durable {
		queues := make(chan hold.Queue, 64)
		s.Replay = func(q hold.Queue) {
			select {
			case queues <- q:
			default: // The next poll retries the queue.
			}
		}
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case q := <-queues:
					if err := s.WithContext(ctx).Deliver(q, func(e hold.Event) bool {
						return sendHoldEvent(ctx, client, target, secret, e)
					}); err != nil {
						slog.Warn("hold event delivery deferred", "event", "hold_delivery_deferred")
					}
				}
			}
		}()
	} else {
		s.Notify = holdEvents(ctx, client, target, secret)
	}
	return nil
}

func holdEvents(ctx context.Context, client *http.Client, target, secret string) func(hold.Event) {
	events := make(chan hold.Event, 64)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case event := <-events:
				if !sendHoldEvent(ctx, client, target, secret, event) {
					slog.Warn("hold event delivery failed", "event", "hold_delivery_failed", "id", event.ID)
				}
			}
		}
	}()
	return func(e hold.Event) {
		select {
		case events <- e:
		default:
			slog.Warn("hold event buffer full", "event", "hold_delivery_dropped", "id", e.ID)
		}
	}
}

func sendHoldEvent(ctx context.Context, client *http.Client, target, secret string, event hold.Event) bool {
	data, err := json.Marshal(event)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(data)
	for range 2 {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(data))
		if err != nil || ctx.Err() != nil {
			return false
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Shunt-Event", event.Action)
		req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		resp.Body.Close()
		if resp.StatusCode < 500 || resp.Header.Get("Retry-After") != "" {
			return resp.StatusCode/100 == 2
		}
	}
	return false
}
