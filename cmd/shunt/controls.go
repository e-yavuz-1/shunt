package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

type access struct {
	Users []string `json:"users"`
	Teams []int    `json:"teams"`
	Roles []string `json:"roles"`
}

type controls struct {
	store     *hold.Store
	db        *sql.DB
	client    *forge.Client
	bot       string
	workflows string
	acl       map[string]access
	wake      func()
	cancelMu  sync.Mutex
	strict    bool
}

type operation struct {
	hold.Queue
	hold.Command
	sourcePR  int
	ReceiptID string `json:"receipt_id,omitempty"`
	History   bool   `json:"history,omitempty"`
	After     string `json:"after,omitempty"`
}

func openControls(client *forge.Client, bot, workflows string, wake func(), checkpoints checkpointStoreCloser, holder string) (*controls, error) {
	path := strings.TrimSpace(os.Getenv("SHUNT_HOLD_DB"))
	shared, err := envBool("SHUNT_HOLD_POSTGRES", false)
	pg, _ := checkpoints.(*postgresCheckpointStore)
	if err != nil || shared && pg == nil || path != "" && (shared || strings.TrimSpace(os.Getenv("SHUNT_POSTGRES_DSN")) != "") {
		return nil, errors.New("use SHUNT_HOLD_POSTGRES with PostgreSQL checkpoints and SHUNT_HOLD_DB only with local queues")
	}
	h := &controls{bot: bot, workflows: workflows, wake: wake}
	if err := json.Unmarshal([]byte(env("SHUNT_HOLD_ACL", "{}")), &h.acl); err != nil {
		return nil, errors.New("invalid SHUNT_HOLD_ACL")
	}
	for _, rule := range h.acl {
		for _, role := range rule.Roles {
			if role != "read" && role != "write" && role != "admin" {
				return nil, errors.New("unsupported repository role")
			}
		}
	}
	failure := env("SHUNT_RUN_NOW_FAILURE", "hold")
	if failure != "hold" && failure != "bisect" {
		return nil, errors.New("SHUNT_RUN_NOW_FAILURE must be hold or bisect")
	}
	n, err := strconv.Atoi(env("SHUNT_QUARANTINE_FAILURES", "0"))
	if err != nil || n < 0 {
		return nil, errors.New("invalid SHUNT_QUARANTINE_FAILURES")
	}
	reset, err := envBool("SHUNT_QUARANTINE_RESET_ON_SUCCESS", false)
	if err != nil {
		return nil, err
	}
	if reset && n == 0 {
		return nil, errors.New("SHUNT_QUARANTINE_RESET_ON_SUCCESS requires a positive failure threshold")
	}
	retention, err := time.ParseDuration(env("SHUNT_HOLD_RETENTION", "0"))
	if err != nil || retention < 0 {
		return nil, errors.New("invalid SHUNT_HOLD_RETENTION")
	}
	h.strict, err = envBool("SHUNT_REQUIRE_IF_HOLD", false)
	if err != nil {
		return nil, err
	}
	interval, err := time.ParseDuration(env("SHUNT_POLL_INTERVAL", "10s"))
	if err != nil || interval <= 0 {
		return nil, errors.New("invalid SHUNT_POLL_INTERVAL")
	}
	limit, limitErr := strconv.Atoi(env("SHUNT_MAX_ACTIVE_TESTS", "0"))
	retries, retryErr := strconv.Atoi(env("SHUNT_RETRY_BUDGET", "0"))
	if limitErr != nil || retryErr != nil || limit < 0 || retries < 0 || retries > 0 && limit == 0 {
		return nil, errors.New("invalid staging capacity or retry budget")
	}
	if path == "" && !shared {
		durable, err := envBool("SHUNT_HOLD_EVENTS_DURABLE", false)
		if err != nil || limit > 0 || failure == "bisect" || durable || h.strict || retention > 0 || len(h.acl) != 0 || n != 0 || os.Getenv("SHUNT_HOLD_EVENTS_URL") != "" || os.Getenv("SHUNT_HOLD_EVENTS_SECRET") != "" {
			return nil, errors.New("hold settings require SHUNT_HOLD_DB or SHUNT_HOLD_POSTGRES")
		}
		return nil, nil
	}
	if path != "" && path == strings.TrimSpace(os.Getenv("SHUNT_STATE_PATH")) {
		return nil, errors.New("use separate checkpoint and hold files")
	}
	h.client = client.BackgroundClient()
	if shared {
		h.store, err = hold.OpenPostgres(pg.db, holder, n)
		if err == nil {
			err = h.enableRouting(pg.db)
		}
	} else {
		h.store, err = hold.Open(path, n)
	}
	if err == nil {
		h.store.MaxTests, h.store.RetryBudget, h.store.PollInterval = limit, retries, interval
		h.store.Allowed = h.allowed
		h.store.ResetOnSuccess = reset
		h.store.BisectRunNow = failure == "bisect"
		h.store.Retention = retention
	}
	return h, err
}

func (h *controls) allowed(ctx context.Context, q hold.Queue, actor string) bool {
	if actor == "" || actor == "." || actor == ".." || strings.ContainsAny(actor, "/\\:") {
		return false
	}
	rule := h.acl[q.Owner+"/"+q.Repo]
	if slices.Contains(rule.Users, actor) {
		return true
	}
	for _, team := range rule.Teams {
		if team > 0 && h.client.TeamMember(ctx, team, actor) {
			return true
		}
	}
	role, err := h.client.Role(ctx, q.Owner, q.Repo, actor)
	return err == nil && (role == "owner" || role == "admin" || slices.Contains(rule.Roles, role))
}

func response(value any) any {
	if message, ok := value.(string); ok {
		return map[string]string{"error": message}
	}
	return value
}

func respond(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(response(value))
}

func decodeOperation(r io.Reader) (operation, error) {
	var op operation
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if d.Decode(&op) != nil || d.Decode(new(any)) != io.EOF {
		return op, hold.ErrInvalid
	}
	return op, nil
}

func (h *controls) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		respond(w, 405, "method_not_allowed")
		return
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || strings.TrimSpace(token) == "" {
		respond(w, 401, "identity_required")
		return
	}
	actor, err := h.client.Operator(r.Context(), token)
	if err != nil || actor == "" {
		respond(w, 401, "identity_unverified")
		return
	}
	var op operation
	if r.Method == http.MethodGet {
		q := r.URL.Query()
		op.ReceiptID = q.Get("receipt_id")
		op.History, op.After = q.Get("history") == "true", q.Get("after")
		op.Owner, op.Repo, op.Base, op.Action = q.Get("owner"), q.Get("repo"), q.Get("base"), "status"
	} else if op, err = decodeOperation(http.MaxBytesReader(w, r.Body, 8192)); err != nil {
		respond(w, 400, "invalid_command")
		return
	}
	h.execute(r.Context(), w, actor, op)
}

func showResults(events ...hold.Event) []hold.Event {
	for i, e := range events {
		if e.Run != 0 && e.Result == "" {
			events[i].Result = "unconfirmed"
		}
	}
	return events
}

func (h *controls) execute(ctx context.Context, w http.ResponseWriter, actor string, op operation) {
	q, c := op.Queue, op.Command
	batches, ok := h.store.Batches(q)
	if !ok || !h.allowed(ctx, q, actor) {
		respond(w, 403, "forbidden")
		return
	}
	if c.Action == "explain" || c.Action == "dry_run" {
		report := h.store.Report(q)
		if report == nil {
			respond(w, 503, "queue_owner_required")
			return
		}
		value, err := report(ctx, c.Action == "dry_run")
		if err != nil {
			respond(w, 503, "evidence_unavailable")
			return
		}
		respond(w, 200, value)
		return
	}
	if c.Action == "status" {
		store := h.store.WithContext(ctx)
		reply := func(value any, err error) {
			if err != nil {
				respond(w, 503, "state_unavailable")
				return
			}
			respond(w, 200, value)
		}
		switch {
		case op.History:
			page, err := store.History(q, op.After)
			showResults(page.Events...)
			reply(page, err)
		case op.ReceiptID != "":
			event, err := store.Lookup(q, actor, op.ReceiptID)
			if err == nil && event.ID == "" {
				respond(w, 404, "unknown_command")
				return
			}
			reply(showResults(event)[0], err)
		default:
			state, err := store.Read(q)
			reply(map[string]any{
				"pending": showResults(state.Pending...), "holds": showResults(state.Holds...),
				"batches": batches, "window": store.Window(q), "drain": state.Drain, "outage": state.Outage,
			}, err)
		}
		return
	}
	if !c.Valid() || c.Cancel && h.workflows == "" {
		respond(w, 400, "invalid_command")
		return
	}
	if batches == nil && h.store.Shared() {
		h.route(ctx, w, actor, op)
		return
	}
	code, value := h.apply(ctx, q, actor, c)
	respond(w, code, value)
}

var errOperatorForbidden = errors.New("forbidden")

func (h *controls) apply(ctx context.Context, q hold.Queue, actor string, c hold.Command) (int, any) {
	if h.strict && c.Action == "unhold" && c.IfHold == "" {
		return 409, "hold_identity_required"
	}
	var event hold.Event
	var err error
	if c.Action == "resolve_stage" {
		event, err = h.resolveStage(ctx, q, actor, c)
	} else if c.Action == "resolve_cancel" {
		event, err = h.resolveCancel(ctx, q, actor, c)
	} else if c.Run != 0 {
		event, err = h.cancel(ctx, q, actor, c)
	} else {
		event, err = h.store.WithContext(ctx).Apply(q, actor, c)
	}
	switch {
	case err == nil:
		if h.wake != nil {
			h.wake()
		}
		return 200, event
	case errors.Is(err, errOperatorForbidden):
		return 403, "forbidden"
	case errors.Is(err, hold.ErrInvalid):
		return 400, "invalid_command"
	case errors.Is(err, hold.ErrConflict), errors.Is(err, hold.ErrBatch), errors.Is(err, forge.ErrIneligibleRun):
		return 409, "command_conflict"
	default:
		return 503, "operation_incomplete"
	}
}

func (h *controls) resolveStage(ctx context.Context, q hold.Queue, actor string, c hold.Command) (hold.Event, error) {
	s := h.store.WithContext(ctx)
	if e, err := s.Receipt(q, actor, c); err != nil || e.ID != "" {
		return e, err
	}
	batches, _ := s.Batches(q)
	batch, known := batches[c.Stage]
	if len(batch.Members) != 0 {
		return hold.Event{}, hold.ErrConflict
	}
	if !known && s.MaxTests > 0 {
		slots, err := s.ActiveReservations()
		if err != nil {
			return hold.Event{}, err
		}
		known = slices.ContainsFunc(slots, func(slot hold.Reservation) bool {
			return slot.Queue == q && slot.Branch == c.Stage && !slot.Preparing
		})
	} else if !known {
		state, err := s.ReadOwned(q)
		if err != nil {
			return hold.Event{}, err
		}
		known = state.Outage != nil && state.Outage.Probe == c.Stage
	}
	if !known || c.Stage == q.Base {
		return hold.Event{}, hold.ErrConflict
	}
	if err := h.client.VerifyMissingStage(ctx, q.Owner, q.Repo, q.Base, c.Stage); err != nil {
		return hold.Event{}, err
	}
	if !h.allowed(ctx, q, actor) {
		return hold.Event{}, errOperatorForbidden
	}
	return s.ApplySelected(q, actor, c, c.Stage)
}

func (h *controls) resolveCancel(ctx context.Context, q hold.Queue, actor string, c hold.Command) (hold.Event, error) {
	s := h.store.WithContext(ctx)
	if e, err := s.Receipt(q, actor, c); err != nil || e.ID != "" {
		return e, err
	}
	state, err := s.ReadOwned(q)
	if err != nil {
		return hold.Event{}, err
	}
	for _, p := range state.Pending {
		if p.Run == c.Run && p.Actor+"/"+p.ID == c.IfHold && p.Result == "unknown" {
			if err := h.client.VerifyMissingRun(ctx, q.Owner, q.Repo, p.StagingSHA, p.Run); err != nil {
				return hold.Event{}, err
			}
			if !h.allowed(ctx, q, actor) {
				return hold.Event{}, hold.ErrConflict
			}
			return s.ResolveCancel(q, actor, c, p)
		}
	}
	return hold.Event{}, hold.ErrConflict
}

func (h *controls) cancel(ctx context.Context, q hold.Queue, actor string, c hold.Command) (hold.Event, error) {
	h.cancelMu.Lock()
	defer h.cancelMu.Unlock()
	e, err := h.store.WithContext(ctx).Receipt(q, actor, c)
	if err != nil || e.ID != "" {
		if err == nil && e.Result != "sent" && e.Result != "cancelled" && e.Result != "completed" && e.Result != "resolved" {
			return e, errors.New("cancellation unconfirmed")
		}
		return e, err
	}
	batches, _ := h.store.Batches(q)
	b := batches[c.Stage]
	if b.SHA == "" || b.Members[c.PR] != c.SHA {
		return e, hold.ErrBatch
	}
	err = h.client.CancelSelectedRun(ctx, q.Owner, q.Repo, c.Stage, b.SHA, h.bot, h.workflows, c.Run, func() error {
		if !h.allowed(ctx, q, actor) {
			return errOperatorForbidden
		}
		e, err = h.store.WithContext(ctx).ApplySelected(q, actor, c, b.SHA)
		return err
	})
	if e.ID != "" {
		e.Result = "sent"
		if err != nil {
			e.Result = "unconfirmed"
		}
		saved, saveErr := h.store.FinishEvent(e)
		if saveErr != nil {
			return e, saveErr
		}
		e = saved
	}
	return e, err
}

func runControl(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: shunt <dry-run|explain|reset-budget|drain|resume|run-now|hold|unhold|cancel|cancel-hold|resolve-cancel|resolve-stage|holds> '<JSON>'")
	}
	op, err := decodeOperation(strings.NewReader(args[1]))
	if err != nil {
		return err
	}
	op.Action = strings.ReplaceAll(args[0], "-", "_")
	if op.Action == "holds" {
		op.Action = "status"
	}
	base, err := url.Parse(os.Getenv("SHUNT_API_URL"))
	token := os.Getenv("SHUNT_OPERATOR_TOKEN")
	if err != nil || base.Host == "" || base.User != nil || token == "" ||
		(base.Scheme != "https" && !(base.Scheme == "http" && (base.Hostname() == "127.0.0.1" || base.Hostname() == "::1"))) {
		return errors.New("set SHUNT_API_URL (HTTPS or loopback) and SHUNT_OPERATOR_TOKEN")
	}
	data, err := json.Marshal(op)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, base.JoinPath("api/v1/holds").String(), bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return errors.New("control request failed")
	}
	defer res.Body.Close()
	if _, err := io.Copy(os.Stdout, res.Body); err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("control request returned HTTP %d", res.StatusCode)
	}
	return nil
}
