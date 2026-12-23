package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/rbtr/shunt/internal/hold"
)

// A single short-lived slot per queue keeps handoff bounded. Only the
// current owner executes the command, using its normal fenced transaction.
func (h *controls) enableRouting(db *sql.DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS shunt_control_requests (
		queue bytea PRIMARY KEY, request bytea NOT NULL, expires timestamptz NOT NULL,
		code integer, response bytea)`)
	if err == nil {
		h.db = db
		h.store.Dispatch = h.dispatch
	}
	return err
}

type routedCommand struct {
	hold.Event
	SourcePR int `json:"source_pr,omitempty"`
}

func (h *controls) route(ctx context.Context, w http.ResponseWriter, actor string, op operation) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	key, _ := json.Marshal(op.Queue)
	data, _ := json.Marshal(routedCommand{
		Event:    hold.Event{Actor: actor, Command: op.Command, At: time.Now().UTC()},
		SourcePR: op.sourcePR,
	})
	result, err := h.db.ExecContext(ctx, `INSERT INTO shunt_control_requests (queue, request, expires)
		VALUES ($1, $2, clock_timestamp()+interval '25 seconds')
		ON CONFLICT (queue) DO UPDATE SET request=$2, expires=excluded.expires, code=NULL, response=NULL
		WHERE shunt_control_requests.expires<=clock_timestamp()`, key, data)
	if err != nil {
		respond(w, 503, "state_unavailable")
		return
	}
	if n, _ := result.RowsAffected(); n == 0 {
		respond(w, 503, "queue_busy")
		return
	}
	delay := 250 * time.Millisecond
	tick := time.NewTimer(delay)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			respond(w, 503, "operation_incomplete")
			return
		case <-tick.C:
			var code int
			var body json.RawMessage
			err = h.db.QueryRowContext(ctx, `DELETE FROM shunt_control_requests
				WHERE queue=$1 AND request=$2 AND code IS NOT NULL RETURNING code, response`, key, data).Scan(&code, &body)
			if err == nil {
				respond(w, code, body)
				return
			}
			if !errors.Is(err, sql.ErrNoRows) {
				respond(w, 503, "operation_incomplete")
				return
			}
			delay = min(2*delay, 2*time.Second)
			tick.Reset(delay)
		}
	}
}

func (h *controls) dispatch(ctx context.Context, q hold.Queue, publish func()) error {
	key, _ := json.Marshal(q)
	var data []byte
	var ttl float64
	err := h.db.QueryRowContext(ctx, `SELECT request, EXTRACT(EPOCH FROM expires-clock_timestamp())
		FROM shunt_control_requests WHERE queue=$1 AND code IS NULL AND expires>clock_timestamp()`, key).Scan(&data, &ttl)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var e routedCommand
	if err := json.Unmarshal(data, &e); err != nil {
		return err
	}
	request, cancel := context.WithTimeout(ctx, time.Duration(ttl*float64(time.Second)))
	defer cancel()
	code, value := 403, any("forbidden")
	if h.allowed(request, q, e.Actor) && request.Err() == nil {
		if e.SourcePR != 0 && !h.matchesTarget(request, q, e.SourcePR) {
			code, value = 409, "target_changed"
		} else {
			publish()
			code, value = h.apply(request, q, e.Actor, e.Command)
		}
	}
	body, err := json.Marshal(response(value))
	if err != nil {
		return err
	}
	_, err = h.db.ExecContext(ctx, `UPDATE shunt_control_requests SET code=$3, response=$4
		WHERE queue=$1 AND request=$2 AND code IS NULL`, key, data, code, body)
	return err
}
