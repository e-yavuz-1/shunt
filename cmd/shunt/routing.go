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
	_, err := db.ExecContext(ctx, hold.SchemaLock+`CREATE TABLE IF NOT EXISTS shunt_control_requests (
		queue bytea PRIMARY KEY, request bytea NOT NULL, expires timestamptz NOT NULL,
		code integer, response bytea);
		ALTER TABLE shunt_control_requests ADD COLUMN IF NOT EXISTS last_seen timestamptz,
		ADD COLUMN IF NOT EXISTS heartbeat_until timestamptz`)
	if err == nil {
		h.db = db
		h.store.Dispatch = h.dispatch
	}
	return err
}

const routeTimeout = 2 * time.Minute

func (h *controls) route(ctx context.Context, w http.ResponseWriter, q hold.Queue, actor string, c hold.Command) {
	ctx, cancel := context.WithTimeout(ctx, routeTimeout)
	defer cancel()
	key, _ := json.Marshal(q)
	data, _ := json.Marshal(hold.Event{Actor: actor, Command: c, At: time.Now().UTC()})
	// Legacy upserts replace expires but leave heartbeat columns untouched.
	result, err := h.db.ExecContext(ctx, `INSERT INTO shunt_control_requests AS slot (queue, request, expires, last_seen, heartbeat_until)
		SELECT $1, $2, deadline, clock_timestamp(), deadline FROM (SELECT clock_timestamp()+make_interval(secs => $3) AS deadline) d
		ON CONFLICT (queue) DO UPDATE SET request=$2, expires=excluded.expires, last_seen=excluded.last_seen,
			heartbeat_until=excluded.expires, code=NULL, response=NULL
		WHERE slot.expires<=clock_timestamp() OR (slot.heartbeat_until=slot.expires AND slot.last_seen<clock_timestamp()-interval '15 seconds')`, key, data, routeTimeout.Seconds())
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
		case <-tick.C:
			var code int
			var body json.RawMessage
			// Refresh a live sender on its existing poll, without extending
			// the command deadline or reviving an abandoned request.
			err = h.db.QueryRowContext(ctx, `WITH heartbeat AS (
				UPDATE shunt_control_requests SET last_seen=clock_timestamp()
				WHERE queue=$1 AND request=$2 AND code IS NULL AND expires>clock_timestamp()
				AND last_seen BETWEEN clock_timestamp()-interval '15 seconds' AND clock_timestamp()-interval '5 seconds'
			) DELETE FROM shunt_control_requests
				WHERE queue=$1 AND request=$2 AND code IS NOT NULL RETURNING code, response`, key, data).Scan(&code, &body)
			if err == nil {
				respond(w, code, body)
				return
			}
			if errors.Is(err, sql.ErrNoRows) {
				delay = min(2*delay, time.Second)
				tick.Reset(delay)
				continue
			}
		}
		// Withdraw only this request. An owner that already picked it up
		// may still commit, so callers must check the receipt.
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_, _ = h.db.ExecContext(cleanup, `UPDATE shunt_control_requests SET expires=clock_timestamp()
			WHERE queue=$1 AND request=$2`, key, data)
		stop()
		respond(w, 503, "operation_incomplete")
		return
	}
}

func (h *controls) dispatch(ctx context.Context, q hold.Queue, publish func()) error {
	key, _ := json.Marshal(q)
	var data []byte
	var ttl float64
	err := h.db.QueryRowContext(ctx, `SELECT request, EXTRACT(EPOCH FROM expires-clock_timestamp())
		FROM shunt_control_requests WHERE queue=$1 AND code IS NULL AND expires>clock_timestamp()
		AND (heartbeat_until IS DISTINCT FROM expires OR last_seen IS NULL OR last_seen>=clock_timestamp()-interval '15 seconds')`, key).Scan(&data, &ttl)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var e hold.Event
	if err := json.Unmarshal(data, &e); err != nil {
		return err
	}
	request, cancel := context.WithTimeout(ctx, time.Duration(ttl*float64(time.Second)))
	defer cancel()
	code, value := 403, any("forbidden")
	if h.allowed(request, q, e.Actor) && request.Err() == nil {
		publish()
		code, value = h.apply(request, q, e.Actor, e.Command)
	}
	body, err := json.Marshal(response(value))
	if err != nil {
		return err
	}
	_, err = h.db.ExecContext(ctx, `UPDATE shunt_control_requests SET code=$3, response=$4
		WHERE queue=$1 AND request=$2 AND code IS NULL`, key, data, code, body)
	return err
}
