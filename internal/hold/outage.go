package hold

import (
	"crypto/rand"
	"time"
)

// Outage records distinct staging groups for one configured signal.
type Outage struct {
	RetryAt time.Time `json:"retry_at,omitzero"`

	ID       string          `json:"id"`
	Signal   string          `json:"signal"`
	Attempts map[string]bool `json:"attempts"`
	Until    time.Time       `json:"until,omitzero"`
	Probe    string          `json:"probe,omitempty"`
}

// Budget serializes probe reservations and observations with lease changes.
// An empty result reserves the next attempt before any staging push.
func (s *Store) Budget(q Queue, signal, branch, result string, now time.Time) (bool, error) {
	return s.GroupBudget(q, signal, branch, branch, result, now)
}

func (s *Store) GroupBudget(q Queue, signal, branch, group, result string, now time.Time) (bool, error) {
	allowed := false
	err := s.access(q, true, func(b bucket) error {
		state, err := readState(b)
		if err != nil {
			return err
		}
		o := state.Outage
		switch result {
		case "":
			if o == nil || o.Until.IsZero() {
				allowed = true
				return nil
			}
			if now.Before(o.Until) || o.Signal != signal || o.Probe != "" {
				return nil
			}
			allowed = true
			o.Probe, o.Until = branch, now.Add(s.Cooldown)
		case "retired":
			if o == nil || o.Signal != signal || o.Probe != branch {
				return nil
			}
			o.Probe = ""
		case "infrastructure_error":
			if signal == "" || s.InfraThreshold < 2 || s.Cooldown <= 0 {
				return ErrInvalid
			}
			if o == nil || o.Signal != signal {
				o = &Outage{ID: rand.Text(), Signal: signal, Attempts: map[string]bool{}}
				state.Outage = o
			}
			if o.Probe != "" && o.Probe != branch {
				return nil
			}
			if len(o.Attempts) < s.InfraThreshold {
				o.Attempts[group] = true
				o.RetryAt = now.Add(s.Cooldown)
			}
			if len(o.Attempts) >= s.InfraThreshold {
				o.Until, o.Probe = now.Add(s.Cooldown), ""
			}
		case "success":
			if o == nil || o.Signal != signal || !o.Until.IsZero() && o.Probe != branch {
				return nil
			}
			state.Outage = nil
		default:
			return ErrInvalid
		}
		return put(b, "state", state)
	})
	return allowed, err
}
