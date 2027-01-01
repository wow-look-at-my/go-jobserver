// Runtime scheduler limit updates on the server.

package jobserver

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
)

// LimitsUpdate describes runtime changes to the scheduler's limit overrides.
// Unset fields keep their current state.
type LimitsUpdate struct {
	// MaxConcurrent sets the count cap override (>= 0; zero means unlimited).
	MaxConcurrent *int `json:"max_concurrent,omitempty"`
	// Budget sets the CPU budget override (>= 0; a value of zero means one per CPU).
	Budget *float64 `json:"budget,omitempty"`
	// DefaultCost sets the default CPU cost override (>= 0).
	DefaultCost *float64 `json:"default_cost,omitempty"`
	// Groups sets (>= 1) or clears (nil value) per-group limit overrides.
	Groups map[string]*int `json:"groups,omitempty"`
	// ClearMaxConcurrent clears the count cap override back to the declared default.
	ClearMaxConcurrent bool `json:"clear_max_concurrent,omitempty"`
	// ClearBudget clears the CPU budget override back to the declared default.
	ClearBudget bool `json:"clear_budget,omitempty"`
	// ClearDefaultCost clears the default CPU cost override back to the declared default.
	ClearDefaultCost bool `json:"clear_default_cost,omitempty"`
	// Reset clears every override (count cap, CPU budget, default cost and all groups) back to the declared defaults.
	Reset bool `json:"reset,omitempty"`
}

// validate checks every requested limit before any state is mutated.
func (u LimitsUpdate) validate() error {
	if u.ClearMaxConcurrent && u.MaxConcurrent != nil {
		return fmt.Errorf("%w: cannot both set and clear max_concurrent", ErrInvalidLimit)
	}
	if u.ClearBudget && u.Budget != nil {
		return fmt.Errorf("%w: cannot both set and clear budget", ErrInvalidLimit)
	}
	if u.ClearDefaultCost && u.DefaultCost != nil {
		return fmt.Errorf("%w: cannot both set and clear default_cost", ErrInvalidLimit)
	}
	if u.MaxConcurrent != nil && *u.MaxConcurrent < 0 {
		return fmt.Errorf("%w: count cap %d", ErrInvalidLimit, *u.MaxConcurrent)
	}
	if u.Budget != nil && invalidFloatLimit(*u.Budget) {
		return fmt.Errorf("%w: cpu budget %v", ErrInvalidLimit, *u.Budget)
	}
	if u.DefaultCost != nil && invalidFloatLimit(*u.DefaultCost) {
		return fmt.Errorf("%w: default cost %v", ErrInvalidLimit, *u.DefaultCost)
	}
	for name, limit := range u.Groups {
		if name == "" {
			return fmt.Errorf("%w: empty group name", ErrInvalidLimit)
		}
		if limit != nil && *limit < 1 {
			return fmt.Errorf("%w: group %q limit %d", ErrInvalidLimit, name, *limit)
		}
	}
	return nil
}

// UpdateLimits validates and applies runtime limit overrides atomically,
// persists them to the store when the server owns its scheduler, wakes the
// scheduler. It returns the updated SchedulerStatus.
func (s *Server) UpdateLimits(u LimitsUpdate) (SchedulerStatus, error) {
	if err := u.validate(); err != nil {
		return SchedulerStatus{}, err
	}
	s.limitsMu.Lock()
	defer s.limitsMu.Unlock()
	var (
		st  SchedulerStatus
		err error
	)
	if !s.sharedSched {
		next := s.sched.Overrides().apply(u)
		if err := s.store.SetSchedulerLimits(next); err != nil {
			return SchedulerStatus{}, err
		}
		st, err = s.sched.applyOverridesStatus(next)
	} else {
		st, err = s.sched.applyLimits(u)
	}
	if err != nil {
		return SchedulerStatus{}, err
	}
	s.Wake()
	return st, nil
}

// decodeLimitsRequest accepts either the standard wire envelope
// {"op":"limits","limits":{...}} or a flat LimitsUpdate JSON object.
func decodeLimitsRequest(body []byte) (Request, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return Request{Op: OpLimits}, nil
	}
	var raw map[string]json.RawMessage
	if err := decodeStrictJSON(trimmed, &raw); err != nil {
		return Request{}, err
	}
	if raw == nil {
		return Request{}, fmt.Errorf("go-jobserver: limits body must be a JSON object")
	}
	_, hasOp := raw["op"]
	_, hasLimits := raw["limits"]
	if hasOp || hasLimits {
		var req Request
		if err := decodeStrictJSON(trimmed, &req); err != nil {
			return Request{}, err
		}
		if req.Op != "" && req.Op != OpLimits {
			return Request{}, fmt.Errorf("go-jobserver: unexpected op %q for /api/limits", req.Op)
		}
		req.Op = OpLimits
		if hasLimits && !bytes.Equal(bytes.TrimSpace(raw["limits"]), []byte("null")) {
			var u LimitsUpdate
			if err := decodeStrictJSON(raw["limits"], &u); err != nil {
				return Request{}, err
			}
			req.Limits = &u
		}
		return req, nil
	}
	var u LimitsUpdate
	if err := decodeStrictJSON(trimmed, &u); err != nil {
		return Request{}, err
	}
	return Request{Op: OpLimits, Limits: &u}, nil
}

// decodeStrictJSON decodes one JSON value, rejecting unknown fields and trailing data.
func decodeStrictJSON(data []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		if err == nil {
			return fmt.Errorf("trailing data after JSON value")
		}
		return err
	}
	return nil
}
