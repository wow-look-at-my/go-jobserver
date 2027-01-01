// Persisted runtime scheduler limit overrides in the SQLite meta table.

package jobserver

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

const metaSchedulerLimits = "scheduler_limits"

// loadLimitsLocked reads persisted scheduler limit overrides from meta. Caller holds s.mu for writing.
func (s *Store) loadLimitsLocked() error {
	var raw string
	err := s.db.QueryRow(`SELECT value FROM meta WHERE key = ?`, metaSchedulerLimits).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		s.limits = SchedulerOverrides{}
		return nil
	}
	if err != nil {
		return err
	}
	if raw == "" {
		s.limits = SchedulerOverrides{}
		return nil
	}
	var ov SchedulerOverrides
	if err := json.Unmarshal([]byte(raw), &ov); err != nil {
		return fmt.Errorf("jobserver: decode %s: %w", metaSchedulerLimits, err)
	}
	if err := ov.validate(); err != nil {
		return fmt.Errorf("jobserver: %s: %w", metaSchedulerLimits, err)
	}
	s.limits = ov.clone()
	return nil
}

// SchedulerLimits returns the persisted runtime limit overrides.
func (s *Store) SchedulerLimits() SchedulerOverrides {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.limits.clone()
}

// SetSchedulerLimits persists active runtime limit overrides to the meta table,
// deleting the row when all overrides are cleared.
func (s *Store) SetSchedulerLimits(ov SchedulerOverrides) error {
	if err := ov.validate(); err != nil {
		return err
	}
	ov = ov.clone()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		return fmt.Errorf("jobserver: store is closed")
	}
	err := s.inTx(func(tx *sql.Tx) error {
		if ov.Empty() {
			_, err := tx.Exec(`DELETE FROM meta WHERE key = ?`, metaSchedulerLimits)
			return err
		}
		data, err := json.Marshal(ov)
		if err != nil {
			return err
		}
		_, err = tx.Exec(`INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)`, metaSchedulerLimits, string(data))
		return err
	})
	if err != nil {
		return err
	}
	s.limits = ov
	s.bump()
	return nil
}
