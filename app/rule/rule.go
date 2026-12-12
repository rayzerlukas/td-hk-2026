// Package rule holds a trader's alert rule as the rest of the engine sees it.
package rule

import (
	"encoding/json"
	"time"
)

// Rule is a trader's rule as stored.
type Rule struct {
	ID      string // "r_" + 16 hex characters
	UserID  string
	Name    string
	Symbols []string
	// Condition is kept as the validated JSON rather than a parsed tree so that
	// GET returns exactly what was accepted.
	Condition json.RawMessage // compact JSON exactly as validated
	CreatedAt time.Time       // UTC
}
