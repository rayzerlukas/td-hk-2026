// Package alert holds the alert model shared by the engine that creates alerts
// and the API that lists them.
package alert

import "time"

// Alert is one firing of a rule for one symbol.
type Alert struct {
	// ID is derived from the rule, the symbol and the rule's fire counter, so
	// the same firing always has the same ID.
	ID     string
	UserID string
	RuleID string
	Symbol string
	// TriggeredAt is the time of the tick or candle that fired the rule.
	TriggeredAt time.Time
	// DetectedAt is when the engine noticed it.
	DetectedAt time.Time
	// Values holds the operand values at the moment of firing, by operand label.
	Values map[string]float64
}
