package service

import (
	"strings"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
)

// evalPrefix marks the symbols that exist only for the eval endpoint.
const evalPrefix = "EVAL:"

// persistent reports whether a symbol keeps its state without a rule and
// across a restart. Nothing but the ticks themselves can rebuild the history
// of an EVAL: symbol, so its state exists from its first tick and is stored. A
// live symbol's state is rebuilt from the market and exists only while a rule
// names it.
//
// It is a property of the symbol. Where a tick came from plays no part here
// or anywhere else in the engine.
func persistent(symbol string) bool {
	return strings.HasPrefix(symbol, evalPrefix)
}

// snapshot is what a rule can read about a symbol at one tick.
type snapshot struct {
	price float64
	time  time.Time
}

// Value implements condition.Snapshot. Only the price exists so far; every
// other reference has no value, which makes its comparison false.
func (s *snapshot) Value(ref condition.Ref) (float64, bool) {
	if ref.Kind == condition.RefPrice {
		return s.price, true
	}
	return 0, false
}

// symbolState is everything the engine knows about one symbol.
type symbolState struct {
	name       string
	persistent bool

	// cur is the last accepted tick and prev the one before it. A symbol can
	// have state before its first tick (a rule names it) and after its first
	// tick has no previous one yet.
	prev, cur        snapshot
	hasPrev, hasTick bool

	// bindings are the stream rules on this symbol, in rule creation order,
	// which is the order alerts of one tick are written in.
	bindings []*binding

	// ready holds the candle intervals whose series can serve indicator
	// values. No series is built yet, so it stays empty and a rule that needs
	// one waits.
	ready map[string]struct{}

	// checked and checkedTime belong to batch validation: the time of this
	// symbol's latest tick in the batch numbered checked.
	checked     uint64
	checkedTime time.Time

	// dirty: the last tick changed since the last commit.
	dirty bool
}

// serves reports whether every series in needs is ready on this symbol.
func (s *symbolState) serves(needs []string) bool {
	for _, interval := range needs {
		if _, ok := s.ready[interval]; !ok {
			return false
		}
	}
	return true
}

// entry is one rule in the engine's rule table.
type entry struct {
	rule rule.Rule
	// cond is nil for a stored rule that no longer parses. Such a rule is
	// never evaluated but can still be deleted.
	cond *condition.Condition
	// needs are the candle intervals of the rule's indicators. The rule is
	// evaluated for a symbol only while all of them are ready there.
	needs []string
	// bindings has one element per symbol of a stream rule and is empty for
	// every other rule.
	bindings []*binding
	// deleted keeps a binding that is still in the write set from being saved
	// after its rule is gone.
	deleted bool
}

// binding is the state of one rule on one symbol.
type binding struct {
	rule   *entry
	symbol *symbolState

	// active is the fire bit: the condition was true at the last evaluation.
	// A rule fires only when the bit is clear, and false clears it.
	active bool
	// seen says the binding has been evaluated before. Until then it has no
	// previous snapshot, whatever ticks the symbol had for other rules.
	seen bool
	// fires counts the firings; the alert ID is derived from it.
	fires int64

	// dirty: the state changed since the last commit.
	dirty bool
}

// seriesNeeded returns the distinct candle intervals of the condition's
// indicators.
func seriesNeeded(c *condition.Condition) []string {
	var needs []string
	for _, operand := range c.Operands() {
		ind, ok := operand.(*condition.Indicator)
		if !ok {
			continue
		}
		seen := false
		for _, interval := range needs {
			seen = seen || interval == ind.Interval
		}
		if !seen {
			needs = append(needs, ind.Interval)
		}
	}
	return needs
}
