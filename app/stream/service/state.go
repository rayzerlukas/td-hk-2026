package service

import (
	"strings"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/app/stream"
)

// persistent reports whether a symbol keeps its state without a rule and
// across a restart. Nothing but the ticks themselves can rebuild the history
// of an EVAL: symbol, so its state exists from its first tick and is stored. A
// live symbol's state is rebuilt from the market and exists only while a rule
// names it.
//
// It is a property of the symbol. Where a tick came from plays no part here
// or anywhere else in the engine.
func persistent(symbol string) bool {
	return strings.HasPrefix(symbol, stream.EvalPrefix)
}

// snapshot is the price of a symbol at one tick.
type snapshot struct {
	price float64
	time  time.Time
}

// symbolState is everything the engine knows about one symbol.
type symbolState struct {
	name       string
	persistent bool

	// cur is the last tick that carried a price and prev the one before it.
	// A symbol can have state before its first tick (a rule names it) and
	// after its first tick has no previous one yet.
	prev, cur        snapshot
	hasPrev, hasTick bool
	// minute is the candle time of cur: the latest the symbol has seen. A
	// tick for an older one is a correction of a closed candle, not a price.
	minute time.Time

	// event numbers the ticks and corrections the symbol has handled. The
	// previous snapshot of an event differs from the current one only in
	// what that event changed: priced is the event on which the price last
	// moved, and every indicator output carries the event of its last change.
	event, priced uint64

	// series are the symbol's candles, one per interval in use.
	series []*series
	// outputs indexes the indicator outputs that rules on this symbol read
	// by the key of the operand's Ref.
	outputs map[string]*output

	// bindings are the stream rules on this symbol, in rule creation order,
	// which is the order alerts of one tick are written in.
	bindings []*binding

	// checked and checkedTime belong to batch validation: the time of this
	// symbol's latest tick in the batch numbered checked.
	checked     uint64
	checkedTime time.Time

	// dirty: the last tick changed since the last commit.
	dirty bool
}

// currentView is a symbol as a rule reads it after the event being handled.
// It is the symbol's state under another type, so that making the view
// allocates nothing.
type currentView symbolState

// Value implements condition.Snapshot.
func (v *currentView) Value(ref condition.Ref) (float64, bool) {
	switch ref.Kind {
	case condition.RefPrice:
		return v.cur.price, true
	case condition.RefIndicator:
		if o := v.outputs[ref.Key]; o != nil {
			return o.cur, o.has
		}
	}
	return 0, false
}

// previousView is a symbol as it was just before the event being handled:
// what the event changed reads as it was, everything else as it is. A
// candle closes on few ticks, so on most ticks only the price differs.
type previousView symbolState

// Value implements condition.Snapshot.
func (v *previousView) Value(ref condition.Ref) (float64, bool) {
	switch ref.Kind {
	case condition.RefPrice:
		if v.priced == v.event {
			return v.prev.price, true
		}
		return v.cur.price, true
	case condition.RefIndicator:
		if o := v.outputs[ref.Key]; o != nil {
			if o.changed == v.event {
				return o.prev, o.had
			}
			return o.cur, o.has
		}
	}
	return 0, false
}

// entry is one rule in the engine's rule table.
type entry struct {
	rule rule.Rule
	// cond is nil for a stored rule that no longer parses. Such a rule is
	// never evaluated but can still be deleted.
	cond *condition.Condition
	// uses are the rule's indicator operands, resolved.
	uses []use
	// bindings has one element per symbol of a stream rule and is empty for
	// every other rule.
	bindings []*binding
	// newsSeen holds, per symbol of a news rule, the ids of the items of the
	// last delivery that the rule has alerted on. It only keeps a repeated
	// delivery out of the write set; the alert ID is what makes an item
	// alert once.
	newsSeen map[string]map[string]struct{}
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

	// series are the candle series of the symbol that the rule's indicators
	// are computed on.
	series []*series

	// dirty: the state changed since the last commit.
	dirty bool
}

// ready reports whether every series the rule reads on this symbol can
// serve it. Not ready is not false: a rule whose inputs are still loading is
// not evaluated at all.
func (b *binding) ready() bool {
	for _, sr := range b.series {
		if !sr.ready {
			return false
		}
	}
	return true
}

// corrected reports whether a late price changed a candle the rule reads on
// the symbol's event numbered event.
func (b *binding) corrected(event uint64) bool {
	for _, sr := range b.series {
		if sr.corrected == event {
			return true
		}
	}
	return false
}
