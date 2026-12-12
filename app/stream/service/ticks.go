package service

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/alert"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/app/stream"
	"github.com/rayzerlukas/td-hk-2026/pkg/rfc3339"
)

// tickBatch is a batch of ticks that is applied as a whole or not at all.
type tickBatch []stream.Tick

func (b tickBatch) apply(e *Engine) reply {
	if err := e.submit(b); err != nil {
		return reply{err: err}
	}
	return reply{accepted: len(b)}
}

// submit applies the batch if all of it is in order. The nil it returns on
// success is a nil *stream.TickError, not a nil error.
func (e *Engine) submit(ticks []stream.Tick) *stream.TickError {
	if err := e.check(ticks); err != nil {
		return err
	}
	for i := range ticks {
		e.tick(&ticks[i])
	}
	return nil
}

// tracked returns the state a tick for symbol goes to, or false when the
// tick is to be ignored: a live symbol that no rule names has no state.
func (e *Engine) tracked(symbol string) (s *symbolState, ok bool) {
	if s = e.symbols[symbol]; s != nil {
		return s, true
	}
	return nil, persistent(symbol)
}

// check verifies that, per symbol, no tick is earlier than the one before
// it: the previous tick of the symbol in this batch, or else the symbol's last
// accepted tick. An equal time is in order. It changes nothing a rule can
// see, so a rejected batch leaves the engine as it was.
func (e *Engine) check(ticks []stream.Tick) *stream.TickError {
	e.batch++
	// A symbol that gets its state from this very batch has nowhere to keep
	// its latest time yet. That happens once per symbol, so the map is made
	// only then.
	var fresh map[string]time.Time
	for i := range ticks {
		t := &ticks[i]
		s, ok := e.tracked(t.Symbol)
		if !ok {
			continue
		}
		var (
			last    time.Time
			hasLast bool
		)
		switch {
		case s == nil:
			last, hasLast = fresh[t.Symbol]
		case s.checked == e.batch:
			last, hasLast = s.checkedTime, true
		default:
			last, hasLast = s.cur.time, s.hasTick
		}
		if hasLast && t.Time.Before(last) {
			return &stream.TickError{
				Index:   i,
				Message: t.Symbol + " timestamp " + rfc3339.Format(t.Time) + " is before the previous tick",
			}
		}
		if s == nil {
			if fresh == nil {
				fresh = map[string]time.Time{}
			}
			fresh[t.Symbol] = t.Time
		} else {
			s.checked, s.checkedTime = e.batch, t.Time
		}
	}
	return nil
}

// tick moves one symbol forward by one tick and evaluates its rules.
func (e *Engine) tick(t *stream.Tick) {
	s, ok := e.tracked(t.Symbol)
	if !ok {
		return
	}
	if s == nil {
		s = e.addSymbol(t.Symbol)
	}
	if s.hasTick {
		s.prev, s.hasPrev = s.cur, true
	}
	s.cur, s.hasTick = snapshot{price: t.Price, time: t.Time}, true
	if s.persistent && !s.dirty {
		s.dirty = true
		e.pending.symbols = append(e.pending.symbols, s)
	}

	// The interfaces are built once per tick, from pointers, so evaluating a
	// rule allocates nothing. Without a previous tick prev stays a nil
	// interface, which is how Eval recognises a first evaluation.
	var prev condition.Snapshot
	if s.hasPrev {
		prev = &s.prev
	}
	var cur condition.Snapshot = &s.cur

	for _, b := range s.bindings {
		// Not ready is not false: a rule whose inputs are still loading is
		// left exactly as it is. Evaluating it now would read the missing
		// input as false, clear a set fire bit and fire a second time later.
		if !s.serves(b.rule.needs) {
			continue
		}
		// A rule never sees a tick from before its own first evaluation, so
		// a crossing cannot fire on a tick the rule did not watch from.
		before := prev
		if !b.seen {
			before = nil
		}
		holds := b.rule.cond.Eval(before, cur)
		switch {
		case holds && !b.active:
			b.active = true
			b.fires++
			e.pending.alerts = append(e.pending.alerts, alert.Alert{
				ID:          alertID(b.rule.rule.ID, s.name, b.fires),
				UserID:      b.rule.rule.UserID,
				RuleID:      b.rule.rule.ID,
				Symbol:      s.name,
				TriggeredAt: t.Time,
				DetectedAt:  e.now(),
				Values:      b.rule.cond.Values(cur),
			})
		case !holds && b.active:
			// False after true re-arms the rule.
			b.active = false
		case b.seen:
			// The common case: nothing changed, nothing to write.
			continue
		}
		b.seen = true
		if !b.dirty {
			b.dirty = true
			e.pending.bindings = append(e.pending.bindings, b)
		}
	}
}

// alertIDHexLen is the number of hex characters of the hash kept in an alert
// ID: 80 bits, far beyond any chance of two firings sharing an ID.
const alertIDHexLen = 20

// alertID derives the ID of a firing from what identifies it: the rule, the
// symbol and which firing of that pair it is. The same firing always gets the
// same ID, so writing it twice cannot create a second alert.
func alertID(ruleID, symbol string, fires int64) string {
	sum := sha256.Sum256([]byte(ruleID + "\x00" + symbol + "\x00" + strconv.FormatInt(fires, 10)))
	return "a_" + hex.EncodeToString(sum[:])[:alertIDHexLen]
}
