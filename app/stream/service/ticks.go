package service

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/alert"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/app/stream"
	streamrepo "github.com/rayzerlukas/td-hk-2026/app/stream/repository"
	"github.com/rayzerlukas/td-hk-2026/pkg/rfc3339"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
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
// accepted price. An equal time is in order. Only the moment of the price is
// checked: a candle minute may be older than the one before it, which makes
// the tick a correction. It changes nothing a rule can see, so a rejected
// batch leaves the engine as it was.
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
	at := t.CandleTime()
	if s.hasTick && at.Before(s.minute) {
		e.correct(s, t, at)
		return
	}

	s.event++
	if s.hasTick {
		s.prev, s.hasPrev = s.cur, true
	}
	s.cur, s.hasTick = snapshot{price: t.Price, time: t.Time}, true
	s.priced = s.event
	// Whatever candle this tick closes got its close from the tick before.
	closedBy := s.minute
	s.minute = at
	if s.persistent && !s.dirty {
		s.dirty = true
		e.pending.symbols = append(e.pending.symbols, s)
	}
	for _, sr := range s.series {
		if k, ok := sr.builder.Add(at, t.Price); ok {
			e.closeCandle(s, sr, closed{start: k.Start.UnixNano(), close: k.Close, minute: closedBy.UnixNano()})
		}
	}

	// The interfaces are built once per tick, from pointers, so evaluating a
	// rule allocates nothing. Without a previous tick prev stays a nil
	// interface, which is how Eval recognises a first evaluation.
	var prev condition.Snapshot
	if s.hasPrev {
		prev = (*previousView)(s)
	}
	var cur condition.Snapshot = (*currentView)(s)

	for _, b := range s.bindings {
		// Not ready is not false: a rule whose inputs are still loading is
		// left exactly as it is. Evaluating it now would read the missing
		// input as false, clear a set fire bit and fire a second time later.
		if !b.ready() {
			continue
		}
		e.evaluate(b, prev, cur, t.Time)
	}
}

// closeCandle takes a candle that a series' builder has closed.
func (e *Engine) closeCandle(s *symbolState, sr *series, k closed) {
	if n := len(sr.candles); n > 0 && k.start <= sr.candles[n-1].start {
		// The ring already has this candle: it came with the history, after
		// which more prices for it arrived. They are newer than the API's
		// close, so the candle is corrected rather than added twice.
		if !sr.amend(k.start, k.close, k.minute) {
			return
		}
		if sr.ready {
			sr.replayAll(s.event)
		}
	} else {
		sr.add(k, s.event)
	}
	e.store(s, sr, k.start, k.close)
}

// store puts a closed or corrected candle of a persistent symbol into the
// write set. A live series is rebuilt from the market after a restart and is
// never stored.
func (e *Engine) store(s *symbolState, sr *series, start int64, price float64) {
	if !s.persistent {
		return
	}
	e.pending.candles = append(e.pending.candles, streamrepo.Candle{
		Symbol:   s.name,
		Interval: sr.interval.Name,
		Start:    storage.FromUnixNano(start),
		Close:    price,
	})
}

// correct handles a tick for a candle minute that is older than the latest
// one its symbol has seen. Such a tick is not a price: the symbol's price
// and its previous price stay as they are. It is the new close of the
// closed candles it falls into, unless a price of a later minute already
// closed them. If that changes a candle, the indicators on it are rebuilt
// and the rules that read them are evaluated: for them this is an event on
// which the indicators moved and the price did not.
func (e *Engine) correct(s *symbolState, t *stream.Tick, at time.Time) {
	changed := false
	for _, sr := range s.series {
		// The candle a series is still building needs no look: its last
		// price is from the symbol's latest minute, which is a later one.
		start := sr.interval.Start(at).UnixNano()
		if !sr.amend(start, t.Price, at.UnixNano()) {
			continue
		}
		if !changed {
			changed = true
			s.event++
		}
		sr.corrected = s.event
		// The indicators of a series that is not ready are rebuilt from
		// the corrected ring when its history arrives.
		if sr.ready {
			sr.replayAll(s.event)
		}
		e.store(s, sr, start, t.Price)
	}
	if !changed {
		return
	}

	var (
		prev condition.Snapshot = (*previousView)(s)
		cur  condition.Snapshot = (*currentView)(s)
	)
	for _, b := range s.bindings {
		// A rule that reads none of the corrected candles sees nothing new.
		// Evaluating it would let a rule on the price alone fire on an event
		// that is not a price.
		if !b.corrected(s.event) || !b.ready() {
			continue
		}
		e.evaluate(b, prev, cur, t.Time)
	}
}

// evaluate checks one rule on its symbol and records what changed: a
// firing with its alert, a clearing, or the first evaluation. at is the
// alert's triggered_at.
func (e *Engine) evaluate(b *binding, prev, cur condition.Snapshot, at time.Time) {
	// A rule never sees a tick from before its own first evaluation, so a
	// crossing cannot fire on a tick the rule did not watch from.
	if !b.seen {
		prev = nil
	}
	holds := b.rule.cond.Eval(prev, cur)
	switch {
	case holds && !b.active:
		b.active = true
		b.fires++
		e.pending.alerts = append(e.pending.alerts, alert.Alert{
			ID:          alertID(b.rule.rule.ID, b.symbol.name, b.fires),
			UserID:      b.rule.rule.UserID,
			RuleID:      b.rule.rule.ID,
			Symbol:      b.symbol.name,
			TriggeredAt: at,
			DetectedAt:  e.now(),
			Values:      b.rule.cond.Values(cur),
		})
	case !holds && b.active:
		// False after true re-arms the rule.
		b.active = false
	case b.seen:
		// The common case: nothing changed, nothing to write.
		return
	}
	b.seen = true
	if !b.dirty {
		b.dirty = true
		e.pending.bindings = append(e.pending.bindings, b)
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
