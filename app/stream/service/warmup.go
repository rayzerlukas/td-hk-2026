package service

import (
	"context"

	"github.com/rayzerlukas/td-hk-2026/pkg/candle"
)

// warmupCall is one call owed to the function registered with
// OnWarmupNeeded.
type warmupCall struct {
	symbol, interval string
	bars             int
}

// OnWarmupNeeded registers fn, which the engine asks for the history of a
// live series: bars is how many closed candles the series wants, and 0 says
// the series is gone and nothing is wanted any more. The answer comes back
// through Warm. A series asks when a rule first needs it (also at Load),
// when a rule needs more history than it has, and after Rewarm; until the
// answer the rules that read it are not evaluated.
//
// Register before Load. fn is called on the engine goroutine, after the
// commit of the group that raised the need, and must not block. Without a
// registered function live indicator rules are never evaluated.
func (e *Engine) OnWarmupNeeded(fn func(symbol, interval string, bars int)) {
	e.onWarmup = fn
}

// askWarmup notes that a live series needs its history.
func (e *Engine) askWarmup(s *symbolState, sr *series) {
	if e.onWarmup == nil {
		if !sr.unserved {
			sr.unserved = true
			e.log.Warn("nothing is registered to warm up live candle series; the rules on this one are not evaluated",
				"symbol", s.name, "interval", sr.interval.Name)
		}
		return
	}
	e.warmups = append(e.warmups, warmupCall{symbol: s.name, interval: sr.interval.Name, bars: sr.capacity})
}

// cancelWarmup notes that a live series is gone, so that a fetch for it
// that keeps failing is not retried for ever.
func (e *Engine) cancelWarmup(s *symbolState, sr *series) {
	if e.onWarmup != nil {
		e.warmups = append(e.warmups, warmupCall{symbol: s.name, interval: sr.interval.Name})
	}
}

// publishWarmups makes the calls that were noted, in the order they arose.
func (e *Engine) publishWarmups() {
	for _, call := range e.warmups {
		e.onWarmup(call.symbol, call.interval, call.bars)
	}
	e.warmups = e.warmups[:0]
}

// warm delivers the history of a live series.
type warm struct {
	symbol, interval string
	bars             []candle.Candle
	noData           bool
}

func (m warm) apply(e *Engine) reply {
	s := e.symbols[m.symbol]
	// A persistent symbol has no history but its own ticks.
	if s == nil || s.persistent {
		return reply{}
	}
	sr := s.seriesFor(m.interval)
	if sr == nil {
		// The last rule that read the series was deleted meanwhile.
		return reply{}
	}
	if m.noData {
		e.log.Info("the API has no history for a live candle series; its indicators start from the engine's own candles",
			"symbol", m.symbol, "interval", m.interval)
	}
	sr.merge(m.bars)
	// The values are set without an event: the rules were not evaluated
	// while the series was not ready, so there is no previous value that a
	// crossing could be measured from.
	sr.replayAll(0)
	e.setReady(sr, true)
	return reply{}
}

// Warm merges history into a live series and marks it ready: from the next
// tick on, the rules that read it are evaluated. bars are closed candles,
// oldest first. noData says the API has no history for this symbol and
// interval: the series becomes ready with what the engine built itself. A
// series that no longer exists is left alone.
func (e *Engine) Warm(ctx context.Context, symbol, interval string, bars []candle.Candle, noData bool) error {
	_, err := e.send(ctx, warm{symbol: symbol, interval: interval, bars: bars, noData: noData})
	return err
}

// rewarm makes every live series wait for its history again.
type rewarm struct{}

func (rewarm) apply(e *Engine) reply {
	for _, s := range e.symbols {
		if s.persistent {
			continue
		}
		for _, sr := range s.series {
			// Not ready is not false: the fire bits stay as they are until
			// the history is back.
			e.setReady(sr, false)
			e.askWarmup(s, sr)
		}
	}
	return reply{}
}

// Rewarm marks every live series not ready and asks for its history again.
// It is for the moment the price stream is connected again: candles may have
// closed while it was down, and only the API has them.
func (e *Engine) Rewarm(ctx context.Context) error {
	_, err := e.send(ctx, rewarm{})
	return err
}

// SeriesStats returns how many candle series the engine has and how many of
// them are ready; the others wait for their history. It may be called from
// any goroutine.
func (e *Engine) SeriesStats() (total, ready int) {
	return int(e.seriesTotal.Load()), int(e.seriesReady.Load())
}
