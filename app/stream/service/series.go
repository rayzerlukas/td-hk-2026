package service

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/pkg/candle"
	"github.com/rayzerlukas/td-hk-2026/pkg/indicator"
)

const (
	// minRing is how many closed candles a series keeps at least: enough for
	// an exponential average of any usual period to have forgotten its seed.
	minRing = 500
	// ringPerWarmup is how many times its own warm-up an indicator gets as
	// history, for the same reason.
	ringPerWarmup = 10
	// maxRing bounds a series. It is also the most rows one /time_series
	// call returns, so a live series is always warmed by a single call.
	maxRing = 5000
)

// ringFor returns how many closed candles a live series keeps for an
// indicator that needs warmup closes before its first value.
func ringFor(warmup int) int {
	return min(maxRing, max(minRing, ringPerWarmup*warmup))
}

// closed is one closed candle of a series. Times are unix nanoseconds, which
// keeps the entry at three words: a long-lived symbol holds thousands.
type closed struct {
	start int64
	close float64
	// minute is the candle time of the price that is the close. A price
	// that arrives later for an older minute of the same candle is not its
	// close; one for the same or a later minute is.
	minute int64
}

// output is one line of an indicator on one symbol: its latest value and the
// one before, so that the previous snapshot is a view and not a copy.
type output struct {
	cur, prev float64
	// has says cur exists (the series is long enough); had says the same of prev.
	has, had bool
	// changed is the symbol's event number on which cur was last set from a
	// candle. Only while that event is being handled does the previous
	// snapshot differ from the current one.
	changed uint64
}

// calc is one indicator with one set of parameters on one series. Rules that
// read it, also through different outputs, share it.
type calc struct {
	id     string // name and parameters, see use.id
	def    indicator.Definition
	params indicator.Params
	run    indicator.Calculator
	warmup int
	// outs has one element per output of the definition and is never
	// reallocated: the symbol's index of outputs points into it.
	outs []output
	// refs are the Ref keys the outputs are indexed under; "" for an output
	// no rule reads.
	refs    []string
	scratch []float64
	// users counts the operands of bound rules that read this calculator.
	users int
}

// use is one indicator operand of a rule, resolved once when the rule enters
// the engine.
type use struct {
	ref      string // condition.Ref.Key of the operand
	interval candle.Interval
	// id is the indicator's name and parameters without the output: operands
	// with the same id on the same series are one calculation.
	id     string
	def    indicator.Definition
	params indicator.Params
	output int // index into def.Outputs
	warmup int
}

// compile resolves the indicator operands of a stream condition. An error
// means the condition names something this build cannot compute, which
// parsing has already excluded for a rule that was just validated.
func compile(c *condition.Condition) ([]use, error) {
	var uses []use
	for _, operand := range c.Operands() {
		ind, ok := operand.(*condition.Indicator)
		if !ok {
			continue
		}
		interval, ok := candle.Lookup(ind.Interval)
		if !ok {
			return nil, fmt.Errorf("indicator %s: no candles are built on interval %q", ind.Label(), ind.Interval)
		}
		def, ok := indicator.Lookup(ind.Name)
		if !ok {
			return nil, fmt.Errorf("indicator %s is not computed on the stream", ind.Label())
		}
		given := make(map[string]any, len(ind.Params))
		var id strings.Builder
		id.WriteString(ind.Name)
		for _, p := range ind.Params {
			given[p.Name] = p.Value
			id.WriteString("|" + p.Name + "=" + p.Value)
		}
		params, err := def.Resolve(given)
		if err != nil {
			return nil, fmt.Errorf("indicator %s: %w", ind.Label(), err)
		}
		output := slices.Index(def.Outputs, ind.Output)
		if output < 0 {
			return nil, fmt.Errorf("indicator %s has no output %q", ind.Label(), ind.Output)
		}
		ref, _ := ind.Ref()
		uses = append(uses, use{
			ref:      ref.Key,
			interval: interval,
			id:       id.String(),
			def:      def,
			params:   params,
			output:   output,
			warmup:   def.New(params).Warmup(),
		})
	}
	return uses, nil
}

// series is the candles of one symbol on one interval and the indicators
// computed on them.
type series struct {
	interval candle.Interval
	builder  *candle.Builder
	// candles are the closed candles, oldest first. Only the last capacity
	// of them count (see window); older ones wait to be cut off in one go.
	candles  []closed
	capacity int
	calcs    []*calc
	// ready is false while a live series waits for its history. Its rules
	// are then not evaluated at all.
	ready bool
	// corrected is the symbol's event number on which a closed candle of
	// this series was last changed by a late price.
	corrected uint64
	// unserved: it has been logged that nothing warms this series.
	unserved bool
}

func newSeries(interval candle.Interval) *series {
	return &series{interval: interval, builder: candle.NewBuilder(interval)}
}

// window returns the candles that count: the newest capacity.
func (sr *series) window() []closed {
	if over := len(sr.candles) - sr.capacity; over > 0 {
		return sr.candles[over:]
	}
	return sr.candles
}

// push appends a closed candle. The candles beyond the capacity are cut off
// only when there are as many of them again, so appending moves memory once
// per capacity candles and not once per candle.
func (sr *series) push(k closed) {
	if len(sr.candles) >= 2*sr.capacity {
		n := copy(sr.candles, sr.window())
		sr.candles = sr.candles[:n]
	}
	sr.candles = append(sr.candles, k)
}

// find returns the calculator with the given id, or nil.
func (sr *series) find(id string) *calc {
	for _, c := range sr.calcs {
		if c.id == id {
			return c
		}
	}
	return nil
}

// add takes a candle the builder has closed: it joins the ring and, on a
// series that is ready, moves every indicator one step. event is the
// symbol's event number, which marks the outputs that changed.
func (sr *series) add(k closed, event uint64) {
	sr.push(k)
	if !sr.ready {
		// The indicators of a series that waits for its history are rebuilt
		// from the whole ring when the history arrives.
		return
	}
	for _, c := range sr.calcs {
		if !c.run.Update(k.close, c.scratch) {
			continue
		}
		for i := range c.outs {
			o := &c.outs[i]
			o.prev, o.had = o.cur, o.has
			o.cur, o.has = c.scratch[i], finite(c.scratch[i])
			o.changed = event
		}
	}
}

// finite reports whether v is a number an alert can carry. An indicator can
// leave the numbers (roc from a price of zero divides by it); such a value
// does not exist, which makes its comparisons false.
func finite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

// amend gives the closed candle that starts at start a new close from a
// price of the candle time minute, and reports whether the close changed.
// The candle is left alone if a price of a later minute already closed it,
// and a candle that is not in the ring (never built, or dropped from it)
// cannot be amended.
func (sr *series) amend(start int64, price float64, minute int64) bool {
	w := sr.window()
	i := sort.Search(len(w), func(i int) bool { return w[i].start >= start })
	if i == len(w) || w[i].start != start || minute < w[i].minute {
		return false
	}
	w[i].minute = minute
	if w[i].close == price {
		return false
	}
	w[i].close = price
	return true
}

// replay rebuilds c from the candles of the series. With event 0 the outputs
// simply take their new values; with a symbol's event number the values they
// had become the previous ones of that event, so that a crossing caused by a
// corrected candle is seen.
//
// A calculator that was fed candle by candle and one rebuilt by replay agree
// exactly while the series is shorter than its ring. Beyond that the replayed
// one starts from a later candle, and an exponential average of period p
// differs by its seed's weight after capacity candles: at most
// (1-1/p)^capacity of the difference between two seeds for the slowest
// (Wilder's, in rsi), which is below 1e-15 for periods up to 14 on a ring of
// 500, below 1e-4 for any period whose ring is not capped (ten warm-ups), and
// up to 2e-3 for the longest period there is (800) on the capped ring.
func (sr *series) replay(c *calc, event uint64) {
	c.run = c.def.New(c.params)
	ok := false
	for _, k := range sr.window() {
		ok = c.run.Update(k.close, c.scratch)
	}
	for i := range c.outs {
		o := &c.outs[i]
		o.prev, o.had = o.cur, o.has
		o.cur, o.has = 0, ok && finite(c.scratch[i])
		if o.has {
			o.cur = c.scratch[i]
		}
		o.changed = event
	}
}

// replayAll rebuilds every indicator of the series, see replay.
func (sr *series) replayAll(event uint64) {
	for _, c := range sr.calcs {
		sr.replay(c, event)
	}
}

// merge puts the history the API has (closed candles, oldest first) under
// the candles the engine closed itself. The API's candles come first, then
// the engine's own that start after the last of them; for a candle both
// have, the API's close wins, because the API's candles are what the
// indicator values are compared with.
func (sr *series) merge(api []candle.Candle) {
	if open, building := sr.builder.Open(); building && len(api) > 0 {
		n := len(api)
		if !api[n-1].Start.Before(open.Start) {
			// The API has the candle being built as a closed one, and maybe
			// candles after it: no tick arrived to close it, because the
			// stream was down or the symbol quiet. A builder still holding it
			// would close it again with the last price it saw, which after a
			// gap is not the close. A price that still comes in for the
			// candle corrects it when the builder closes it a second time.
			sr.builder = candle.NewBuilder(sr.interval)
		} else {
			// The candle being built is the builder's to close: it sees
			// every price that still comes in for it.
			for n > 0 && !api[n-1].Start.Before(open.Start) {
				n--
			}
			api = api[:n]
		}
	}

	own := sr.window()
	merged := make([]closed, 0, len(api)+len(own))
	i := 0
	for _, bar := range api {
		start := bar.Start.UnixNano()
		if n := len(merged); n > 0 && start <= merged[n-1].start {
			continue
		}
		// What is known about an API candle is only its close, which is a
		// price of its last minute: only a late price of that minute may
		// correct it, unless the engine saw the candle too and knows which
		// minute its last price was from.
		minute := start + int64(sr.interval.Duration-time.Minute)
		for i < len(own) && own[i].start < start {
			i++
		}
		if i < len(own) && own[i].start == start {
			minute = own[i].minute
		}
		merged = append(merged, closed{start: start, close: bar.Close, minute: minute})
	}
	for ; i < len(own); i++ {
		if n := len(merged); n == 0 || own[i].start > merged[n-1].start {
			merged = append(merged, own[i])
		}
	}
	sr.candles = merged
}

// seriesFor returns the symbol's series on the interval called name, or nil.
func (s *symbolState) seriesFor(name string) *series {
	for _, sr := range s.series {
		if sr.interval.Name == name {
			return sr
		}
	}
	return nil
}

// addSeries gives a symbol a series on interval. The series of a persistent
// symbol consists of what its ticks built and nothing else, so it is ready
// from the start and keeps the longest ring there is: what it drops can
// never be had again, and a restart loads exactly as much as the running
// engine held. A live series starts without history and not ready.
func (e *Engine) addSeries(s *symbolState, interval candle.Interval) *series {
	sr := newSeries(interval)
	if s.persistent {
		sr.capacity, sr.ready = maxRing, true
		e.seriesReady.Add(1)
	}
	e.seriesTotal.Add(1)
	s.series = append(s.series, sr)
	return sr
}

// setReady changes whether a series can serve its rules.
func (e *Engine) setReady(sr *series, ready bool) {
	switch {
	case ready && !sr.ready:
		e.seriesReady.Add(1)
	case !ready && sr.ready:
		e.seriesReady.Add(-1)
	}
	sr.ready = ready
}

// attach connects a binding to the series and calculators its rule reads,
// creating the ones that do not exist yet.
func (e *Engine) attach(b *binding) {
	s := b.symbol
	for i := range b.rule.uses {
		u := &b.rule.uses[i]
		sr := s.seriesFor(u.interval.Name)
		if sr == nil {
			sr = e.addSeries(s, u.interval)
		}
		if !slices.Contains(b.series, sr) {
			b.series = append(b.series, sr)
		}
		c := sr.find(u.id)
		if c == nil {
			c = &calc{
				id:      u.id,
				def:     u.def,
				params:  u.params,
				run:     u.def.New(u.params),
				warmup:  u.warmup,
				outs:    make([]output, len(u.def.Outputs)),
				refs:    make([]string, len(u.def.Outputs)),
				scratch: make([]float64, len(u.def.Outputs)),
			}
			sr.calcs = append(sr.calcs, c)
			e.start(s, sr, c)
		}
		c.users++
		if c.refs[u.output] == "" {
			c.refs[u.output] = u.ref
			if s.outputs == nil {
				s.outputs = map[string]*output{}
			}
			s.outputs[u.ref] = &c.outs[u.output]
		}
	}
}

// start gives a new calculator its history. On a series that has it, the
// ring is replayed. A live series that has none yet, or less than this
// indicator needs, asks for it and is not ready until it arrives.
func (e *Engine) start(s *symbolState, sr *series, c *calc) {
	if s.persistent {
		sr.replay(c, 0)
		return
	}
	if need := ringFor(c.warmup); need > sr.capacity {
		sr.capacity = need
		e.setReady(sr, false)
		e.askWarmup(s, sr)
		return
	}
	if sr.ready {
		sr.replay(c, 0)
	}
}

// detach undoes attach for a binding that leaves its symbol. A calculator
// nobody reads any more is dropped, and so is a live series without
// calculators: the market can rebuild it. The series of a persistent symbol
// stays, because only its own ticks could.
func (e *Engine) detach(b *binding) {
	s := b.symbol
	for i := range b.rule.uses {
		u := &b.rule.uses[i]
		sr := s.seriesFor(u.interval.Name)
		c := sr.find(u.id)
		c.users--
		if c.users > 0 {
			continue
		}
		for _, ref := range c.refs {
			if ref != "" {
				delete(s.outputs, ref)
			}
		}
		sr.calcs = slices.DeleteFunc(sr.calcs, func(other *calc) bool { return other == c })
		if len(sr.calcs) > 0 || s.persistent {
			continue
		}
		s.series = slices.DeleteFunc(s.series, func(other *series) bool { return other == sr })
		e.setReady(sr, false)
		e.seriesTotal.Add(-1)
		e.cancelWarmup(s, sr)
	}
	b.series = nil
}
