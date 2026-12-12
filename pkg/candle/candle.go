// Package candle builds fixed-interval candles from the ticks of one symbol.
// It reads no clock: a candle closes only when a tick of a later candle
// arrives, so live ticks and replayed ticks produce the same candles.
package candle

import "time"

// Interval is a fixed-length candle size aligned to the UTC epoch.
type Interval struct {
	Name     string // "1min", "5min", "15min", "30min", "1h"
	Duration time.Duration
}

// intervals are the names the rule language accepts for stream indicators.
// Every duration is a whole number of seconds that divides a day, which Start
// relies on.
var intervals = []Interval{
	{Name: "1min", Duration: time.Minute},
	{Name: "5min", Duration: 5 * time.Minute},
	{Name: "15min", Duration: 15 * time.Minute},
	{Name: "30min", Duration: 30 * time.Minute},
	{Name: "1h", Duration: time.Hour},
}

// Lookup returns the interval called name.
func Lookup(name string) (Interval, bool) {
	for _, i := range intervals {
		if i.Name == name {
			return i, true
		}
	}
	return Interval{}, false
}

// Start returns the start of the candle that contains t, in UTC. Candles are
// aligned to multiples of the duration since the Unix epoch, which is how the
// API aligns crypto and forex candles (checked for 1h and 5min). The modulo is
// taken as a floor, not toward zero, so times before 1970 fall into the
// candle that starts before them.
func (i Interval) Start(t time.Time) time.Time {
	sec := t.Unix() // already floored to the second for negative times
	size := int64(i.Duration / time.Second)
	r := sec % size
	if r < 0 {
		r += size
	}
	return time.Unix(sec-r, 0).UTC()
}

// Candle is a closed candle. Only the close is kept: every stream indicator is
// computed on closes.
type Candle struct {
	Start time.Time
	Close float64
}

// Builder turns the ticks of one symbol into the candles of one interval.
// It has no clock: a candle closes when the first tick of a later candle arrives.
type Builder struct {
	interval Interval
	open     Candle
	started  bool
}

// NewBuilder returns a builder with no candle open.
func NewBuilder(i Interval) *Builder {
	return &Builder{interval: i}
}

// Add feeds one tick. If the tick belongs to a later candle than the one being
// built, that candle is returned as closed (ok is true) and a new one begins
// with this tick. Ticks arrive in non-decreasing time order.
//
// Intervals without ticks produce no candle, as in the API, so a jump over
// several empty intervals closes exactly one candle. A tick older than the
// open candle is ignored: the caller applies such corrections to its closed
// candles itself, and letting it set the open candle's close would put an old
// price into a newer candle.
func (b *Builder) Add(t time.Time, price float64) (closed Candle, ok bool) {
	start := b.interval.Start(t)
	switch {
	case !b.started:
		b.open, b.started = Candle{Start: start, Close: price}, true
	case start.After(b.open.Start):
		closed, ok = b.open, true
		b.open = Candle{Start: start, Close: price}
	case start.Equal(b.open.Start):
		b.open.Close = price
	}
	return closed, ok
}

// Open returns the candle being built; ok is false before the first tick.
func (b *Builder) Open() (c Candle, ok bool) {
	return b.open, b.started
}

// Resume sets the candle being built, e.g. after a restart, from the last tick seen.
func (b *Builder) Resume(t time.Time, price float64) {
	b.open, b.started = Candle{Start: b.interval.Start(t), Close: price}, true
}
