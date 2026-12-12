// Package stream holds the types shared by the tick engine and the endpoints
// and workers that feed it.
package stream

import (
	"strconv"
	"time"
)

// EvalPrefix marks the symbols that exist only for POST /eval/ticks: they get
// ticks from nowhere else, and time for them is the time of their ticks.
const EvalPrefix = "EVAL:"

// Tick is one price observation. The engine treats every tick the same way,
// wherever it came from.
type Tick struct {
	Symbol string
	Price  float64
	// Time is the moment of the price. It becomes an alert's triggered_at,
	// and it is what the order of a symbol's ticks is checked on.
	Time time.Time
	// Minute is the candle minute the price belongs to; the zero value means
	// the minute of Time. The two differ on the live stream, which stamps a
	// price with the minute it counts for and can send one for a minute that
	// is already over.
	Minute time.Time
}

// CandleTime returns the time that decides which candle the price goes into.
func (t *Tick) CandleTime() time.Time {
	if t.Minute.IsZero() {
		return t.Time
	}
	return t.Minute
}

// NewsItem is one news item of a symbol, as the engine is told about it.
type NewsItem struct {
	// ID is the source's own id of the item. A news rule alerts once per ID,
	// however often the item is delivered.
	ID string
	// Time is when the item was published. It becomes an alert's triggered_at.
	Time  time.Time
	Title string
}

// TickError rejects a batch of ticks because of the tick at Index. A batch is
// all or nothing, so no tick of that batch was applied.
type TickError struct {
	Index   int
	Message string
}

// Error formats the error the way the API reports it: "ticks[3]: ...".
func (e *TickError) Error() string {
	return "ticks[" + strconv.Itoa(e.Index) + "]: " + e.Message
}
