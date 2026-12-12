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
	Time   time.Time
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
