package indicator

import "fmt"

// Calculator computes one indicator incrementally from closed candles.
// Calculators are not safe for concurrent use: each belongs to one symbol and
// interval, which only the engine goroutine updates.
type Calculator interface {
	// Update feeds the close of the next closed candle and writes the
	// indicator's outputs into out, in the order of Definition.Outputs.
	// It returns false while there are not enough candles yet; out is then untouched.
	// len(out) must be len(Definition.Outputs). Update does not allocate.
	Update(close float64, out []float64) bool
	// Warmup is the number of closes after which Update first returns true.
	Warmup() int
}

// New returns a fresh calculator for the indicator with resolved parameters p.
// p must come from Resolve on the same definition.
func (d Definition) New(p Params) Calculator {
	return d.calculator(p)
}

// value returns the parameter called name. Parameters are read by name, not
// by position, so reordering a definition's Params cannot silently swap two
// periods. A missing name is a programming error in the indicator's file.
func (p Params) value(name string) float64 {
	for _, param := range p {
		if param.Name == name {
			return param.Value
		}
	}
	panic(fmt.Sprintf("indicator: parameter %q not resolved", name))
}

// period returns the whole-number parameter called name.
func (p Params) period(name string) int {
	return int(p.value(name))
}

// ring holds the last len(buf) values pushed, overwriting the oldest.
type ring struct {
	buf  []float64
	next int // where the next value goes; once full, the oldest value
	full bool
}

func newRing(size int) ring {
	return ring{buf: make([]float64, size)}
}

// push adds x and reports whether the ring now holds len(buf) values.
func (r *ring) push(x float64) bool {
	r.buf[r.next] = x
	r.next++
	if r.next == len(r.buf) {
		r.next, r.full = 0, true
	}
	return r.full
}

// oldest returns the value pushed len(buf)-1 pushes before the newest one.
// It is meaningful only once the ring is full.
func (r *ring) oldest() float64 {
	return r.buf[r.next]
}

// mean returns the mean of the values in a full ring. It sums the whole ring
// each time rather than keeping a running sum, so rounding errors cannot
// accumulate over a long-running stream.
func (r *ring) mean() float64 {
	var sum float64
	for _, x := range r.buf {
		sum += x
	}
	return sum / float64(len(r.buf))
}

// ema is an exponential moving average seeded with the simple mean of its
// first period values, the conventional seed; after 1,000 candles the seed no
// longer shows in the API's values.
type ema struct {
	period int
	k      float64
	seen   int
	value  float64 // the running sum until seen reaches period
}

func newEMA(period int) ema {
	return ema{period: period, k: 2 / float64(period+1)}
}

// next feeds x and returns the average, or false before period values.
func (e *ema) next(x float64) (float64, bool) {
	if e.seen < e.period {
		e.seen++
		e.value += x
		if e.seen < e.period {
			return 0, false
		}
		e.value /= float64(e.period)
		return e.value, true
	}
	// Written exactly as checked against the API: close*k + ema*(1-k).
	e.value = x*e.k + e.value*(1-e.k)
	return e.value, true
}
