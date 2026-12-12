package indicator

// Relative strength index with Wilder's smoothing:
// avg = (avg*(time_period-1) + change)/time_period for gains and losses alike,
// rsi = 100 - 100/(1 + avgGain/avgLoss). Checked against the API's 1min
// BTC/USD values (see testdata/README.md). The first averages are the simple
// means of the first time_period changes, the conventional seed.
//
// A period of 1 is computable, so it is allowed; that the first value needs
// two closes is a matter of warm-up, not of the period.
func init() {
	register(Definition{
		Name:       "rsi",
		Params:     []ParamDef{{Name: "time_period", Default: 14, Integer: true, Min: 1, Max: maxPeriod}},
		Fixed:      []FixedParam{closeOnly},
		Outputs:    []string{"rsi"},
		calculator: newRSI,
	})
}

type rsi struct {
	period  int
	changes int // changes seen, counted up to period
	started bool
	prev    float64
	gain    float64 // the sum of gains until changes reaches period, then the average
	loss    float64 // likewise for losses
}

func newRSI(p Params) Calculator {
	return &rsi{period: p.period("time_period")}
}

func (r *rsi) Update(close float64, out []float64) bool {
	if !r.started {
		r.prev, r.started = close, true
		return false
	}
	gain, loss := 0.0, 0.0
	if d := close - r.prev; d > 0 {
		gain = d
	} else {
		loss = -d
	}
	r.prev = close

	n := float64(r.period)
	if r.changes < r.period {
		r.changes++
		r.gain += gain
		r.loss += loss
		if r.changes < r.period {
			return false
		}
		r.gain /= n
		r.loss /= n
	} else {
		r.gain = (r.gain*(n-1) + gain) / n
		r.loss = (r.loss*(n-1) + loss) / n
	}

	// No losses at all reads as maximal strength, flat stretches included,
	// rather than as a division by zero.
	if r.loss == 0 {
		out[0] = 100
	} else {
		out[0] = 100 - 100/(1+r.gain/r.loss)
	}
	return true
}

func (r *rsi) Warmup() int { return r.period + 1 }
