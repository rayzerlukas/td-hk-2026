package indicator

import "math"

// Bollinger bands: middle_band is the simple moving average of the last
// time_period closes, upper_band and lower_band lie sd population standard
// deviations (divided by time_period, not time_period-1) above and below it.
// Checked against the API's 1min BTC/USD values (see testdata/README.md); the
// sample deviation is off by up to 5e-4 there.
//
// A period of 1 is computable (the bands collapse onto the close), so it is
// allowed. The deviation multiplier is bounded only to keep nonsense out: no
// band is drawn a hundred deviations away.
func init() {
	register(Definition{
		Name: "bbands",
		Params: []ParamDef{
			{Name: "time_period", Default: 20, Integer: true, Min: 1, Max: maxPeriod},
			{Name: "sd", Default: 2, Min: 0, Max: 100},
		},
		Fixed:      []FixedParam{closeOnly, {Name: "ma_type", Value: "SMA"}},
		Outputs:    []string{"upper_band", "middle_band", "lower_band"},
		calculator: newBBands,
	})
}

type bbands struct {
	closes ring
	sd     float64
}

func newBBands(p Params) Calculator {
	return &bbands{closes: newRing(p.period("time_period")), sd: p.value("sd")}
}

func (b *bbands) Update(close float64, out []float64) bool {
	if !b.closes.push(close) {
		return false
	}
	mean := b.closes.mean()
	// Two passes over the window rather than a running sum of squares, which
	// loses precision on prices this large relative to their variation.
	var squares float64
	for _, x := range b.closes.buf {
		squares += (x - mean) * (x - mean)
	}
	width := b.sd * math.Sqrt(squares/float64(len(b.closes.buf)))
	out[0], out[1], out[2] = mean+width, mean, mean-width
	return true
}

func (b *bbands) Warmup() int { return len(b.closes.buf) }
