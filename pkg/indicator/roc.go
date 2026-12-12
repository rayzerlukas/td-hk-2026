package indicator

// Rate of change: the percentage change over time_period candles,
// (close - close[time_period ago]) / close[time_period ago] * 100. Checked
// against the API's 1min BTC/USD values (see testdata/README.md).
func init() {
	register(Definition{
		Name:       "roc",
		Params:     []ParamDef{{Name: "time_period", Default: 9, Integer: true, Min: 1, Max: maxPeriod}},
		Fixed:      []FixedParam{closeOnly},
		Outputs:    []string{"roc"},
		calculator: newROC,
	})
}

type roc struct {
	closes ring // the current close and the time_period before it
}

func newROC(p Params) Calculator {
	return &roc{closes: newRing(p.period("time_period") + 1)}
}

func (r *roc) Update(close float64, out []float64) bool {
	if !r.closes.push(close) {
		return false
	}
	then := r.closes.oldest()
	out[0] = (close - then) / then * 100
	return true
}

func (r *roc) Warmup() int { return len(r.closes.buf) }
