package indicator

// Exponential moving average: ema = close*k + ema*(1-k) with
// k = 2/(time_period+1), the first value being the mean of the first
// time_period closes. Checked against the API's 1min BTC/USD values (see
// testdata/README.md).
func init() {
	register(Definition{
		Name:       "ema",
		Params:     []ParamDef{{Name: "time_period", Default: 9, Integer: true, Min: 1, Max: maxPeriod}},
		Fixed:      []FixedParam{closeOnly},
		Outputs:    []string{"ema"},
		calculator: newEMACalculator,
	})
}

type emaCalculator struct {
	avg ema
}

func newEMACalculator(p Params) Calculator {
	return &emaCalculator{avg: newEMA(p.period("time_period"))}
}

func (e *emaCalculator) Update(close float64, out []float64) bool {
	v, ok := e.avg.next(close)
	if ok {
		out[0] = v
	}
	return ok
}

func (e *emaCalculator) Warmup() int { return e.avg.period }
