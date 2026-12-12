package indicator

// Simple moving average: the mean of the last time_period closes. Checked
// against the API's 1min BTC/USD values (see testdata/README.md).
func init() {
	register(Definition{
		Name:       "sma",
		Params:     []ParamDef{{Name: "time_period", Default: 9, Integer: true, Min: 1, Max: maxPeriod}},
		Fixed:      []FixedParam{closeOnly},
		Outputs:    []string{"sma"},
		calculator: newSMA,
	})
}

type sma struct {
	closes ring
}

func newSMA(p Params) Calculator {
	return &sma{closes: newRing(p.period("time_period"))}
}

func (s *sma) Update(close float64, out []float64) bool {
	if !s.closes.push(close) {
		return false
	}
	out[0] = s.closes.mean()
	return true
}

func (s *sma) Warmup() int { return len(s.closes.buf) }
