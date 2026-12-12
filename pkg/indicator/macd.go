package indicator

// Moving average convergence divergence: macd = ema(fast) - ema(slow),
// macd_signal = ema(signal) of the macd series, macd_hist = macd - macd_signal.
// Checked against the API's 1min BTC/USD values (see testdata/README.md).
// Each average is seeded like ema, so the macd series starts once the longer
// average exists and the three outputs all appear signal_period-1 closes
// later: a rule never sees macd without its signal.
//
// A fast period at or above the slow one is computable, so it is allowed.
func init() {
	register(Definition{
		Name: "macd",
		Params: []ParamDef{
			{Name: "fast_period", Default: 12, Integer: true, Min: 1, Max: maxPeriod},
			{Name: "slow_period", Default: 26, Integer: true, Min: 1, Max: maxPeriod},
			{Name: "signal_period", Default: 9, Integer: true, Min: 1, Max: maxPeriod},
		},
		Fixed:      []FixedParam{closeOnly},
		Outputs:    []string{"macd", "macd_signal", "macd_hist"},
		calculator: newMACD,
	})
}

type macd struct {
	fast, slow, signal ema
}

func newMACD(p Params) Calculator {
	return &macd{
		fast:   newEMA(p.period("fast_period")),
		slow:   newEMA(p.period("slow_period")),
		signal: newEMA(p.period("signal_period")),
	}
}

func (m *macd) Update(close float64, out []float64) bool {
	fast, fastOK := m.fast.next(close)
	slow, slowOK := m.slow.next(close)
	if !fastOK || !slowOK {
		return false
	}
	line := fast - slow
	signal, ok := m.signal.next(line)
	if !ok {
		return false
	}
	out[0], out[1], out[2] = line, signal, line-signal
	return true
}

func (m *macd) Warmup() int {
	return max(m.fast.period, m.slow.period) + m.signal.period - 1
}
