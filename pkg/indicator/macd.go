package indicator

// Moving average convergence divergence.
func init() {
	register(Definition{
		Name: "macd",
		Params: []ParamDef{
			{Name: "fast_period", Default: 12, Integer: true, Min: 1, Max: maxPeriod},
			{Name: "slow_period", Default: 26, Integer: true, Min: 1, Max: maxPeriod},
			{Name: "signal_period", Default: 9, Integer: true, Min: 1, Max: maxPeriod},
		},
		Fixed:   []FixedParam{closeOnly},
		Outputs: []string{"macd", "macd_signal", "macd_hist"},
	})
}
