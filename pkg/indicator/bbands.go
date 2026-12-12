package indicator

// Bollinger bands. The middle band is a simple moving average only. A period
// of 1 is computable (the bands collapse onto the close), so it is allowed.
// The deviation multiplier is bounded only to keep nonsense out: no band is
// drawn a hundred deviations away.
func init() {
	register(Definition{
		Name: "bbands",
		Params: []ParamDef{
			{Name: "time_period", Default: 20, Integer: true, Min: 1, Max: maxPeriod},
			{Name: "sd", Default: 2, Min: 0, Max: 100},
		},
		Fixed:   []FixedParam{closeOnly, {Name: "ma_type", Value: "SMA"}},
		Outputs: []string{"upper_band", "middle_band", "lower_band"},
	})
}
