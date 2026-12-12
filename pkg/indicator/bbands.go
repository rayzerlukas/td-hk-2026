package indicator

// Bollinger bands. A standard deviation needs two closes, hence the minimum
// period of 2; the middle band is a simple moving average only.
func init() {
	register(Definition{
		Name: "bbands",
		Params: []ParamDef{
			{Name: "time_period", Default: 20, Integer: true, Min: 2},
			{Name: "sd", Default: 2, Min: 0},
		},
		Fixed:   []FixedParam{closeOnly, {Name: "ma_type", Value: "SMA"}},
		Outputs: []string{"upper_band", "middle_band", "lower_band"},
	})
}
