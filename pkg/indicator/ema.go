package indicator

// Exponential moving average.
func init() {
	register(Definition{
		Name:    "ema",
		Params:  []ParamDef{{Name: "time_period", Default: 9, Integer: true, Min: 1, Max: maxPeriod}},
		Fixed:   []FixedParam{closeOnly},
		Outputs: []string{"ema"},
	})
}
