package indicator

// Simple moving average.
func init() {
	register(Definition{
		Name:    "sma",
		Params:  []ParamDef{{Name: "time_period", Default: 9, Integer: true, Min: 1, Max: maxPeriod}},
		Fixed:   []FixedParam{closeOnly},
		Outputs: []string{"sma"},
	})
}
