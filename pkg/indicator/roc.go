package indicator

// Rate of change: the percentage change over time_period candles.
func init() {
	register(Definition{
		Name:    "roc",
		Params:  []ParamDef{{Name: "time_period", Default: 9, Integer: true, Min: 1, Max: maxPeriod}},
		Fixed:   []FixedParam{closeOnly},
		Outputs: []string{"roc"},
	})
}
