package indicator

// Relative strength index. A period of 1 is computable, so it is allowed;
// that the first value needs two closes is a matter of warm-up, not of the period.
func init() {
	register(Definition{
		Name:    "rsi",
		Params:  []ParamDef{{Name: "time_period", Default: 14, Integer: true, Min: 1, Max: maxPeriod}},
		Fixed:   []FixedParam{closeOnly},
		Outputs: []string{"rsi"},
	})
}
