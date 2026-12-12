package indicator

// Relative strength index. It needs two closes for its first change, hence
// the minimum period of 2.
func init() {
	register(Definition{
		Name:    "rsi",
		Params:  []ParamDef{{Name: "time_period", Default: 14, Integer: true, Min: 2}},
		Fixed:   []FixedParam{closeOnly},
		Outputs: []string{"rsi"},
	})
}
