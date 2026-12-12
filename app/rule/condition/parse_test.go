package condition

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
)

// The README's example rule.
const readmeRule = `{"all": [
	{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}},
	{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 40}}
]}`

func mustParse(t *testing.T, raw string) *Condition {
	t.Helper()
	c, err := Parse(json.RawMessage(raw))
	if err != nil {
		t.Fatalf("Parse(%s) error: %v", raw, err)
	}
	return c
}

func TestRegistries(t *testing.T) {
	if got, want := OperandNames(), []string{"field", "indicator", "price", "value"}; !slices.Equal(got, want) {
		t.Errorf("OperandNames() = %v, want %v", got, want)
	}
	if got, want := OperatorNames(), []string{"crosses_above", "crosses_below", "gt", "gte", "lt", "lte"}; !slices.Equal(got, want) {
		t.Errorf("OperatorNames() = %v, want %v", got, want)
	}
	if got, want := StreamIntervals(), []string{"1min", "5min", "15min", "30min", "1h"}; !slices.Equal(got, want) {
		t.Errorf("StreamIntervals() = %v, want %v", got, want)
	}
	if DailyInterval != "1day" {
		t.Errorf("DailyInterval = %q, want 1day", DailyInterval)
	}
}

func TestParseKind(t *testing.T) {
	tests := []struct {
		name         string
		raw          string
		kind         Kind
		backtestable bool
	}{
		{"V07 daily indicator",
			`{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`,
			Daily, true},
		{"V08 price against a value",
			`{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}}`,
			Stream, true},
		{"README example", readmeRule, Stream, false},
		{"values only",
			`{"left": {"value": 1}, "op": "lt", "right": {"value": 2}}`,
			Stream, true},
		{"intraday indicator only",
			`{"left": {"indicator": {"name": "ema", "interval": "1h"}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1min"}}}`,
			Stream, false},
		{"field only",
			`{"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "lt", "right": {"value": 20}}`,
			Daily, true},
		{"price with a field",
			`{"left": {"price": {}}, "op": "gt", "right": {"field": "statistics.stock_price_summary.fifty_two_week_high"}}`,
			Daily, true},
		{"daily indicator with a field and price",
			`{"all": [
				{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 50}}},
				{"left": {"field": "earnings.earnings.0.surprise_prc"}, "op": "gt", "right": {"value": 0}}
			]}`,
			Daily, true},
		{"any API indicator in a daily rule, parameters as given",
			`{"left": {"indicator": {"name": "adx", "interval": "1day", "time_period": 14, "anything": "goes"}}, "op": "gt", "right": {"value": 25}}`,
			Daily, true},
		{"four levels deep",
			`{"all": [
				{"left": {"price": {}}, "op": "gt", "right": {"value": 1}},
				{"any": [
					{"all": [
						{"left": {"price": {}}, "op": "lt", "right": {"value": 2}},
						{"any": [
							{"left": {"price": {}}, "op": "gte", "right": {"value": 1.5}},
							{"left": {"indicator": {"name": "roc", "interval": "15min"}}, "op": "lte", "right": {"value": 0}}
						]}
					]}
				]}
			]}`,
			Stream, false},
		{"price object content is ignored",
			`{"left": {"price": {"note": "last"}}, "op": "gt", "right": {"value": 1}}`,
			Stream, true},
		{"price as null", `{"left": {"price": null}, "op": "gt", "right": {"value": 1}}`, Stream, true},
		{"price as a boolean", `{"left": {"price": true}, "op": "gt", "right": {"value": 1}}`, Stream, true},
		{"price as a string", `{"left": {"value": 1}, "op": "lt", "right": {"price": "x"}}`, Stream, true},
		{"price as a number", `{"left": {"price": 0}, "op": "gt", "right": {"value": 1}}`, Stream, true},
		{"unknown key next to a comparison is ignored",
			`{"left": {"price": {}}, "op": "gt", "right": {"value": 1}, "note": "x"}`,
			Stream, true},
		{"unknown key next to a group is ignored",
			`{"all": [{"left": {"price": {}}, "op": "gt", "right": {"value": 1}, "weight": 2}], "id": 1}`,
			Stream, true},
		{"unknown keys do not change the kind",
			`{"any": [{"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "lt", "right": {"value": 20}}], "comment": {"all": []}}`,
			Daily, true},
		{"stream parameter as a numeric string",
			`{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": "14"}}, "op": "lt", "right": {"value": 30}}`,
			Stream, false},
		{"stream indicator spelling out the only series",
			`{"left": {"indicator": {"name": "bbands", "interval": "30min", "series_type": "close", "ma_type": "SMA", "output": "lower_band"}}, "op": "gt", "right": {"price": {}}}`,
			Stream, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := mustParse(t, tt.raw)
			if c.Kind() != tt.kind {
				t.Errorf("Kind() = %v, want %v", c.Kind(), tt.kind)
			}
			if c.Backtestable() != tt.backtestable {
				t.Errorf("Backtestable() = %v, want %v", c.Backtestable(), tt.backtestable)
			}
		})
	}
}

func TestParseErrors(t *testing.T) {
	const (
		nodeForms = `"all", "any" or a comparison with "left", "op" and "right"`
		operands  = "field, indicator, price, value"
		operators = "crosses_above, crosses_below, gt, gte, lt, lte"
		intervals = "1min, 5min, 15min, 30min, 1h, 1day"
		fieldForm = `expected <endpoint>.<path>, e.g. "statistics.valuations_metrics.trailing_pe"`
		ok        = `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`
	)
	tests := []struct {
		name    string
		raw     string
		path    string
		message string
	}{
		{"V01 unsupported interval",
			`{"left": {"indicator": {"name": "rsi", "interval": "13min", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`,
			"condition.left.indicator.interval", `unsupported interval "13min"; supported: ` + intervals},
		{"V02 unknown operator",
			`{"left": {"price": {}}, "op": "between", "right": {"value": 1}}`,
			"condition.op", `unknown operator "between"; supported: ` + operators},
		{"V03 unknown operand",
			`{"left": {"vibes": {}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left", `unknown operand "vibes"; supported: ` + operands},
		{"V04 missing right side",
			`{"left": {"price": {}}, "op": "gt"}`,
			"condition", `missing "right"`},

		{"not JSON", `{"left":`, "condition", "not valid JSON: unexpected EOF"},
		{"data after the condition", ok + ` {}`, "condition", "not valid JSON: unexpected data after the JSON value"},
		{"condition is an array", `[` + ok + `]`, "condition", "must be an object with " + nodeForms},
		{"condition is null", `null`, "condition", "must be an object with " + nodeForms},
		{"empty object", `{}`, "condition", "needs " + nodeForms},
		{"only unknown keys", `{"note": "x", "al": [` + ok + `]}`, "condition", "needs " + nodeForms},
		{"misspelled key leaves its key missing",
			`{"left": {"price": {}}, "op": "gt", "rigth": {"value": 1}}`,
			"condition", `missing "right"`},
		{"unknown key does not excuse mixing a group with a comparison",
			`{"any": [` + ok + `], "right": {"value": 1}, "note": "x"}`,
			"condition", `"any" and "right" cannot be in one object; put the comparison inside the "any" array`},
		{"all together with left",
			`{"all": [` + ok + `], "left": {"price": {}}}`,
			"condition", `"all" and "left" cannot be in one object; put the comparison inside the "all" array`},
		{"any together with op",
			`{"any": [` + ok + `], "op": "gt"}`,
			"condition", `"any" and "op" cannot be in one object; put the comparison inside the "any" array`},
		{"all together with any",
			`{"all": [` + ok + `], "any": [` + ok + `]}`,
			"condition", `"all" and "any" cannot be in one object; nest one inside the other`},
		{"empty all", `{"all": []}`, "condition.all", "must be a non-empty array of conditions"},
		{"empty any inside all", `{"all": [` + ok + `, {"any": []}]}`, "condition.all[1].any", "must be a non-empty array of conditions"},
		{"all is not an array", `{"all": ` + ok + `}`, "condition.all", "must be a non-empty array of conditions"},
		{"element is not an object", `{"any": [` + ok + `, "x"]}`, "condition.any[1]", "must be an object with " + nodeForms},
		{"missing left", `{"op": "gt", "right": {"value": 1}}`, "condition", `missing "left"`},
		{"missing op", `{"left": {"price": {}}, "right": {"value": 1}}`, "condition", `missing "op"`},
		{"op is not a string", `{"left": {"price": {}}, "op": 1, "right": {"value": 1}}`,
			"condition.op", "must be a string; supported: " + operators},
		{"operator in the wrong case", `{"left": {"price": {}}, "op": "GT", "right": {"value": 1}}`,
			"condition.op", `unknown operator "GT"; supported: ` + operators},

		{"operand is not an object", `{"left": 1.5, "op": "gt", "right": {"value": 1}}`,
			"condition.left", "must be an object with exactly one of: " + operands},
		{"operand without a key", `{"left": {}, "op": "gt", "right": {"value": 1}}`,
			"condition.left", "empty operand; supported: " + operands},
		{"operand with two keys", `{"left": {"price": {}, "value": 1}, "op": "gt", "right": {"value": 1}}`,
			"condition.left", "an operand has exactly one key, found price, value; supported: " + operands},
		{"unknown operand on the right", `{"left": {"price": {}}, "op": "gt", "right": {"volume": {}}}`,
			"condition.right", `unknown operand "volume"; supported: ` + operands},

		{"value as a string", `{"left": {"price": {}}, "op": "gt", "right": {"value": "1.085"}}`,
			"condition.right.value", `must be a number, as in {"value": 1.085}`},
		{"value is null", `{"left": {"price": {}}, "op": "gt", "right": {"value": null}}`,
			"condition.right.value", `must be a number, as in {"value": 1.085}`},
		{"value out of range", `{"left": {"price": {}}, "op": "gt", "right": {"value": 1e999}}`,
			"condition.right.value", "number 1e999 is out of range"},
		{"a second key next to price is still an error", `{"left": {"price": null, "note": "x"}, "op": "gt", "right": {"value": 1}}`,
			"condition.left", "an operand has exactly one key, found note, price; supported: " + operands},

		{"field with one segment", `{"left": {"field": "statistics"}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.field", `"statistics" has no path after the endpoint; ` + fieldForm},
		{"field with an empty segment", `{"left": {"field": "statistics..trailing_pe"}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.field", `"statistics..trailing_pe" has an empty segment; ` + fieldForm},
		{"field ending in a dot", `{"left": {"field": "statistics."}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.field", `"statistics." has an empty segment; ` + fieldForm},
		{"field endpoint with other characters", `{"left": {"field": "Statistics/x.trailing_pe"}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.field", `endpoint "Statistics/x" may contain only a-z, 0-9 and _`},
		{"field is not a string", `{"left": {"field": {"path": "a.b"}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.field", `must be a string of the form <endpoint>.<path>, e.g. "statistics.valuations_metrics.trailing_pe"`},

		{"indicator is not an object", `{"left": {"indicator": "rsi"}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator", `must be an object, as in {"name": "rsi", "interval": "5min", "time_period": 14}`},
		{"indicator without a name", `{"left": {"indicator": {"interval": "5min"}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator", `missing "name"`},
		{"indicator without an interval", `{"left": {"indicator": {"name": "rsi"}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator", `missing "interval"`},
		{"indicator name is not a string", `{"left": {"indicator": {"name": 5, "interval": "5min"}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator.name", "must be a string"},
		{"indicator interval is not a string", `{"left": {"indicator": {"name": "rsi", "interval": 5}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator.interval", "must be a string"},
		{"indicator the stream does not compute", `{"left": {"indicator": {"name": "adx", "interval": "5min"}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator.name", `indicator "adx" is not available on the stream; stream indicators: bbands, ema, macd, roc, rsi, sma`},
		{"indicator the API does not have", `{"left": {"indicator": {"name": "rsii", "interval": "1day"}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator.name", `unknown indicator "rsii"`},
		{"parameter is null", `{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": null}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator.time_period", "must be a number, string or boolean"},
		{"parameter is an array", `{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": [14]}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator.time_period", "must be a number, string or boolean"},
		{"stream parameter unknown", `{"left": {"indicator": {"name": "rsi", "interval": "5min", "period": 14}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator", `unknown parameter "period" for rsi; supported: series_type, time_period`},
		{"stream parameter is a string that is not a number", `{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": "fourteen"}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator", `parameter "time_period" must be a number, got "fourteen"`},
		{"stream parameter not whole", `{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14.5}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator", `parameter "time_period" must be a whole number, got 14.5`},
		{"stream series other than close", `{"left": {"indicator": {"name": "sma", "interval": "1h", "series_type": "open"}}, "op": "gt", "right": {"value": 1}}`,
			"condition.left.indicator", `parameter "series_type" supports only "close" on the stream, got "open"`},
		{"unknown output on the stream", `{"left": {"indicator": {"name": "macd", "interval": "5min", "output": "signal"}}, "op": "gt", "right": {"value": 0}}`,
			"condition.left.indicator.output", `unknown output "signal" for macd; supported: macd, macd_signal, macd_hist`},
		{"unknown output in a daily rule", `{"left": {"indicator": {"name": "stoch", "interval": "1day", "output": "k"}}, "op": "gt", "right": {"value": 80}}`,
			"condition.left.indicator.output", `unknown output "k" for stoch; supported: slow_k, slow_d`},
		{"output is not a string", `{"left": {"indicator": {"name": "bbands", "interval": "1day", "output": 1}}, "op": "gt", "right": {"value": 0}}`,
			"condition.left.indicator.output", "must be a string; supported: upper_band, middle_band, lower_band"},

		{"intraday indicator with a daily indicator",
			`{"all": [
				{"left": {"indicator": {"name": "rsi", "interval": "5min"}}, "op": "lt", "right": {"value": 30}},
				{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 50}}}
			]}`,
			"condition", "a rule cannot combine an intraday indicator (rsi 5min) with daily data (sma 1day); use one kind per rule"},
		{"field before an intraday indicator",
			`{"any": [
				{"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "lt", "right": {"value": 20}},
				{"left": {"indicator": {"name": "macd", "interval": "1h"}}, "op": "gt", "right": {"value": 0}}
			]}`,
			"condition", "a rule cannot combine an intraday indicator (macd 1h) with daily data (field statistics.valuations_metrics.trailing_pe); use one kind per rule"},

		{"error four levels deep",
			`{"all": [
				` + ok + `,
				{"any": [
					{"all": [
						` + ok + `,
						` + ok + `,
						{"any": [
							` + ok + `,
							{"left": {"indicator": {"name": "rsi", "interval": "2h"}}, "op": "lt", "right": {"value": 30}}
						]}
					]}
				]}
			]}`,
			"condition.all[1].any[0].all[2].any[1].left.indicator.interval", `unsupported interval "2h"; supported: ` + intervals},
		{"first problem wins: left before op before right",
			`{"left": {"vibes": {}}, "op": "between", "right": {"value": "x"}}`,
			"condition.left", `unknown operand "vibes"; supported: ` + operands},
		{"first problem wins: earlier element",
			`{"all": [{"left": {"price": {}}, "op": "eq", "right": {"value": 1}}, {"any": []}]}`,
			"condition.all[0].op", `unknown operator "eq"; supported: ` + operators},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Parse(json.RawMessage(tt.raw))
			if err == nil {
				t.Fatalf("Parse accepted the condition (kind %v), want error %s: %s", c.Kind(), tt.path, tt.message)
			}
			var got *Error
			if !errors.As(err, &got) {
				t.Fatalf("Parse error is %T, want *Error", err)
			}
			if got.Path != tt.path {
				t.Errorf("Path = %q, want %q", got.Path, tt.path)
			}
			if got.Message != tt.message {
				t.Errorf("Message = %q, want %q", got.Message, tt.message)
			}
			if want := tt.path + ": " + tt.message; err.Error() != want {
				t.Errorf("Error() = %q, want %q", err.Error(), want)
			}
		})
	}
}

// A rule nested as deeply as the JSON decoder allows must parse in time and
// memory proportional to its size.
func TestParseDeepNesting(t *testing.T) {
	const depth = 2000
	raw := strings.Repeat(`{"all":[`, depth) +
		`{"left":{"price":{}},"op":"gt","right":{"value":1}}` +
		strings.Repeat(`]}`, depth)
	c := mustParse(t, raw)
	if !c.Eval(nil, snapshot{priceRef: 2}) {
		t.Error("Eval = false, want true")
	}

	bad := strings.Repeat(`{"all":[`, depth) + `{"left":{"price":{}},"op":"gt"}` + strings.Repeat(`]}`, depth)
	_, err := Parse(json.RawMessage(bad))
	var got *Error
	if !errors.As(err, &got) {
		t.Fatalf("Parse error = %v, want *Error", err)
	}
	if want := "condition" + strings.Repeat(".all[0]", depth); got.Path != want {
		t.Errorf("Path has length %d, want %d (condition followed by %d times .all[0])", len(got.Path), len(want), depth)
	}
}

func TestIndicatorOperand(t *testing.T) {
	tests := []struct {
		name  string
		raw   string // the indicator object
		want  Indicator
		key   string
		label string
	}{
		{"stream defaults are filled in",
			`{"name": "rsi", "interval": "5min"}`,
			Indicator{Name: "rsi", Interval: "5min", Output: "rsi", Params: []Param{{"time_period", "14"}}},
			"rsi|5min|rsi|time_period=14", "rsi(5min,time_period=14)"},
		{"stream parameters are sorted by name",
			`{"name": "macd", "interval": "1h", "slow_period": 30}`,
			Indicator{Name: "macd", Interval: "1h", Output: "macd",
				Params: []Param{{"fast_period", "12"}, {"signal_period", "9"}, {"slow_period", "30"}}},
			"macd|1h|macd|fast_period=12|signal_period=9|slow_period=30",
			"macd(1h,fast_period=12,signal_period=9,slow_period=30)"},
		{"named output",
			`{"name": "macd", "interval": "1min", "output": "macd_signal"}`,
			Indicator{Name: "macd", Interval: "1min", Output: "macd_signal",
				Params: []Param{{"fast_period", "12"}, {"signal_period", "9"}, {"slow_period", "26"}}},
			"macd|1min|macd_signal|fast_period=12|signal_period=9|slow_period=26",
			"macd.macd_signal(1min,fast_period=12,signal_period=9,slow_period=26)"},
		{"default output is the first when none is named like the indicator",
			`{"name": "bbands", "interval": "15min", "sd": 2.5}`,
			Indicator{Name: "bbands", Interval: "15min", Output: "upper_band",
				Params: []Param{{"sd", "2.5"}, {"time_period", "20"}}},
			"bbands|15min|upper_band|sd=2.5|time_period=20", "bbands.upper_band(15min,sd=2.5,time_period=20)"},
		{"daily parameters are kept as given, without defaults",
			`{"name": "rsi", "interval": "1day"}`,
			Indicator{Name: "rsi", Interval: "1day", Output: "rsi"},
			"rsi|1day|rsi", "rsi(1day)"},
		{"daily parameters in canonical text",
			`{"name": "bbands", "interval": "1day", "time_period": 20.0, "sd": 2.5, "ma_type": "EMA", "flag": true, "output": "lower_band"}`,
			Indicator{Name: "bbands", Interval: "1day", Output: "lower_band",
				Params: []Param{{"flag", "true"}, {"ma_type", "EMA"}, {"sd", "2.5"}, {"time_period", "20"}}},
			"bbands|1day|lower_band|flag=true|ma_type=EMA|sd=2.5|time_period=20",
			"bbands.lower_band(1day,flag=true,ma_type=EMA,sd=2.5,time_period=20)"},
		{"daily default output of a multi-output indicator",
			`{"name": "stoch", "interval": "1day"}`,
			Indicator{Name: "stoch", Interval: "1day", Output: "slow_k"},
			"stoch|1day|slow_k", "stoch.slow_k(1day)"},
		{"separators in a daily parameter stay inside its value",
			`{"name": "sma", "interval": "1day", "a": "1|b=2"}`,
			Indicator{Name: "sma", Interval: "1day", Output: "sma", Params: []Param{{"a", "1|b=2"}}},
			`sma|1day|sma|a=1\|b\=2`, "sma(1day,a=1|b=2)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := mustParse(t, `{"left": {"indicator": `+tt.raw+`}, "op": "gt", "right": {"value": 0}}`)
			operands := c.Operands()
			if len(operands) != 1 {
				t.Fatalf("Operands() has %d entries, want 1", len(operands))
			}
			got, ok := operands[0].(*Indicator)
			if !ok {
				t.Fatalf("operand is %T, want *Indicator", operands[0])
			}
			if got.Name != tt.want.Name || got.Interval != tt.want.Interval || got.Output != tt.want.Output {
				t.Errorf("indicator = %s %s output %s, want %s %s output %s",
					got.Name, got.Interval, got.Output, tt.want.Name, tt.want.Interval, tt.want.Output)
			}
			if !slices.Equal(got.Params, tt.want.Params) {
				t.Errorf("Params = %v, want %v", got.Params, tt.want.Params)
			}
			ref, ok := got.Ref()
			if want := (Ref{Kind: RefIndicator, Key: tt.key}); !ok || ref != want {
				t.Errorf("Ref() = %v, %v, want %v, true", ref, ok, want)
			}
			if got.Label() != tt.label {
				t.Errorf("Label() = %q, want %q", got.Label(), tt.label)
			}
		})
	}
}

// Two ways of writing the same stream indicator must read the same value of
// a snapshot; a different parameter must not.
func TestIndicatorRefIdentity(t *testing.T) {
	ref := func(indicator string) Ref {
		t.Helper()
		c := mustParse(t, `{"left": {"indicator": `+indicator+`}, "op": "gt", "right": {"value": 0}}`)
		r, _ := c.Operands()[0].Ref()
		return r
	}
	base := ref(`{"name": "rsi", "interval": "5min"}`)
	same := []string{
		`{"name": "rsi", "interval": "5min", "time_period": 14}`,
		`{"name": "rsi", "interval": "5min", "time_period": 14.0}`,
		`{"name": "rsi", "interval": "5min", "time_period": "14"}`,
		`{"name": "rsi", "interval": "5min", "time_period": "14.0"}`,
		`{"name": "rsi", "interval": "5min", "series_type": "close"}`,
		`{"name": "rsi", "interval": "5min", "output": "rsi"}`,
	}
	for _, s := range same {
		if got := ref(s); got != base {
			t.Errorf("Ref of %s = %v, want %v", s, got, base)
		}
	}
	different := []string{
		`{"name": "rsi", "interval": "5min", "time_period": 10}`,
		`{"name": "rsi", "interval": "5min", "time_period": "10"}`,
		`{"name": "rsi", "interval": "1min"}`,
		`{"name": "rsi", "interval": "1day"}`,
		`{"name": "sma", "interval": "5min"}`,
	}
	for _, s := range different {
		if got := ref(s); got == base {
			t.Errorf("Ref of %s = %v, want it to differ from the default rsi 5min", s, got)
		}
	}
	if a, b := ref(`{"name": "macd", "interval": "5min"}`), ref(`{"name": "macd", "interval": "5min", "output": "macd_hist"}`); a == b {
		t.Errorf("two outputs of macd share the Ref %v", a)
	}
}

func TestOperandTypes(t *testing.T) {
	c := mustParse(t, `{"all": [
		{"left": {"price": {}}, "op": "gt", "right": {"value": 1.5}},
		{"left": {"field": "earnings.earnings.0.surprise_prc"}, "op": "gt", "right": {"value": 0}}
	]}`)
	operands := c.Operands()
	if len(operands) != 2 {
		t.Fatalf("Operands() has %d entries, want 2 (constants are not listed)", len(operands))
	}

	price, ok := operands[0].(*Price)
	if !ok {
		t.Fatalf("first operand is %T, want *Price", operands[0])
	}
	if ref, ok := price.Ref(); !ok || ref != (Ref{Kind: RefPrice}) {
		t.Errorf("price Ref() = %v, %v", ref, ok)
	}
	if price.Label() != "price" {
		t.Errorf("price Label() = %q", price.Label())
	}

	field, ok := operands[1].(*Field)
	if !ok {
		t.Fatalf("second operand is %T, want *Field", operands[1])
	}
	if field.Endpoint != "earnings" || !slices.Equal(field.Path, []string{"earnings", "0", "surprise_prc"}) {
		t.Errorf("field = %s %v", field.Endpoint, field.Path)
	}
	if ref, ok := field.Ref(); !ok || ref != (Ref{Kind: RefField, Key: "earnings.earnings.0.surprise_prc"}) {
		t.Errorf("field Ref() = %v, %v", ref, ok)
	}
	if field.Label() != "earnings.earnings.0.surprise_prc" {
		t.Errorf("field Label() = %q", field.Label())
	}

	constant := &Constant{V: 1.5}
	if _, ok := constant.Ref(); ok {
		t.Error("a constant reports a Ref")
	}
	if v, ok := constant.Value(nil); !ok || v != 1.5 {
		t.Errorf("constant Value(nil) = %v, %v, want 1.5, true", v, ok)
	}
	if constant.Label() != "1.5" {
		t.Errorf("constant Label() = %q, want 1.5", constant.Label())
	}
}

func TestOperandsDeduplicated(t *testing.T) {
	c := mustParse(t, `{"any": [
		{"left": {"indicator": {"name": "rsi", "interval": "5min"}}, "op": "lt", "right": {"value": 30}},
		{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "5min", "time_period": 20}}},
		{"all": [
			{"left": {"price": {}}, "op": "lt", "right": {"value": 2}},
			{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "gt", "right": {"value": 70}},
			{"left": {"indicator": {"name": "rsi", "interval": "1min", "time_period": 14}}, "op": "gt", "right": {"value": 70}}
		]}
	]}`)
	var labels []string
	for _, operand := range c.Operands() {
		labels = append(labels, operand.Label())
	}
	want := []string{"rsi(5min,time_period=14)", "price", "sma(5min,time_period=20)", "rsi(1min,time_period=14)"}
	if !slices.Equal(labels, want) {
		t.Errorf("Operands() = %v, want %v", labels, want)
	}

	// The returned slice is the caller's: changing it must not change the condition.
	operands := c.Operands()
	operands[0] = &Price{}
	if got := c.Operands()[0].Label(); got != want[0] {
		t.Errorf("after modifying the returned slice the first operand is %q, want %q", got, want[0])
	}
}

// Every way of writing the price operand is the same operand, and an ignored
// key changes nothing about how the rule evaluates.
func TestRelaxedFormsEvaluateAlike(t *testing.T) {
	forms := []string{
		`{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`,
		`{"left": {"price": null}, "op": "gt", "right": {"value": 1}}`,
		`{"left": {"price": true}, "op": "gt", "right": {"value": 1}}`,
		`{"left": {"price": "x"}, "op": "gt", "right": {"value": 1}}`,
		`{"left": {"price": {}}, "op": "gt", "right": {"value": 1}, "note": "x"}`,
		`{"all": [{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}], "id": 1}`,
	}
	for _, raw := range forms {
		c := mustParse(t, raw)
		operands := c.Operands()
		if len(operands) != 1 {
			t.Errorf("%s: Operands() has %d entries, want 1", raw, len(operands))
			continue
		}
		if _, ok := operands[0].(*Price); !ok {
			t.Errorf("%s: operand is %T, want *Price", raw, operands[0])
		}
		if !c.Eval(nil, snapshot{priceRef: 2}) || c.Eval(nil, snapshot{priceRef: 1}) {
			t.Errorf("%s: want true at price 2 and false at price 1", raw)
		}
	}
}
