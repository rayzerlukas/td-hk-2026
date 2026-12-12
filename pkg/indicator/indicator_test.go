package indicator

import (
	"slices"
	"testing"
)

func TestNames(t *testing.T) {
	want := []string{"bbands", "ema", "macd", "roc", "rsi", "sma"}
	if got := Names(); !slices.Equal(got, want) {
		t.Errorf("Names() = %v, want %v", got, want)
	}
}

func TestLookup(t *testing.T) {
	tests := []struct {
		name    string
		outputs []string
	}{
		{"sma", []string{"sma"}},
		{"ema", []string{"ema"}},
		{"roc", []string{"roc"}},
		{"rsi", []string{"rsi"}},
		{"macd", []string{"macd", "macd_signal", "macd_hist"}},
		{"bbands", []string{"upper_band", "middle_band", "lower_band"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, ok := Lookup(tt.name)
			if !ok {
				t.Fatalf("Lookup(%q) not found", tt.name)
			}
			if d.Name != tt.name {
				t.Errorf("Name = %q, want %q", d.Name, tt.name)
			}
			if !slices.Equal(d.Outputs, tt.outputs) {
				t.Errorf("Outputs = %v, want %v", d.Outputs, tt.outputs)
			}
		})
	}
	if _, ok := Lookup("adx"); ok {
		t.Error(`Lookup("adx") found an indicator the stream does not compute`)
	}
}

func TestResolve(t *testing.T) {
	tests := []struct {
		name      string
		indicator string
		given     map[string]any
		want      Params
	}{
		{"sma defaults", "sma", nil, Params{{"time_period", 9}}},
		{"ema defaults", "ema", map[string]any{}, Params{{"time_period", 9}}},
		{"roc defaults", "roc", nil, Params{{"time_period", 9}}},
		{"rsi defaults", "rsi", nil, Params{{"time_period", 14}}},
		{"macd defaults", "macd", nil, Params{{"fast_period", 12}, {"slow_period", 26}, {"signal_period", 9}}},
		{"bbands defaults", "bbands", nil, Params{{"time_period", 20}, {"sd", 2}}},
		{"override", "rsi", map[string]any{"time_period": 21.0}, Params{{"time_period", 21}}},
		{"rsi at the minimum", "rsi", map[string]any{"time_period": 1.0}, Params{{"time_period", 1}}},
		{"bbands at the minimum", "bbands", map[string]any{"time_period": 1.0}, Params{{"time_period", 1}, {"sd", 2}}},
		{"period at the maximum", "sma", map[string]any{"time_period": 800.0}, Params{{"time_period", 800}}},
		{"macd periods at the maximum", "macd", map[string]any{"fast_period": 800.0, "slow_period": 800.0, "signal_period": 800.0},
			Params{{"fast_period", 800}, {"slow_period", 800}, {"signal_period", 800}}},
		{"deviation at the maximum", "bbands", map[string]any{"sd": 100.0}, Params{{"time_period", 20}, {"sd", 100}}},
		{"partial override keeps the other defaults", "macd", map[string]any{"slow_period": 30.0},
			Params{{"fast_period", 12}, {"slow_period", 30}, {"signal_period", 9}}},
		{"fractional where allowed", "bbands", map[string]any{"sd": 2.5}, Params{{"time_period", 20}, {"sd", 2.5}}},
		{"zero deviation is the minimum", "bbands", map[string]any{"sd": 0.0}, Params{{"time_period", 20}, {"sd", 0}}},
		{"numeric string is the number", "rsi", map[string]any{"time_period": "14"}, Params{{"time_period", 14}}},
		{"numeric string overrides the default", "sma", map[string]any{"time_period": " 50 "}, Params{{"time_period", 50}}},
		{"fractional numeric string", "bbands", map[string]any{"time_period": "10", "sd": "2.5"}, Params{{"time_period", 10}, {"sd", 2.5}}},
		{"series_type close adds nothing", "sma", map[string]any{"series_type": "close"}, Params{{"time_period", 9}}},
		{"fixed values ignore case", "bbands", map[string]any{"series_type": "CLOSE", "ma_type": "sma"},
			Params{{"time_period", 20}, {"sd", 2}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, ok := Lookup(tt.indicator)
			if !ok {
				t.Fatalf("Lookup(%q) not found", tt.indicator)
			}
			got, err := d.Resolve(tt.given)
			if err != nil {
				t.Fatalf("Resolve(%v) error: %v", tt.given, err)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("Resolve(%v) = %v, want %v", tt.given, got, tt.want)
			}
		})
	}
}

func TestResolveErrors(t *testing.T) {
	tests := []struct {
		name      string
		indicator string
		given     map[string]any
		want      string
	}{
		{"unknown parameter", "rsi", map[string]any{"period": 14.0},
			`unknown parameter "period" for rsi; supported: series_type, time_period`},
		{"unknown parameter lists all of bbands", "bbands", map[string]any{"width": 2.0},
			`unknown parameter "width" for bbands; supported: ma_type, sd, series_type, time_period`},
		{"ma_type exists for bbands only", "sma", map[string]any{"ma_type": "SMA"},
			`unknown parameter "ma_type" for sma; supported: series_type, time_period`},
		{"first unknown by name", "macd", map[string]any{"zeta": 1.0, "alpha": 1.0},
			`unknown parameter "alpha" for macd; supported: fast_period, series_type, signal_period, slow_period`},
		{"string that is not a number", "rsi", map[string]any{"time_period": "fourteen"},
			`parameter "time_period" must be a number, got "fourteen"`},
		{"empty string for a number", "rsi", map[string]any{"time_period": ""},
			`parameter "time_period" must be a number, got ""`},
		{"not-a-number as a string", "bbands", map[string]any{"sd": "NaN"},
			`parameter "sd" must be a number, got "NaN"`},
		{"infinity as a string", "bbands", map[string]any{"sd": "Inf"},
			`parameter "sd" must be a number, got "Inf"`},
		{"numeric string out of range", "bbands", map[string]any{"sd": "1e999"},
			`parameter "sd" must be a number, got "1e999"`},
		{"numeric string that is not whole", "rsi", map[string]any{"time_period": "14.5"},
			`parameter "time_period" must be a whole number, got 14.5`},
		{"numeric string below the minimum", "rsi", map[string]any{"time_period": "0"},
			`parameter "time_period" must be at least 1, got 0`},
		{"numeric string above the maximum", "rsi", map[string]any{"time_period": "801"},
			`parameter "time_period" must be at most 800, got 801`},
		{"boolean for a number", "sma", map[string]any{"time_period": true},
			`parameter "time_period" must be a number, got true`},
		{"fraction for a whole number", "ema", map[string]any{"time_period": 9.5},
			`parameter "time_period" must be a whole number, got 9.5`},
		{"below the minimum", "rsi", map[string]any{"time_period": 0.0},
			`parameter "time_period" must be at least 1, got 0`},
		{"bbands period below the minimum", "bbands", map[string]any{"time_period": 0.0},
			`parameter "time_period" must be at least 1, got 0`},
		{"negative period", "sma", map[string]any{"time_period": -5.0},
			`parameter "time_period" must be at least 1, got -5`},
		{"period above the maximum", "sma", map[string]any{"time_period": 801.0},
			`parameter "time_period" must be at most 800, got 801`},
		{"period far above the maximum", "rsi", map[string]any{"time_period": 1e15},
			`parameter "time_period" must be at most 800, got 1e+15`},
		{"ema period above the maximum", "ema", map[string]any{"time_period": 1000.0},
			`parameter "time_period" must be at most 800, got 1000`},
		{"roc period above the maximum", "roc", map[string]any{"time_period": 1000.0},
			`parameter "time_period" must be at most 800, got 1000`},
		{"bbands period above the maximum", "bbands", map[string]any{"time_period": 5000.0},
			`parameter "time_period" must be at most 800, got 5000`},
		{"macd fast period above the maximum", "macd", map[string]any{"fast_period": 801.0},
			`parameter "fast_period" must be at most 800, got 801`},
		{"macd slow period above the maximum", "macd", map[string]any{"slow_period": 801.0},
			`parameter "slow_period" must be at most 800, got 801`},
		{"macd signal period above the maximum", "macd", map[string]any{"signal_period": 801.0},
			`parameter "signal_period" must be at most 800, got 801`},
		{"deviation above the maximum", "bbands", map[string]any{"sd": 100.5},
			`parameter "sd" must be at most 100, got 100.5`},
		{"zero period", "roc", map[string]any{"time_period": 0.0},
			`parameter "time_period" must be at least 1, got 0`},
		{"negative deviation", "bbands", map[string]any{"sd": -1.0},
			`parameter "sd" must be at least 0, got -1`},
		{"second parameter of macd", "macd", map[string]any{"fast_period": 12.0, "slow_period": 0.0},
			`parameter "slow_period" must be at least 1, got 0`},
		{"other series", "sma", map[string]any{"series_type": "open"},
			`parameter "series_type" supports only "close" on the stream, got "open"`},
		{"series as a number", "sma", map[string]any{"series_type": 1.0},
			`parameter "series_type" supports only "close" on the stream, got 1`},
		{"other moving average", "bbands", map[string]any{"ma_type": "EMA"},
			`parameter "ma_type" supports only "SMA" on the stream, got "EMA"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, ok := Lookup(tt.indicator)
			if !ok {
				t.Fatalf("Lookup(%q) not found", tt.indicator)
			}
			got, err := d.Resolve(tt.given)
			if err == nil {
				t.Fatalf("Resolve(%v) = %v, want error %q", tt.given, got, tt.want)
			}
			if err.Error() != tt.want {
				t.Errorf("Resolve(%v) error = %q, want %q", tt.given, err, tt.want)
			}
		})
	}
}
