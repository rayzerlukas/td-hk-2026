package twelvedata

import (
	"slices"
	"testing"
)

func TestIndicator(t *testing.T) {
	tests := []struct {
		name    string
		outputs []string
	}{
		{"rsi", []string{"rsi"}},
		{"adx", []string{"adx"}},
		{"macd", []string{"macd", "macd_signal", "macd_hist"}},
		{"bbands", []string{"upper_band", "middle_band", "lower_band"}},
		{"stoch", []string{"slow_k", "slow_d"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			info, ok := Indicator(tt.name)
			if !ok {
				t.Fatalf("Indicator(%q) not found", tt.name)
			}
			if !slices.Equal(info.Outputs, tt.outputs) {
				t.Errorf("Outputs = %v, want %v", info.Outputs, tt.outputs)
			}
			if info.Summary == "" {
				t.Error("Summary is empty")
			}
		})
	}
	if _, ok := Indicator("rsii"); ok {
		t.Error(`Indicator("rsii") found`)
	}
}

func TestIndicatorNames(t *testing.T) {
	names := IndicatorNames()
	if len(names) != 102 {
		t.Errorf("len(IndicatorNames()) = %d, want 102", len(names))
	}
	if !slices.IsSorted(names) {
		t.Error("IndicatorNames() is not sorted")
	}
	// Every indicator needs an output, or a rule on it would have no value to read.
	for _, name := range names {
		if info, _ := Indicator(name); len(info.Outputs) == 0 {
			t.Errorf("indicator %q has no outputs", name)
		}
	}
}
