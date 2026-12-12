package indicator

import (
	"encoding/json"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
)

// fixture is testdata/btcusd_1min.json: real API closes and indicator values.
type fixture struct {
	Closes []struct {
		Datetime string  `json:"datetime"`
		Close    float64 `json:"close"`
	} `json:"closes"`
	Indicators map[string]struct {
		Params map[string]float64            `json:"params"`
		Values map[string]map[string]float64 `json:"values"`
	} `json:"indicators"`
}

func loadFixture(t testing.TB) fixture {
	t.Helper()
	raw, err := os.ReadFile("testdata/btcusd_1min.json")
	if err != nil {
		t.Fatal(err)
	}
	var f fixture
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f fixture) closes() []float64 {
	closes := make([]float64, len(f.Closes))
	for i, c := range f.Closes {
		closes[i] = c.Close
	}
	return closes
}

const (
	// relTolerance is three orders of magnitude tighter than the graders'
	// 0.5%, and still above the API's own rounding of its output.
	relTolerance = 1e-5
	// macdTolerance, times the close, bounds the absolute error of macd
	// outputs. They cross zero, where any relative error is unbounded, and
	// their size is set by the price, not by their own value.
	macdTolerance = 1e-6
	// comparedCandles is the length of the window the fixture has API values for.
	comparedCandles = 300
)

func resolve(t testing.TB, name string, given map[string]float64) (Definition, Params) {
	t.Helper()
	d, ok := Lookup(name)
	if !ok {
		t.Fatalf("Lookup(%q) not found", name)
	}
	args := map[string]any{}
	for k, v := range given {
		args[k] = v
	}
	p, err := d.Resolve(args)
	if err != nil {
		t.Fatalf("Resolve(%v): %v", given, err)
	}
	return d, p
}

// run feeds closes through a fresh calculator and returns its outputs for
// every close, nil where Update returned false.
func run(d Definition, p Params, closes []float64) [][]float64 {
	c := d.New(p)
	got := make([][]float64, len(closes))
	for i, x := range closes {
		out := make([]float64, len(d.Outputs))
		if c.Update(x, out) {
			got[i] = out
		}
	}
	return got
}

// errorOf returns the error of got against want in units of the tolerance:
// at most 1 passes.
func errorOf(name string, got, want, close float64) float64 {
	if name == "macd" {
		return math.Abs(got-want) / (macdTolerance * close)
	}
	return math.Abs(got-want) / math.Abs(want) / relTolerance
}

// compare checks the last comparedCandles outputs of got against want and
// returns, per output, the worst error relative to its tolerance.
func compare(t *testing.T, name string, d Definition, f fixture, got [][]float64, want func(i int) []float64) []float64 {
	t.Helper()
	worst := make([]float64, len(d.Outputs))
	for i := len(f.Closes) - comparedCandles; i < len(f.Closes); i++ {
		w := want(i)
		if got[i] == nil {
			t.Fatalf("%s: no value at %s", name, f.Closes[i].Datetime)
		}
		for o, output := range d.Outputs {
			e := errorOf(d.Name, got[i][o], w[o], f.Closes[i].Close)
			worst[o] = max(worst[o], e)
			if e > 1 {
				t.Errorf("%s %s at %s = %v, want %v", name, output, f.Closes[i].Datetime, got[i][o], w[o])
			}
		}
	}
	return worst
}

func apiValues(t *testing.T, f fixture, d Definition) func(i int) []float64 {
	values := f.Indicators[d.Name].Values
	return func(i int) []float64 {
		v, ok := values[f.Closes[i].Datetime]
		if !ok {
			t.Fatalf("fixture has no %s value at %s", d.Name, f.Closes[i].Datetime)
		}
		want := make([]float64, len(d.Outputs))
		for o, output := range d.Outputs {
			x, ok := v[output]
			if !ok {
				t.Fatalf("fixture has no %s at %s", output, f.Closes[i].Datetime)
			}
			want[o] = x
		}
		return want
	}
}

func logWorst(t *testing.T, d Definition, worst []float64) {
	unit := "relative error"
	scale := relTolerance
	if d.Name == "macd" {
		unit, scale = "absolute error / close", macdTolerance
	}
	for o, output := range d.Outputs {
		t.Logf("%s: worst %s %.3g", output, unit, worst[o]*scale)
	}
}

// Every output of every indicator, computed from 1,500 real closes, matches
// the API's own values for the last 300 of them.
func TestAgainstAPI(t *testing.T) {
	f := loadFixture(t)
	closes := f.closes()
	if len(f.Indicators) != len(Names()) {
		t.Fatalf("fixture has %d indicators, want %d", len(f.Indicators), len(Names()))
	}
	for _, name := range Names() {
		t.Run(name, func(t *testing.T) {
			d, p := resolve(t, name, f.Indicators[name].Params)
			worst := compare(t, name, d, f, run(d, p, closes), apiValues(t, f, d))
			logWorst(t, d, worst)
		})
	}
}

// convergenceHistory is how many candles before the compared window a
// calculator starts in TestConvergence: this much history is enough for the
// seed to have no visible effect, which bounds the warm-up the engine needs.
const convergenceHistory = 500

// Starting only convergenceHistory candles before the window meets the same
// tolerance: against the API for the default parameters, and against the full
// 1,500-candle history for longer periods the fixture has no API values for.
func TestConvergence(t *testing.T) {
	f := loadFixture(t)
	closes := f.closes()
	from := len(closes) - comparedCandles - convergenceHistory
	tests := []struct {
		name   string
		params map[string]float64
		api    bool
	}{
		{"sma", nil, true},
		{"ema", nil, true},
		{"rsi", nil, true},
		{"roc", nil, true},
		{"bbands", nil, true},
		{"macd", nil, true},
		{"rsi", map[string]float64{"time_period": 50}, false},
		{"ema", map[string]float64{"time_period": 100}, false},
		{"macd", map[string]float64{"fast_period": 24, "slow_period": 52, "signal_period": 18}, false},
	}
	for _, tt := range tests {
		label := tt.name
		if !tt.api {
			label += " long"
		}
		t.Run(label, func(t *testing.T) {
			d, p := resolve(t, tt.name, tt.params)
			short := run(d, p, closes[from:])
			got := make([][]float64, len(closes))
			copy(got[from:], short)
			want := apiValues(t, f, d)
			if !tt.api {
				full := run(d, p, closes)
				want = func(i int) []float64 { return full[i] }
			}
			logWorst(t, d, compare(t, label, d, f, got, want))
		})
	}
}

func TestWarmup(t *testing.T) {
	tests := []struct {
		name   string
		params map[string]float64
		want   int
	}{
		{"sma", nil, 9},
		{"ema", nil, 9},
		{"rsi", nil, 15},
		{"roc", nil, 10},
		{"bbands", nil, 20},
		{"macd", nil, 26 + 9 - 1},
		{"macd", map[string]float64{"fast_period": 26, "slow_period": 12}, 26 + 9 - 1},
		{"macd", map[string]float64{"fast_period": 5, "slow_period": 5, "signal_period": 1}, 5},
		{"sma", map[string]float64{"time_period": 1}, 1},
		{"ema", map[string]float64{"time_period": 1}, 1},
		{"rsi", map[string]float64{"time_period": 1}, 2},
		{"roc", map[string]float64{"time_period": 1}, 2},
		{"bbands", map[string]float64{"time_period": 1}, 1},
		{"macd", map[string]float64{"fast_period": 1, "slow_period": 1, "signal_period": 1}, 1},
		{"sma", map[string]float64{"time_period": 800}, 800},
		{"rsi", map[string]float64{"time_period": 800}, 801},
		{"macd", map[string]float64{"fast_period": 800, "slow_period": 800, "signal_period": 800}, 1599},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, p := resolve(t, tt.name, tt.params)
			c := d.New(p)
			if got := c.Warmup(); got != tt.want {
				t.Errorf("Warmup() = %d, want %d", got, tt.want)
			}
			const sentinel = -12345.0
			out := make([]float64, len(d.Outputs))
			for n := 1; n <= tt.want; n++ {
				for o := range out {
					out[o] = sentinel
				}
				ok := c.Update(100+float64(n%7), out)
				if ok != (n == tt.want) {
					t.Fatalf("Update number %d returned %v, want true first at %d", n, ok, tt.want)
				}
				if !ok && slices.ContainsFunc(out, func(x float64) bool { return x != sentinel }) {
					t.Fatalf("Update number %d returned false but wrote %v", n, out)
				}
			}
		})
	}
}

// Hand-computed series: each want is the expected outputs after each close,
// nil where no value exists yet.
func TestSeeding(t *testing.T) {
	sqrt := math.Sqrt
	tests := []struct {
		name   string
		params map[string]float64
		closes []float64
		want   [][]float64
	}{
		{"sma(3)", map[string]float64{"time_period": 3}, []float64{1, 2, 3, 4, 6},
			[][]float64{nil, nil, {2}, {3}, {13.0 / 3}}},
		{"ema(3)", map[string]float64{"time_period": 3}, []float64{1, 2, 3, 4, 5},
			// Seed mean(1,2,3) = 2, then k = 0.5: 4*0.5+2*0.5, 5*0.5+3*0.5.
			[][]float64{nil, nil, {2}, {3}, {4}}},
		{"rsi(2) mixed", map[string]float64{"time_period": 2}, []float64{10, 12, 11, 13},
			// Changes +2, -1, +2. Seed gain 1, loss 0.5 (rs 2); then gain
			// (1+2)/2 = 1.5, loss (0.5+0)/2 = 0.25 (rs 6).
			[][]float64{nil, nil, {100 - 100.0/3}, {100 - 100.0/7}}},
		{"rsi(2) up then flat", map[string]float64{"time_period": 2}, []float64{10, 11, 12, 12, 12, 12},
			[][]float64{nil, nil, {100}, {100}, {100}, {100}}},
		{"rsi(2) flat from the start", map[string]float64{"time_period": 2}, []float64{5, 5, 5, 5},
			[][]float64{nil, nil, {100}, {100}}},
		{"rsi(2) all down", map[string]float64{"time_period": 2}, []float64{10, 9, 8, 7},
			[][]float64{nil, nil, {0}, {0}}},
		{"roc(2)", map[string]float64{"time_period": 2}, []float64{100, 110, 121, 99},
			[][]float64{nil, nil, {21}, {-10}}},
		{"bbands(3, 2)", map[string]float64{"time_period": 3, "sd": 2}, []float64{1, 2, 3, 4, 6},
			// Population deviation: [1,2,3] -> sqrt(2/3); [3,4,6] -> mean 13/3,
			// squares 16/9+1/9+25/9 = 42/9, deviation sqrt(14/9).
			[][]float64{nil, nil,
				{2 + 2*sqrt(2.0/3), 2, 2 - 2*sqrt(2.0/3)},
				{3 + 2*sqrt(2.0/3), 3, 3 - 2*sqrt(2.0/3)},
				{13.0/3 + 2*sqrt(14.0/9), 13.0 / 3, 13.0/3 - 2*sqrt(14.0/9)}}},
		{"bbands(3, 0)", map[string]float64{"time_period": 3, "sd": 0}, []float64{1, 2, 3},
			[][]float64{nil, nil, {2, 2, 2}}},
		{"macd(2,4,3)", map[string]float64{"fast_period": 2, "slow_period": 4, "signal_period": 3},
			[]float64{2, 4, 8, 6, 10, 12, 9, 15},
			// ema(2): 3, 19/3, 55/9, 235/27, 883/81, 2341/243, 9631/729 from close 2;
			// ema(4): 5, 7, 9, 9, 11.4 from close 4; macd from close 4:
			// 10/9, 46/27, 154/81, 154/243, 6602/3645. The signal seeds at
			// mean(10/9, 46/27, 154/81) = 382/243, then k = 0.5.
			[][]float64{nil, nil, nil, nil, nil,
				{154.0 / 81, 382.0 / 243, 80.0 / 243},
				{154.0 / 243, 268.0 / 243, -114.0 / 243},
				{6602.0 / 3645, 5311.0 / 3645, 1291.0 / 3645}}},
		{"macd(4,2,3) fast above slow", map[string]float64{"fast_period": 4, "slow_period": 2, "signal_period": 3},
			[]float64{2, 4, 8, 6, 10, 12},
			[][]float64{nil, nil, nil, nil, nil,
				{-154.0 / 81, -382.0 / 243, -80.0 / 243}}},
		// Period 1 everywhere: the indicator of a single candle.
		{"sma(1)", map[string]float64{"time_period": 1}, []float64{3, 5, 4},
			[][]float64{{3}, {5}, {4}}},
		{"ema(1)", map[string]float64{"time_period": 1}, []float64{3, 5, 4},
			[][]float64{{3}, {5}, {4}}},
		{"bbands(1)", map[string]float64{"time_period": 1}, []float64{3, 5},
			[][]float64{{3, 3, 3}, {5, 5, 5}}},
		// rsi(1) is the direction of the last change: up 100, down 0, flat 100.
		{"rsi(1)", map[string]float64{"time_period": 1}, []float64{10, 11, 9, 9, 12},
			[][]float64{nil, {100}, {0}, {100}, {100}}},
		{"roc(1)", map[string]float64{"time_period": 1}, []float64{100, 110, 99},
			[][]float64{nil, {10}, {-10}}},
		{"macd(1,1,1)", map[string]float64{"fast_period": 1, "slow_period": 1, "signal_period": 1}, []float64{3, 5},
			[][]float64{{0, 0, 0}, {0, 0, 0}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			name, _, _ := strings.Cut(tt.name, "(")
			d, p := resolve(t, name, tt.params)
			got := run(d, p, tt.closes)
			for i := range tt.closes {
				if (got[i] == nil) != (tt.want[i] == nil) {
					t.Fatalf("after close %d: got %v, want %v", i+1, got[i], tt.want[i])
				}
				for o := range tt.want[i] {
					if math.Abs(got[i][o]-tt.want[i][o]) > 1e-12 {
						t.Errorf("after close %d: %s = %v, want %v", i+1, d.Outputs[o], got[i][o], tt.want[i][o])
					}
				}
				if d.Name == "macd" && got[i] != nil && got[i][2] != got[i][0]-got[i][1] {
					t.Errorf("after close %d: macd_hist %v != macd - macd_signal", i+1, got[i][2])
				}
			}
		})
	}
}

// Params are read by name, so their order does not matter.
func TestNewReadsParamsByName(t *testing.T) {
	d, p := resolve(t, "macd", nil)
	reversed := slices.Clone(p)
	slices.Reverse(reversed)
	closes := loadFixture(t).closes()
	want, got := run(d, p, closes), run(d, reversed, closes)
	for i := range want {
		if !slices.Equal(got[i], want[i]) {
			t.Fatalf("after close %d: reversed params give %v, want %v", i+1, got[i], want[i])
		}
	}
}

func TestUpdateDoesNotAllocate(t *testing.T) {
	longest := map[string]map[string]float64{
		"sma":    {"time_period": 800},
		"ema":    {"time_period": 800},
		"rsi":    {"time_period": 800},
		"roc":    {"time_period": 800},
		"bbands": {"time_period": 800},
		"macd":   {"fast_period": 800, "slow_period": 800, "signal_period": 800},
	}
	for _, name := range Names() {
		for _, params := range []map[string]float64{nil, longest[name]} {
			d, p := resolve(t, name, params)
			c := d.New(p)
			out := make([]float64, len(d.Outputs))
			x := 0.0
			// More runs than the longest warm-up, so both phases are measured.
			allocs := testing.AllocsPerRun(2000, func() {
				x++
				c.Update(100+math.Mod(x, 13), out)
			})
			if allocs != 0 {
				t.Errorf("%s %v: Update allocates %v times per call", name, p, allocs)
			}
		}
	}
}

// Two calculators from one definition share no state: fed interleaved, each
// gives what it gives alone.
func TestCalculatorsAreIndependent(t *testing.T) {
	closes := loadFixture(t).closes()
	other := slices.Clone(closes)
	slices.Reverse(other)
	for _, name := range Names() {
		t.Run(name, func(t *testing.T) {
			d, p := resolve(t, name, nil)
			want := run(d, p, closes)
			a, b := d.New(p), d.New(p)
			outA, outB := make([]float64, len(d.Outputs)), make([]float64, len(d.Outputs))
			for i := range closes {
				okA := a.Update(closes[i], outA)
				b.Update(other[i], outB)
				if okA != (want[i] != nil) || okA && !slices.Equal(outA, want[i]) {
					t.Fatalf("after close %d: got %v (%v), alone %v", i+1, outA, okA, want[i])
				}
			}
		})
	}
}

func BenchmarkUpdate(b *testing.B) {
	closes := loadFixture(b).closes()
	for _, name := range Names() {
		b.Run(name, func(b *testing.B) {
			d, p := resolve(b, name, nil)
			c := d.New(p)
			out := make([]float64, len(d.Outputs))
			i := 0
			for b.Loop() {
				c.Update(closes[i], out)
				i++
				if i == len(closes) {
					i = 0
				}
			}
		})
	}
}
