package condition

import (
	"maps"
	"testing"
)

// snapshot is a map-backed Snapshot: a missing key is a value that does not exist.
type snapshot map[Ref]float64

func (s snapshot) Value(ref Ref) (float64, bool) {
	v, ok := s[ref]
	return v, ok
}

// countingSnapshot records how often it is read.
type countingSnapshot struct {
	snapshot
	reads int
}

func (s *countingSnapshot) Value(ref Ref) (float64, bool) {
	s.reads++
	return s.snapshot.Value(ref)
}

var (
	leftRef  = Ref{Kind: RefPrice}
	rightRef = Ref{Kind: RefField, Key: "statistics.right"}
)

// sides builds a snapshot with both sides of the comparison used in TestOperators.
func sides(left, right float64) snapshot {
	return snapshot{leftRef: left, rightRef: right}
}

func TestOperators(t *testing.T) {
	onlyLeft := snapshot{leftRef: 1}
	onlyRight := snapshot{rightRef: 1}
	empty := snapshot{}

	tests := []struct {
		op    string
		name  string
		first bool // no previous snapshot at all
		prev  snapshot
		cur   snapshot
		want  bool
	}{
		{"gt", "above", false, sides(0, 0), sides(2, 1), true},
		{"gt", "equal", false, sides(0, 0), sides(1, 1), false},
		{"gt", "below", false, sides(5, 0), sides(1, 2), false},
		{"gt", "first evaluation", true, nil, sides(2, 1), true},
		{"gt", "previous values missing", false, empty, sides(2, 1), true},
		{"gt", "current left missing", false, sides(2, 1), onlyRight, false},
		{"gt", "current right missing", false, sides(2, 1), onlyLeft, false},

		{"gte", "above", false, sides(0, 0), sides(2, 1), true},
		{"gte", "equal", false, sides(0, 0), sides(1, 1), true},
		{"gte", "below", false, sides(0, 0), sides(1, 2), false},
		{"gte", "first evaluation", true, nil, sides(1, 1), true},
		{"gte", "current right missing", false, sides(1, 1), onlyLeft, false},

		{"lt", "below", false, sides(0, 0), sides(1, 2), true},
		{"lt", "equal", false, sides(0, 0), sides(1, 1), false},
		{"lt", "above", false, sides(0, 5), sides(2, 1), false},
		{"lt", "first evaluation", true, nil, sides(1, 2), true},
		{"lt", "current left missing", false, sides(1, 2), onlyRight, false},

		{"lte", "below", false, sides(0, 0), sides(1, 2), true},
		{"lte", "equal", false, sides(0, 0), sides(1, 1), true},
		{"lte", "above", false, sides(0, 0), sides(2, 1), false},
		{"lte", "first evaluation", true, nil, sides(1, 1), true},
		{"lte", "current values missing", false, sides(1, 1), empty, false},

		{"crosses_above", "from below to above", false, sides(1, 2), sides(3, 2), true},
		{"crosses_above", "from equal to above", false, sides(2, 2), sides(3, 2), true},
		{"crosses_above", "from below to equal", false, sides(1, 2), sides(2, 2), false},
		{"crosses_above", "stays above", false, sides(3, 2), sides(4, 2), false},
		{"crosses_above", "stays below", false, sides(0, 2), sides(1, 2), false},
		{"crosses_above", "from above to below", false, sides(3, 2), sides(1, 2), false},
		{"crosses_above", "the right side moves under the left", false, sides(2, 3), sides(2, 1), true},
		{"crosses_above", "first evaluation", true, nil, sides(3, 2), false},
		{"crosses_above", "previous values missing", false, empty, sides(3, 2), false},
		{"crosses_above", "previous left missing", false, onlyRight, sides(3, 2), false},
		{"crosses_above", "previous right missing", false, onlyLeft, sides(3, 2), false},
		{"crosses_above", "current left missing", false, sides(1, 2), onlyRight, false},
		{"crosses_above", "current right missing", false, sides(1, 2), onlyLeft, false},

		{"crosses_below", "from above to below", false, sides(3, 2), sides(1, 2), true},
		{"crosses_below", "from equal to below", false, sides(2, 2), sides(1, 2), true},
		{"crosses_below", "from above to equal", false, sides(3, 2), sides(2, 2), false},
		{"crosses_below", "stays below", false, sides(1, 2), sides(0, 2), false},
		{"crosses_below", "stays above", false, sides(4, 2), sides(3, 2), false},
		{"crosses_below", "from below to above", false, sides(1, 2), sides(3, 2), false},
		{"crosses_below", "first evaluation", true, nil, sides(1, 2), false},
		{"crosses_below", "previous values missing", false, empty, sides(1, 2), false},
		{"crosses_below", "previous right missing", false, onlyLeft, sides(0, 2), false},
		{"crosses_below", "current left missing", false, sides(3, 2), onlyRight, false},
	}
	for _, tt := range tests {
		t.Run(tt.op+"/"+tt.name, func(t *testing.T) {
			c := mustParse(t, `{"left": {"price": {}}, "op": "`+tt.op+`", "right": {"field": "statistics.right"}}`)
			// A nil map in the interface would not be a nil Snapshot.
			var prev Snapshot
			if !tt.first {
				prev = tt.prev
			}
			if got := c.Eval(prev, tt.cur); got != tt.want {
				t.Errorf("Eval(%v, %v) = %v, want %v", tt.prev, tt.cur, got, tt.want)
			}
		})
	}
}

// Comparisons are exact: no tolerance turns "almost above" into a crossing.
func TestOperatorsAreExact(t *testing.T) {
	c := mustParse(t, `{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}}`)
	steps := []struct {
		price float64
		want  bool
	}{
		{1.0849, false},
		{1.085, false},              // equal is not above
		{1.0850000000000002, true},  // one step of float64 above
		{1.09, false},               // already above
		{1.085, false},              // back to equal
		{1.0850000000000002, true},  // above again from equal
		{1.0849999999999997, false}, // one step below
	}
	var prev Snapshot
	for i, step := range steps {
		cur := snapshot{priceRef: step.price}
		if got := c.Eval(prev, cur); got != step.want {
			t.Errorf("step %d (price %v): Eval = %v, want %v", i, step.price, got, step.want)
		}
		prev = cur
	}
}

// A constant has no previous value on a rule's first evaluation either.
func TestCrossingOfConstantsOnFirstEvaluation(t *testing.T) {
	c := mustParse(t, `{"left": {"value": 2}, "op": "crosses_above", "right": {"value": 1}}`)
	if c.Eval(nil, snapshot{}) {
		t.Error("Eval(nil, cur) = true for a crossing, want false")
	}
}

// Only crossing operators look at the previous snapshot.
func TestPreviousSnapshotIsReadOnlyByCrossings(t *testing.T) {
	tests := []struct {
		op        string
		prevReads int
	}{
		{"gt", 0}, {"gte", 0}, {"lt", 0}, {"lte", 0},
		{"crosses_above", 2}, {"crosses_below", 2},
	}
	for _, tt := range tests {
		t.Run(tt.op, func(t *testing.T) {
			c := mustParse(t, `{"left": {"price": {}}, "op": "`+tt.op+`", "right": {"field": "statistics.right"}}`)
			prev := &countingSnapshot{snapshot: sides(1, 2)}
			cur := &countingSnapshot{snapshot: sides(3, 2)}
			c.Eval(prev, cur)
			if prev.reads != tt.prevReads {
				t.Errorf("previous snapshot read %d times, want %d", prev.reads, tt.prevReads)
			}
			if cur.reads != 2 {
				t.Errorf("current snapshot read %d times, want 2", cur.reads)
			}
		})
	}
}

func TestEvalNesting(t *testing.T) {
	const (
		yes = `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`    // true at price 2
		no  = `{"left": {"price": {}}, "op": "lt", "right": {"value": 1}}`    // false at price 2
		gap = `{"left": {"field": "a.b"}, "op": "gt", "right": {"value": 1}}` // the field does not exist
	)
	tests := []struct {
		name string
		raw  string
		want bool
	}{
		{"all of true", `{"all": [` + yes + `, ` + yes + `]}`, true},
		{"all with one false", `{"all": [` + yes + `, ` + no + `, ` + yes + `]}`, false},
		{"all with a missing value", `{"all": [` + yes + `, ` + gap + `]}`, false},
		{"any of false", `{"any": [` + no + `, ` + no + `]}`, false},
		{"any with one true", `{"any": [` + no + `, ` + yes + `]}`, true},
		{"any with a missing value and a true", `{"any": [` + gap + `, ` + yes + `]}`, true},
		{"single element all", `{"all": [` + no + `]}`, false},
		{"single element any", `{"any": [` + yes + `]}`, true},
		{"all of any", `{"all": [{"any": [` + no + `, ` + yes + `]}, ` + yes + `]}`, true},
		{"all of failing any", `{"all": [{"any": [` + no + `, ` + no + `]}, ` + yes + `]}`, false},
		{"any of all", `{"any": [{"all": [` + yes + `, ` + no + `]}, {"all": [` + yes + `, ` + yes + `]}]}`, true},
		{"any of failing all", `{"any": [{"all": [` + yes + `, ` + no + `]}, {"all": [` + no + `, ` + yes + `]}]}`, false},
		{"four levels", `{"all": [` + yes + `, {"any": [` + no + `, {"all": [` + yes + `, {"any": [` + no + `, ` + yes + `]}]}]}]}`, true},
		{"four levels, false at the bottom", `{"all": [` + yes + `, {"any": [` + no + `, {"all": [` + yes + `, {"any": [` + no + `, ` + gap + `]}]}]}]}`, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := mustParse(t, tt.raw)
			if got := c.Eval(nil, snapshot{priceRef: 2}); got != tt.want {
				t.Errorf("Eval = %v, want %v", got, tt.want)
			}
		})
	}
}

// The README's rule over a sequence of ticks: it holds only on the tick that
// crosses while the RSI is low.
func TestEvalReadmeRule(t *testing.T) {
	c := mustParse(t, readmeRule)
	rsi, _ := c.Operands()[1].Ref()
	steps := []struct {
		price  float64
		rsi    float64
		hasRSI bool
		want   bool
	}{
		{1.0849, 35, true, false}, // first evaluation: no previous price
		{1.0852, 35, true, true},  // crosses with a low RSI
		{1.0855, 35, true, false}, // already above
		{1.0840, 35, true, false},
		{1.0851, 45, true, false}, // crosses, but the RSI is not low
		{1.0840, 35, true, false},
		{1.0851, 0, false, false}, // crosses, but the RSI does not exist yet
		{1.0840, 39.99, true, false},
		{1.0851, 39.99, true, true},
	}
	var prev Snapshot
	for i, step := range steps {
		cur := snapshot{priceRef: step.price}
		if step.hasRSI {
			cur[rsi] = step.rsi
		}
		if got := c.Eval(prev, cur); got != step.want {
			t.Errorf("step %d (price %v, rsi %v): Eval = %v, want %v", i, step.price, step.rsi, got, step.want)
		}
		prev = cur
	}
}

func TestValues(t *testing.T) {
	c := mustParse(t, `{"all": [
		{"left": {"price": {}}, "op": "gt", "right": {"value": 1.085}},
		{"left": {"indicator": {"name": "rsi", "interval": "5min"}}, "op": "lt", "right": {"value": 40}},
		{"left": {"indicator": {"name": "macd", "interval": "5min", "output": "macd_hist"}}, "op": "gt", "right": {"price": {}}}
	]}`)
	operands := c.Operands()
	rsi, _ := operands[1].Ref()

	tests := []struct {
		name string
		cur  snapshot
		want map[string]float64
	}{
		{"every value exists; constants are left out",
			snapshot{priceRef: 1.0852, rsi: 38.5, Ref{Kind: RefIndicator, Key: "macd|5min|macd_hist|fast_period=12|signal_period=9|slow_period=26"}: -0.0001},
			map[string]float64{
				"price":                    1.0852,
				"rsi(5min,time_period=14)": 38.5,
				"macd.macd_hist(5min,fast_period=12,signal_period=9,slow_period=26)": -0.0001,
			}},
		{"a value that does not exist is left out",
			snapshot{priceRef: 1.0852, rsi: 38.5},
			map[string]float64{"price": 1.0852, "rsi(5min,time_period=14)": 38.5}},
		{"nothing exists", snapshot{}, map[string]float64{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := c.Values(tt.cur)
			if got == nil {
				t.Fatal("Values returned nil, want a map")
			}
			if !maps.Equal(got, tt.want) {
				t.Errorf("Values = %v, want %v", got, tt.want)
			}
		})
	}
}

// benchRule is an all of an any and two comparisons, with a crossing and
// indicators, as a tick would evaluate it.
const benchRule = `{"all": [
	{"any": [
		{"left": {"price": {}}, "op": "crosses_above", "right": {"indicator": {"name": "sma", "interval": "5min", "time_period": 20}}},
		{"left": {"indicator": {"name": "macd", "interval": "1h", "output": "macd_hist"}}, "op": "gt", "right": {"value": 0}}
	]},
	{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 40}},
	{"left": {"price": {}}, "op": "gte", "right": {"value": 1.08}}
]}`

// benchSnapshots returns a previous and a current snapshot under which every
// comparison of benchRule is evaluated: the crossing is false, so the any goes
// on to its second element.
func benchSnapshots(tb testing.TB, c *Condition) (prev, cur Snapshot) {
	tb.Helper()
	values := []float64{1.0852, 1.0850, 0.0002, 35} // price, sma, macd_hist, rsi
	operands := c.Operands()
	if len(operands) != len(values) {
		tb.Fatalf("benchRule has %d operands, want %d", len(operands), len(values))
	}
	before, now := snapshot{}, snapshot{}
	for i, operand := range operands {
		ref, _ := operand.Ref()
		before[ref] = values[i]
		now[ref] = values[i]
	}
	return before, now
}

// Eval runs for every rule of a symbol on every tick, so it must not allocate.
func TestEvalDoesNotAllocate(t *testing.T) {
	c := mustParse(t, benchRule)
	prev, cur := benchSnapshots(t, c)
	if !c.Eval(prev, cur) {
		t.Fatal("Eval = false, want true: the snapshot must exercise the whole rule")
	}
	if allocs := testing.AllocsPerRun(1000, func() { c.Eval(prev, cur) }); allocs != 0 {
		t.Errorf("Eval allocates %v times per call, want 0", allocs)
	}
}

func BenchmarkEval(b *testing.B) {
	c, err := Parse([]byte(benchRule))
	if err != nil {
		b.Fatal(err)
	}
	prev, cur := benchSnapshots(b, c)
	b.ReportAllocs()
	for b.Loop() {
		c.Eval(prev, cur)
	}
}
