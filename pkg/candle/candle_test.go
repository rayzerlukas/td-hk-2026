package candle

import (
	"testing"
	"time"
)

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return t
}

func mustLookup(t *testing.T, name string) Interval {
	t.Helper()
	i, ok := Lookup(name)
	if !ok {
		t.Fatalf("Lookup(%q) not found", name)
	}
	return i
}

// The rule language (app/rule/condition.StreamIntervals) accepts exactly these
// names; pkg must not import app, so the list is repeated here.
func TestLookupStreamIntervals(t *testing.T) {
	tests := []struct {
		name string
		want time.Duration
	}{
		{"1min", time.Minute},
		{"5min", 5 * time.Minute},
		{"15min", 15 * time.Minute},
		{"30min", 30 * time.Minute},
		{"1h", time.Hour},
	}
	for _, tt := range tests {
		i := mustLookup(t, tt.name)
		if i.Name != tt.name || i.Duration != tt.want {
			t.Errorf("Lookup(%q) = %+v, want duration %v", tt.name, i, tt.want)
		}
	}
	if len(intervals) != len(tests) {
		t.Errorf("%d intervals defined, want %d", len(intervals), len(tests))
	}
	for _, name := range []string{"1day", "2min", "1H", ""} {
		if _, ok := Lookup(name); ok {
			t.Errorf("Lookup(%q) found an interval the stream does not build", name)
		}
	}
}

func TestStart(t *testing.T) {
	tests := []struct {
		interval string
		t        string
		want     string
	}{
		{"1min", "2026-12-12T10:00:00Z", "2026-12-12T10:00:00Z"},
		{"1min", "2026-12-12T09:59:59.999999999Z", "2026-12-12T09:59:00Z"},
		{"1min", "2026-12-12T10:00:59.5Z", "2026-12-12T10:00:00Z"},
		{"5min", "2026-12-12T10:05:00Z", "2026-12-12T10:05:00Z"},
		{"5min", "2026-12-12T10:04:59.999999999Z", "2026-12-12T10:00:00Z"},
		{"5min", "2026-12-12T10:07:10Z", "2026-12-12T10:05:00Z"},
		{"15min", "2026-12-12T10:15:00Z", "2026-12-12T10:15:00Z"},
		{"15min", "2026-12-12T10:14:59.999999999Z", "2026-12-12T10:00:00Z"},
		{"15min", "2026-12-12T10:44:00Z", "2026-12-12T10:30:00Z"},
		{"30min", "2026-12-12T10:30:00Z", "2026-12-12T10:30:00Z"},
		{"30min", "2026-12-12T10:29:59.999999999Z", "2026-12-12T10:00:00Z"},
		{"1h", "2026-12-12T11:00:00Z", "2026-12-12T11:00:00Z"},
		{"1h", "2026-12-12T10:59:59.999999999Z", "2026-12-12T10:00:00Z"},
		// Across midnight and a year end.
		{"1h", "2026-12-31T23:59:59Z", "2026-12-31T23:00:00Z"},
		{"1h", "2027-01-01T00:00:00Z", "2027-01-01T00:00:00Z"},
		{"30min", "2026-12-13T00:00:00.000000001Z", "2026-12-13T00:00:00Z"},
		{"1min", "2026-12-12T23:59:59.999999999Z", "2026-12-12T23:59:00Z"},
		// Another zone is the same instant; the candle start is in UTC.
		{"1h", "2026-12-12T14:30:00+04:00", "2026-12-12T10:00:00Z"},
		{"30min", "2026-12-12T15:45:00+05:30", "2026-12-12T10:00:00Z"},
		// Before 1970 the Unix time is negative: it must floor, not truncate toward zero.
		{"1min", "1969-12-31T23:59:59.5Z", "1969-12-31T23:59:00Z"},
		{"1min", "1969-12-31T23:59:00Z", "1969-12-31T23:59:00Z"},
		{"5min", "1969-12-31T23:58:00Z", "1969-12-31T23:55:00Z"},
		{"1h", "1969-12-31T23:00:00Z", "1969-12-31T23:00:00Z"},
		{"1h", "1969-12-31T22:59:59.999999999Z", "1969-12-31T22:00:00Z"},
		{"15min", "1900-06-15T12:14:00Z", "1900-06-15T12:00:00Z"},
		{"1h", "1970-01-01T00:00:00Z", "1970-01-01T00:00:00Z"},
	}
	for _, tt := range tests {
		t.Run(tt.interval+" "+tt.t, func(t *testing.T) {
			got := mustLookup(t, tt.interval).Start(at(tt.t))
			if !got.Equal(at(tt.want)) || got.Location() != time.UTC {
				t.Errorf("Start(%s) = %v, want %s", tt.t, got, tt.want)
			}
		})
	}
}

type tick struct {
	t     string
	price float64
}

type closedCandle struct {
	start string
	close float64
}

func feed(b *Builder, ticks []tick) []closedCandle {
	var got []closedCandle
	for _, tk := range ticks {
		if c, ok := b.Add(at(tk.t), tk.price); ok {
			got = append(got, closedCandle{c.Start.Format(time.RFC3339), c.Close})
		}
	}
	return got
}

func TestBuilder(t *testing.T) {
	tests := []struct {
		name  string
		ticks []tick
		want  []closedCandle
	}{
		{"ticks in one candle close nothing", []tick{
			{"2026-12-12T10:00:01Z", 1}, {"2026-12-12T10:00:30Z", 2}, {"2026-12-12T10:00:59Z", 3},
		}, nil},
		{"the next candle's first tick closes the previous one at its last price", []tick{
			{"2026-12-12T10:00:01Z", 1}, {"2026-12-12T10:00:30Z", 2}, {"2026-12-12T10:01:02Z", 3},
		}, []closedCandle{{"2026-12-12T10:00:00Z", 2}}},
		{"a jump over empty intervals closes exactly one candle", []tick{
			{"2026-12-12T10:00:30Z", 1}, {"2026-12-12T10:07:10Z", 2}, {"2026-12-12T10:07:50Z", 3}, {"2026-12-12T10:08:00Z", 4},
		}, []closedCandle{{"2026-12-12T10:00:00Z", 1}, {"2026-12-12T10:07:00Z", 3}}},
		{"equal timestamps: the last one sets the close", []tick{
			{"2026-12-12T10:00:00Z", 1}, {"2026-12-12T10:00:00Z", 2}, {"2026-12-12T10:00:00Z", 3},
			{"2026-12-12T10:01:00Z", 4}, {"2026-12-12T10:01:00Z", 5}, {"2026-12-12T10:02:00Z", 6},
		}, []closedCandle{{"2026-12-12T10:00:00Z", 3}, {"2026-12-12T10:01:00Z", 5}}},
		{"a tick exactly on a boundary opens the new candle", []tick{
			{"2026-12-12T10:00:10Z", 1}, {"2026-12-12T10:00:59.999999999Z", 2}, {"2026-12-12T10:01:00Z", 3},
		}, []closedCandle{{"2026-12-12T10:00:00Z", 2}}},
		{"an older tick is ignored", []tick{
			{"2026-12-12T10:01:10Z", 1}, {"2026-12-12T10:00:50Z", 9}, {"2026-12-12T10:02:00Z", 3},
		}, []closedCandle{{"2026-12-12T10:01:00Z", 1}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := feed(NewBuilder(mustLookup(t, "1min")), tt.ticks)
			if len(got) != len(tt.want) {
				t.Fatalf("closed %v, want %v", got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("closed %v, want %v", got, tt.want)
				}
			}
		})
	}
}

func TestBuilderOpen(t *testing.T) {
	b := NewBuilder(mustLookup(t, "5min"))
	if c, ok := b.Open(); ok {
		t.Fatalf("Open() before any tick = %+v, true", c)
	}
	b.Add(at("2026-12-12T10:03:00Z"), 1)
	b.Add(at("2026-12-12T10:04:00Z"), 2)
	if c, ok := b.Open(); !ok || !c.Start.Equal(at("2026-12-12T10:00:00Z")) || c.Close != 2 {
		t.Errorf("Open() = %+v, %v; want the 10:00 candle at 2", c, ok)
	}
	b.Add(at("2026-12-12T10:05:00Z"), 3)
	if c, ok := b.Open(); !ok || !c.Start.Equal(at("2026-12-12T10:05:00Z")) || c.Close != 3 {
		t.Errorf("Open() = %+v, %v; want the 10:05 candle at 3", c, ok)
	}
}

func TestBuilderResume(t *testing.T) {
	b := NewBuilder(mustLookup(t, "1min"))
	b.Resume(at("2026-12-12T10:00:30Z"), 42)
	if c, ok := b.Open(); !ok || !c.Start.Equal(at("2026-12-12T10:00:00Z")) || c.Close != 42 {
		t.Errorf("Open() after Resume = %+v, %v; want the 10:00 candle at 42", c, ok)
	}
	c, ok := b.Add(at("2026-12-12T10:01:05Z"), 43)
	if !ok || !c.Start.Equal(at("2026-12-12T10:00:00Z")) || c.Close != 42 {
		t.Errorf("Add after Resume closed %+v, %v; want the 10:00 candle at 42", c, ok)
	}

	// Resume replaces a candle already open.
	b.Resume(at("2026-12-12T10:05:00Z"), 7)
	if c, ok := b.Add(at("2026-12-12T10:05:30Z"), 8); ok {
		t.Errorf("tick in the resumed candle closed %+v", c)
	}
	if c, ok := b.Add(at("2026-12-12T10:06:00Z"), 9); !ok || !c.Start.Equal(at("2026-12-12T10:05:00Z")) || c.Close != 8 {
		t.Errorf("closed %+v, %v; want the 10:05 candle at 8", c, ok)
	}
}

// Every candle of a longer interval must close at the close of its last
// 1min candle: the builders agree on alignment and on which tick is last.
func TestBuildersAgreeAcrossIntervals(t *testing.T) {
	var ticks []tick
	base := at("2026-12-12T22:00:00Z")
	step := 37 * time.Second
	for i := range 600 { // a bit over six hours, across midnight
		ticks = append(ticks, tick{base.Add(time.Duration(i) * step).Format(time.RFC3339Nano), float64(1000 + i)})
	}
	// A gap of 47 minutes, then more ticks.
	gap := base.Add(600*step + 47*time.Minute)
	for i := range 100 {
		ticks = append(ticks, tick{gap.Add(time.Duration(i) * step).Format(time.RFC3339Nano), float64(5000 + i)})
	}

	minute := mustLookup(t, "1min")
	ones := feed(NewBuilder(minute), ticks)
	lastOneMin := map[string]closedCandle{} // longer candle start -> last 1min candle in it
	for _, name := range []string{"5min", "15min", "30min", "1h"} {
		i := mustLookup(t, name)
		clear(lastOneMin)
		for _, c := range ones {
			lastOneMin[i.Start(at(c.start)).Format(time.RFC3339)] = c
		}
		got := feed(NewBuilder(i), ticks)
		if len(got) == 0 {
			t.Fatalf("%s: no candle closed", name)
		}
		for _, c := range got {
			one, ok := lastOneMin[c.start]
			if !ok {
				t.Errorf("%s candle %s has no 1min candle", name, c.start)
				continue
			}
			if c.close != one.close {
				t.Errorf("%s candle %s closed at %v, its last 1min candle (%s) at %v", name, c.start, c.close, one.start, one.close)
			}
		}
		// Every candle that had a tick is closed, except the last, still open.
		starts := map[time.Time]bool{}
		for _, tk := range ticks {
			starts[i.Start(at(tk.t))] = true
		}
		if want := len(starts) - 1; len(got) != want {
			t.Errorf("%s: %d candles closed, want %d", name, len(got), want)
		}
	}
}

func TestBuilderAddDoesNotAllocate(t *testing.T) {
	b := NewBuilder(mustLookup(t, "1min"))
	now := at("2026-12-12T10:00:00Z")
	allocs := testing.AllocsPerRun(1000, func() {
		now = now.Add(7 * time.Second)
		b.Add(now, 1)
	})
	if allocs != 0 {
		t.Errorf("Add allocates %v times per call", allocs)
	}
}
