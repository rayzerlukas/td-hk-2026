package rfc3339

import (
	"testing"
	"time"
)

func TestFormat(t *testing.T) {
	tests := []struct {
		name string
		in   time.Time
		want string
	}{
		{"whole second", time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC), "2026-12-12T15:00:00.000Z"},
		{"milliseconds", time.Date(2026, 12, 12, 15, 0, 0, 480_000_000, time.UTC), "2026-12-12T15:00:00.480Z"},
		{"microseconds", time.Date(2026, 12, 12, 15, 0, 0, 480_123_000, time.UTC), "2026-12-12T15:00:00.480123Z"},
		{"nanoseconds are truncated", time.Date(2026, 12, 12, 15, 0, 0, 480_123_999, time.UTC), "2026-12-12T15:00:00.480123Z"},
		{"other zone becomes UTC", time.Date(2026, 12, 12, 19, 0, 0, 0, time.FixedZone("GST", 4*3600)), "2026-12-12T15:00:00.000Z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Format(tt.in); got != tt.want {
				t.Errorf("Format() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParse(t *testing.T) {
	want := time.Date(2026, 12, 12, 15, 0, 0, 120_000_000, time.UTC)
	tests := []struct {
		name    string
		in      string
		want    time.Time
		wantErr bool
	}{
		{"milliseconds, Z", "2026-12-12T15:00:00.120Z", want, false},
		{"offset", "2026-12-12T19:00:00.120+04:00", want, false},
		{"microseconds", "2026-12-12T15:00:00.120000Z", want, false},
		{"no fraction", "2026-12-12T15:00:00Z", want.Truncate(time.Second), false},
		{"date only", "2026-12-12", time.Time{}, true},
		{"no zone", "2026-12-12T15:00:00", time.Time{}, true},
		{"garbage", "yesterday", time.Time{}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Parse(tt.in)
			if (err != nil) != tt.wantErr {
				t.Fatalf("Parse() error = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && !got.Equal(tt.want) {
				t.Errorf("Parse() = %v, want %v", got, tt.want)
			}
			if !tt.wantErr && got.Location() != time.UTC {
				t.Errorf("Parse() location = %v, want UTC", got.Location())
			}
		})
	}
}

func TestRoundTrip(t *testing.T) {
	const in = "2026-12-12T15:00:00.480Z"
	got, err := Parse(in)
	if err != nil {
		t.Fatal(err)
	}
	if out := Format(got); out != in {
		t.Errorf("round trip = %q, want %q", out, in)
	}
}
