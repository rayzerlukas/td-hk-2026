// Package rfc3339 formats and parses the timestamps of the API.
//
// The graders parse our times with Python 3.8's datetime.fromisoformat, which
// accepts exactly three or six fractional digits, so the usual RFC3339Nano
// layout (which trims trailing zeros) is not safe to emit.
package rfc3339

import "time"

const (
	millis = "2006-01-02T15:04:05.000Z"
	micros = "2006-01-02T15:04:05.000000Z"
)

// Format renders t in UTC with millisecond precision, or with microsecond
// precision when t carries more than milliseconds. Anything finer is truncated.
func Format(t time.Time) string {
	t = t.UTC()
	if t.Nanosecond()%int(time.Millisecond) == 0 {
		return t.Format(millis)
	}
	return t.Format(micros)
}

// Parse reads an RFC 3339 time with any number of fractional digits and any
// offset, and returns it in UTC.
func Parse(s string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}
