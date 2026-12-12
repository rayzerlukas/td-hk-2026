package condition

import "fmt"

// Error is a validation error: where in the JSON, and what to fix. Traders
// and AI agents read it straight from the 400 response, so the path points at
// the offending element and the message lists what is allowed.
type Error struct {
	Path    string // e.g. "condition.all[1].left.indicator.interval"
	Message string // e.g. `unsupported interval "13min"; supported: 1min, 5min, 15min, 30min, 1h, 1day`
}

// Error returns the path and the message as one line.
func (e *Error) Error() string {
	return e.Path + ": " + e.Message
}

func errorf(at *path, format string, args ...any) *Error {
	return &Error{Path: at.String(), Message: fmt.Sprintf(format, args...)}
}
