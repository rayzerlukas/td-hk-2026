package condition

import (
	"slices"
	"strings"
)

// Field is a number from a Twelve Data fundamentals response, written as the
// endpoint followed by the path inside its response.
type Field struct {
	Endpoint string   // first segment of the path, e.g. "statistics"
	Path     []string // the remaining segments, e.g. ["valuations_metrics", "trailing_pe"]

	ref Ref
}

const fieldExample = `"statistics.valuations_metrics.trailing_pe"`

func init() {
	registerOperand("field", parseField)
}

func parseField(v any, at *path) (Operand, error) {
	written, ok := v.(string)
	if !ok {
		return nil, errorf(at, "must be a string of the form <endpoint>.<path>, e.g. %s", fieldExample)
	}
	segments := strings.Split(written, ".")
	if len(segments) < 2 {
		return nil, errorf(at, "%q has no path after the endpoint; expected <endpoint>.<path>, e.g. %s", written, fieldExample)
	}
	if slices.Contains(segments, "") {
		return nil, errorf(at, "%q has an empty segment; expected <endpoint>.<path>, e.g. %s", written, fieldExample)
	}
	if !isEndpoint(segments[0]) {
		// The endpoint becomes part of a request URL, so it is held to the
		// characters Twelve Data's endpoint names consist of.
		return nil, errorf(at, "endpoint %q may contain only a-z, 0-9 and _", segments[0])
	}
	return &Field{
		Endpoint: segments[0],
		Path:     segments[1:],
		ref:      Ref{Kind: RefField, Key: written},
	}, nil
}

func isEndpoint(s string) bool {
	for _, r := range s {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '_' {
			return false
		}
	}
	return true
}

// Ref returns the reference to the field's value.
func (f *Field) Ref() (Ref, bool) {
	return f.ref, true
}

// Value reads the field from s.
func (f *Field) Value(s Snapshot) (float64, bool) {
	return s.Value(f.ref)
}

// Label returns the path as the rule wrote it.
func (f *Field) Label() string {
	return f.ref.Key
}

func (f *Field) scope() (scope, string) {
	return scopeDaily, "field " + f.ref.Key
}
