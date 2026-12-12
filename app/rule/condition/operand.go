package condition

import (
	"maps"
	"slices"
	"strings"
)

// The kinds of market value a Ref can name.
const (
	RefPrice     = "price"
	RefIndicator = "indicator"
	RefField     = "field"
)

// Ref identifies one market value an operand reads from a snapshot. It is
// comparable, so data providers use it as a map key.
type Ref struct {
	Kind string // RefPrice, RefIndicator or RefField
	Key  string // canonical within the kind; "" for price
}

// Snapshot gives the operand values of one symbol at one moment.
type Snapshot interface {
	// Value returns the value for ref. ok is false when the value does not exist.
	Value(ref Ref) (v float64, ok bool)
}

// Operand is one side of a comparison. Every operand in a parsed condition is
// a pointer to one of the exported operand types of this package.
type Operand interface {
	// Ref is the market value the operand reads; ok is false for a constant.
	Ref() (ref Ref, ok bool)
	// Value reads the operand from s. For a constant s is ignored.
	Value(s Snapshot) (float64, bool)
	// Label names the operand in an alert's values, e.g. "price", "rsi(5min,time_period=14)".
	Label() string
}

// operandParser builds an operand from the decoded JSON value under its key
// (numbers are json.Number). at is the location of that value, for errors.
type operandParser func(v any, at *path) (Operand, error)

var operandParsers = map[string]operandParser{}

// registerOperand makes an operand type available under its JSON key. Each
// operand's file calls it from init.
func registerOperand(name string, parse operandParser) {
	if _, dup := operandParsers[name]; dup {
		panic("condition: operand " + name + " registered twice")
	}
	operandParsers[name] = parse
}

// OperandNames returns the JSON keys of all operand types, sorted.
func OperandNames() []string {
	return slices.Sorted(maps.Keys(operandParsers))
}

func parseOperand(v any, at *path) (Operand, error) {
	supported := strings.Join(OperandNames(), ", ")
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, errorf(at, "must be an object with exactly one of: %s", supported)
	}
	keys := slices.Sorted(maps.Keys(obj))
	switch len(keys) {
	case 0:
		return nil, errorf(at, "empty operand; supported: %s", supported)
	case 1:
	default:
		return nil, errorf(at, "an operand has exactly one key, found %s; supported: %s", strings.Join(keys, ", "), supported)
	}
	name := keys[0]
	parse, ok := operandParsers[name]
	if !ok {
		return nil, errorf(at, "unknown operand %q; supported: %s", name, supported)
	}
	return parse(obj[name], at.child(name))
}

// scope is the kind of evaluation an operand ties its rule to.
type scope int

const (
	scopeIntraday scope = iota + 1 // needs candles built from the stream
	scopeDaily                     // needs daily data from the REST API
)

// scoped is implemented by operands that exist in one kind of rule only. An
// operand that works in both (price, a constant) does not implement it.
type scoped interface {
	// scope returns the kind and how to name the operand in an error.
	scope() (s scope, what string)
}
