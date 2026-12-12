package condition

import (
	"maps"
	"slices"
)

// pair is both sides of a comparison read from one snapshot.
type pair struct {
	left, right float64
	ok          bool // false if either side has no value
}

// operator decides a comparison from the operand values of the previous and
// the current snapshot.
type operator struct {
	holds func(prev, cur pair) bool
	// crossing marks the operators that read prev. For the others the
	// previous values are not looked up at all.
	crossing bool
}

var operators = map[string]operator{}

// registerOperator makes an operator available under its name.
func registerOperator(name string, op operator) {
	if _, dup := operators[name]; dup {
		panic("condition: operator " + name + " registered twice")
	}
	operators[name] = op
}

// OperatorNames returns the names of all operators, sorted.
func OperatorNames() []string {
	return slices.Sorted(maps.Keys(operators))
}

// Crossing reports whether the operator called name is true only at the
// moment of a crossing, so that it needs a previous tick or candle. It is
// false for an unknown name.
func Crossing(name string) bool {
	return operators[name].crossing
}

// A value that does not exist makes every comparison false, so each operator
// requires ok before it compares. The comparisons are plain float64
// comparisons without a tolerance: the reference alerts are computed the same way.
func init() {
	registerOperator("gt", operator{holds: func(_, cur pair) bool {
		return cur.ok && cur.left > cur.right
	}})
	registerOperator("gte", operator{holds: func(_, cur pair) bool {
		return cur.ok && cur.left >= cur.right
	}})
	registerOperator("lt", operator{holds: func(_, cur pair) bool {
		return cur.ok && cur.left < cur.right
	}})
	registerOperator("lte", operator{holds: func(_, cur pair) bool {
		return cur.ok && cur.left <= cur.right
	}})
	// A crossing is true only at the moment it happens: the sides were on the
	// other side or equal before, and are strictly apart now.
	registerOperator("crosses_above", operator{crossing: true, holds: func(prev, cur pair) bool {
		return prev.ok && cur.ok && prev.left <= prev.right && cur.left > cur.right
	}})
	registerOperator("crosses_below", operator{crossing: true, holds: func(prev, cur pair) bool {
		return prev.ok && cur.ok && prev.left >= prev.right && cur.left < cur.right
	}})
}
