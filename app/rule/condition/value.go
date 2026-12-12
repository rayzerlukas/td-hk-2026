package condition

import (
	"encoding/json"
	"strconv"
)

// Constant is a fixed number written into the rule as {"value": 1.085}.
type Constant struct{ V float64 }

func init() {
	registerOperand("value", parseConstant)
}

func parseConstant(v any, at *path) (Operand, error) {
	n, ok := v.(json.Number)
	if !ok {
		return nil, errorf(at, `must be a number, as in {"value": 1.085}`)
	}
	f, err := n.Float64()
	if err != nil {
		return nil, errorf(at, "number %s is out of range", n)
	}
	return &Constant{V: f}, nil
}

// Ref reports that a constant reads nothing from the market.
func (*Constant) Ref() (Ref, bool) {
	return Ref{}, false
}

// Value returns the constant; it exists in every snapshot.
func (c *Constant) Value(Snapshot) (float64, bool) {
	return c.V, true
}

// Label returns the number as text.
func (c *Constant) Label() string {
	return formatNumber(c.V)
}

// formatNumber writes a number the way a rule would: no exponent and no
// trailing ".0", so 14 and 14.0 read the same.
func formatNumber(f float64) string {
	return strconv.FormatFloat(f, 'f', -1, 64)
}
