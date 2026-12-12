package condition

// Price is the price of the latest tick in a stream rule and the close of the
// latest daily candle in a daily rule.
type Price struct{}

var priceRef = Ref{Kind: RefPrice}

func init() {
	registerOperand("price", parsePrice)
}

func parsePrice(v any, at *path) (Operand, error) {
	if _, ok := v.(map[string]any); !ok {
		return nil, errorf(at, `must be an object, as in {"price": {}}`)
	}
	return &Price{}, nil
}

// Ref returns the reference to the symbol's price.
func (*Price) Ref() (Ref, bool) {
	return priceRef, true
}

// Value reads the price from s.
func (*Price) Value(s Snapshot) (float64, bool) {
	return s.Value(priceRef)
}

// Label returns "price".
func (*Price) Label() string {
	return "price"
}
