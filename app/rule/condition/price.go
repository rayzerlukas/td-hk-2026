package condition

// Price is the price of the latest tick in a stream rule and the close of the
// latest daily candle in a daily rule.
type Price struct{}

var priceRef = Ref{Kind: RefPrice}

func init() {
	registerOperand("price", parsePrice)
}

// parsePrice accepts whatever stands under the key: the price has no
// parameters, so the value carries no information and none of it can be wrong.
func parsePrice(any, *path) (Operand, error) {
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
