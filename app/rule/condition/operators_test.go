package condition

import "testing"

func TestCrossing(t *testing.T) {
	want := map[string]bool{
		"gt": false, "gte": false, "lt": false, "lte": false,
		"crosses_above": true, "crosses_below": true,
		"no_such_operator": false,
	}
	for name, crossing := range want {
		if got := Crossing(name); got != crossing {
			t.Errorf("Crossing(%q) = %v, want %v", name, got, crossing)
		}
	}
	// Every registered operator is in the table above, so a new one has to
	// say here which kind it is.
	for _, name := range OperatorNames() {
		if _, ok := want[name]; !ok {
			t.Errorf("operator %q is not covered by this test", name)
		}
	}
}
