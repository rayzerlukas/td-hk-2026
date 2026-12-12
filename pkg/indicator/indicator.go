// Package indicator describes the indicators the engine computes itself from
// the stream's candles. Each indicator lives in one file that registers its
// definition, so adding one touches nothing else.
package indicator

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Definition describes one stream indicator: its parameters, their defaults
// and its outputs.
type Definition struct {
	Name string
	// Params are the numeric parameters, in the order Resolve returns them.
	Params []ParamDef
	// Fixed are parameters the Twelve Data API has but the stream can honour
	// with one value only. They are accepted so that a rule copied from an API
	// call is not rejected for spelling out what the engine does anyway.
	Fixed []FixedParam
	// Outputs are in the API's order; the first is the default unless one is
	// named like the indicator.
	Outputs []string

	// calculator builds the indicator's Calculator; it is set by the
	// indicator's own file so that New needs no list of indicators.
	calculator func(Params) Calculator
}

// ParamDef describes one numeric parameter of an indicator.
type ParamDef struct {
	Name    string
	Default float64
	Integer bool    // must be a whole number
	Min     float64 // inclusive lower bound
	Max     float64 // inclusive upper bound
}

// FixedParam is a parameter that is accepted with a single value.
type FixedParam struct {
	Name  string
	Value string
}

// Param is one resolved parameter.
type Param struct {
	Name  string
	Value float64
}

// Params is the full parameter set of an indicator, in definition order.
type Params []Param

// closeOnly is shared by every definition: ticks carry one price, so candles
// built from them have no other series an indicator could be computed on.
var closeOnly = FixedParam{Name: "series_type", Value: "close"}

// maxPeriod is the longest period Twelve Data itself accepts. Without a bound
// one rule could ask for a series of any length, and the engine keeps that
// many closes in memory per symbol.
const maxPeriod = 800

var definitions = map[string]Definition{}

// register adds a definition at package initialisation. Two files claiming
// one name is a programming error, so it panics rather than letting the later
// file win silently.
func register(d Definition) {
	if _, dup := definitions[d.Name]; dup {
		panic("indicator: " + d.Name + " registered twice")
	}
	definitions[d.Name] = d
}

// Lookup returns the definition of the stream indicator called name.
func Lookup(name string) (Definition, bool) {
	d, ok := definitions[name]
	return d, ok
}

// Names returns the names of all stream indicators, sorted.
func Names() []string {
	return slices.Sorted(maps.Keys(definitions))
}

// Resolve validates the parameters given for a stream indicator and fills in
// defaults. given holds the rule's parameters as decoded JSON values (float64,
// string, bool); a numeric parameter may also be a string holding the number.
// It returns the full parameter set in definition order, so two
// rules that mean the same indicator resolve to the same parameters whether
// or not they spell out a default.
func (d Definition) Resolve(given map[string]any) (Params, error) {
	// Sorted so that the same rule always gets the same error.
	for _, name := range slices.Sorted(maps.Keys(given)) {
		if !d.accepts(name) {
			return nil, fmt.Errorf("unknown parameter %q for %s; supported: %s",
				name, d.Name, strings.Join(d.paramNames(), ", "))
		}
	}

	for _, f := range d.Fixed {
		v, ok := given[f.Name]
		if !ok {
			continue
		}
		// The API ignores case in these values, so a different case is the same request.
		if s, isString := v.(string); !isString || !strings.EqualFold(s, f.Value) {
			return nil, fmt.Errorf("parameter %q supports only %q on the stream, got %s", f.Name, f.Value, quote(v))
		}
	}

	params := make(Params, len(d.Params))
	for i, p := range d.Params {
		value := p.Default
		if v, ok := given[p.Name]; ok {
			n, isNumber := number(v)
			switch {
			case !isNumber:
				return nil, fmt.Errorf("parameter %q must be a number, got %s", p.Name, quote(v))
			case p.Integer && n != math.Trunc(n):
				return nil, fmt.Errorf("parameter %q must be a whole number, got %v", p.Name, n)
			case n < p.Min:
				return nil, fmt.Errorf("parameter %q must be at least %v, got %v", p.Name, p.Min, n)
			case n > p.Max:
				return nil, fmt.Errorf("parameter %q must be at most %v, got %v", p.Name, p.Max, n)
			}
			value = n
		}
		params[i] = Param{Name: p.Name, Value: value}
	}
	return params, nil
}

// number reads a numeric parameter. A string holding a number counts as that
// number: the API takes its parameters from a query string, so a rule copied
// from an API call may well carry "14" for 14.
func number(v any) (float64, bool) {
	switch v := v.(type) {
	case float64:
		return v, true
	case string:
		n, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		// ParseFloat also reads "NaN" and "Inf", which no indicator can use.
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

func (d Definition) accepts(name string) bool {
	return slices.Contains(d.paramNames(), name)
}

// paramNames lists every parameter the indicator accepts, sorted.
func (d Definition) paramNames() []string {
	names := make([]string, 0, len(d.Params)+len(d.Fixed))
	for _, p := range d.Params {
		names = append(names, p.Name)
	}
	for _, f := range d.Fixed {
		names = append(names, f.Name)
	}
	slices.Sort(names)
	return names
}

// quote shows a rejected value the way the rule wrote it: strings in quotes,
// numbers and booleans bare.
func quote(v any) string {
	if s, ok := v.(string); ok {
		return fmt.Sprintf("%q", s)
	}
	return fmt.Sprint(v)
}
