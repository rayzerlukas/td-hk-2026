package condition

import (
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/rayzerlukas/td-hk-2026/pkg/indicator"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// DailyInterval is the interval of daily rules, whose indicators come from
// the Twelve Data API.
const DailyInterval = "1day"

// streamIntervals are the candle sizes the engine builds from ticks, shortest first.
var streamIntervals = []string{"1min", "5min", "15min", "30min", "1h"}

// StreamIntervals returns the intervals a stream indicator can use, shortest first.
func StreamIntervals() []string {
	return slices.Clone(streamIntervals)
}

// Indicator is a technical indicator on one interval. On an intraday interval
// the engine computes it from the stream; on DailyInterval it comes from the API.
type Indicator struct {
	Name     string
	Interval string // one of StreamIntervals or DailyInterval
	Output   string // always set after parsing
	// Params are sorted by name. For stream indicators the defaults are filled
	// in, so a rule that omits a default reads the same value as one that
	// spells it out. For daily indicators they are exactly the rule's own,
	// because the API owns their meaning and defaults.
	Params []Param

	ref   Ref
	label string
}

// Param is one indicator parameter in canonical text form.
type Param struct {
	Name  string
	Value string // e.g. "14", "2.5", "close", "true"
}

// The keys of an indicator object that are not parameters.
const (
	keyName     = "name"
	keyInterval = "interval"
	keyOutput   = "output"
)

func init() {
	registerOperand("indicator", parseIndicator)
}

func parseIndicator(v any, at *path) (Operand, error) {
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, errorf(at, `must be an object, as in {"name": "rsi", "interval": "5min", "time_period": 14}`)
	}
	name, err := requiredString(obj, keyName, at)
	if err != nil {
		return nil, err
	}
	interval, err := requiredString(obj, keyInterval, at)
	if err != nil {
		return nil, err
	}
	daily := interval == DailyInterval
	if !daily && !slices.Contains(streamIntervals, interval) {
		return nil, errorf(at.child(keyInterval), "unsupported interval %q; supported: %s, %s",
			interval, strings.Join(streamIntervals, ", "), DailyInterval)
	}
	given, err := parameters(obj, at)
	if err != nil {
		return nil, err
	}

	ind := &Indicator{Name: name, Interval: interval}
	var outputs []string
	if daily {
		info, ok := twelvedata.Indicator(name)
		if !ok {
			return nil, errorf(at.child(keyName), "unknown indicator %q", name)
		}
		outputs = info.Outputs
		for _, key := range slices.Sorted(maps.Keys(given)) {
			ind.Params = append(ind.Params, Param{Name: key, Value: paramText(given[key])})
		}
	} else {
		def, ok := indicator.Lookup(name)
		if !ok {
			return nil, errorf(at.child(keyName), "indicator %q is not available on the stream; stream indicators: %s",
				name, strings.Join(indicator.Names(), ", "))
		}
		outputs = def.Outputs
		resolved, err := def.Resolve(given)
		if err != nil {
			return nil, errorf(at, "%s", err)
		}
		for _, p := range resolved {
			ind.Params = append(ind.Params, Param{Name: p.Name, Value: formatNumber(p.Value)})
		}
		slices.SortFunc(ind.Params, func(a, b Param) int { return strings.Compare(a.Name, b.Name) })
	}

	ind.Output, err = chooseOutput(obj, name, outputs, at)
	if err != nil {
		return nil, err
	}
	ind.ref = Ref{Kind: RefIndicator, Key: ind.key()}
	ind.label = ind.describe()
	return ind, nil
}

func requiredString(obj map[string]any, key string, at *path) (string, error) {
	v, ok := obj[key]
	if !ok {
		return "", errorf(at, "missing %q", key)
	}
	s, ok := v.(string)
	if !ok {
		return "", errorf(at.child(key), "must be a string")
	}
	return s, nil
}

// parameters returns every key of the indicator object that is a parameter,
// with numbers as float64.
func parameters(obj map[string]any, at *path) (map[string]any, error) {
	given := make(map[string]any, len(obj))
	// Sorted so that the same rule always gets the same error.
	for _, key := range slices.Sorted(maps.Keys(obj)) {
		switch key {
		case keyName, keyInterval, keyOutput:
			continue
		}
		switch v := obj[key].(type) {
		case json.Number:
			f, err := v.Float64()
			if err != nil {
				return nil, errorf(at.child(key), "number %s is out of range", v)
			}
			given[key] = f
		case string, bool:
			given[key] = v
		default:
			return nil, errorf(at.child(key), "must be a number, string or boolean")
		}
	}
	return given, nil
}

// paramText is the canonical text of a parameter value, which is also what
// goes into the API request for a daily indicator.
func paramText(v any) string {
	switch v := v.(type) {
	case float64:
		return formatNumber(v)
	case bool:
		return strconv.FormatBool(v)
	default:
		// parameters admits nothing else but strings.
		s, _ := v.(string)
		return s
	}
}

// chooseOutput returns the output the rule names, or the indicator's default:
// the output named like the indicator if there is one, otherwise the first in
// the API's order.
func chooseOutput(obj map[string]any, name string, outputs []string, at *path) (string, error) {
	v, ok := obj[keyOutput]
	if !ok {
		if slices.Contains(outputs, name) {
			return name, nil
		}
		return outputs[0], nil
	}
	output, isString := v.(string)
	if !isString {
		return "", errorf(at.child(keyOutput), "must be a string; supported: %s", strings.Join(outputs, ", "))
	}
	if !slices.Contains(outputs, output) {
		return "", errorf(at.child(keyOutput), "unknown output %q for %s; supported: %s", output, name, strings.Join(outputs, ", "))
	}
	return output, nil
}

// keyEscaper keeps the separators of a Ref key out of parameter names and
// values, which for daily indicators are whatever the rule wrote. Without it
// two different parameter sets could produce the same key.
var keyEscaper = strings.NewReplacer(`\`, `\\`, `|`, `\|`, `=`, `\=`)

// key is the canonical identity of the indicator: two operands that mean the
// same series and output get the same key and share one value in a snapshot.
func (ind *Indicator) key() string {
	var b strings.Builder
	b.WriteString(ind.Name + "|" + ind.Interval + "|" + ind.Output)
	for _, p := range ind.Params {
		b.WriteString("|" + keyEscaper.Replace(p.Name) + "=" + keyEscaper.Replace(p.Value))
	}
	return b.String()
}

// describe builds the label, e.g. "rsi(5min,time_period=14)" or
// "macd.macd_signal(1h,fast_period=12,signal_period=9,slow_period=26)".
func (ind *Indicator) describe() string {
	var b strings.Builder
	b.WriteString(ind.Name)
	if ind.Output != ind.Name {
		b.WriteString("." + ind.Output)
	}
	b.WriteString("(" + ind.Interval)
	for _, p := range ind.Params {
		b.WriteString("," + p.Name + "=" + p.Value)
	}
	b.WriteString(")")
	return b.String()
}

// Ref returns the reference to the indicator's value.
func (ind *Indicator) Ref() (Ref, bool) {
	return ind.ref, true
}

// Value reads the indicator from s.
func (ind *Indicator) Value(s Snapshot) (float64, bool) {
	return s.Value(ind.ref)
}

// Label returns the indicator with its output, interval and parameters.
func (ind *Indicator) Label() string {
	return ind.label
}

func (ind *Indicator) scope() (scope, string) {
	what := ind.Name + " " + ind.Interval
	if ind.Interval == DailyInterval {
		return scopeDaily, what
	}
	return scopeIntraday, what
}
