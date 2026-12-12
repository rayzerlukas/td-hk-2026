// Package twelvedata holds what the engine knows about the Twelve Data API.
package twelvedata

import (
	_ "embed"
	"encoding/json"
	"maps"
	"slices"
	"sync"
)

// indicatorsJSON is taken from Twelve Data's OpenAPI description, so that an
// unknown indicator name is rejected when a rule is created instead of
// costing a credit to find out.
//
//go:embed indicators.json
var indicatorsJSON []byte

// IndicatorInfo is what the engine needs to know about an API indicator.
type IndicatorInfo struct {
	// Outputs are the value names in the API's response, in the API's order.
	Outputs []string `json:"outputs"`
	Summary string   `json:"summary"`
}

var indicators = sync.OnceValue(func() map[string]IndicatorInfo {
	var list map[string]IndicatorInfo
	if err := json.Unmarshal(indicatorsJSON, &list); err != nil {
		// The file is compiled in; if it does not parse the build is broken.
		panic("twelvedata: embedded indicators.json: " + err.Error())
	}
	return list
})

// Indicator returns the outputs and summary of the API indicator called name.
func Indicator(name string) (IndicatorInfo, bool) {
	info, ok := indicators()[name]
	return info, ok
}

// IndicatorNames returns the names of all API indicators, sorted.
func IndicatorNames() []string {
	return slices.Sorted(maps.Keys(indicators()))
}
