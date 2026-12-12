package controller

import (
	"encoding/json"
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/api"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/pkg/indicator"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// metaBody is the body of GET /meta: what the rule language offers. All of
// it is read from the registries the validator itself uses, so the page's
// pickers and an agent's idea of the language cannot drift from the engine.
type metaBody struct {
	Operands         []string              `json:"operands"`
	Operators        []operatorMeta        `json:"operators"`
	Intervals        intervalsMeta         `json:"intervals"`
	StreamIndicators []streamIndicatorMeta `json:"stream_indicators"`
	APIIndicators    []apiIndicatorMeta    `json:"api_indicators"`
	News             newsMeta              `json:"news"`
}

// newsMeta is the news rule, the one rule that is not a comparison.
type newsMeta struct {
	// Condition is the whole condition of a news rule, as it is posted.
	Condition json.RawMessage `json:"condition"`
	Summary   string          `json:"summary"`
}

type operatorMeta struct {
	Name string `json:"name"`
	// Crossing operators are true only at the moment of the crossing and
	// need a previous tick or candle.
	Crossing bool `json:"crossing"`
}

type intervalsMeta struct {
	// Stream lists the intervals of stream indicators, shortest first.
	Stream []string `json:"stream"`
	Daily  string   `json:"daily"`
}

// streamIndicatorMeta is an indicator the engine computes from the stream.
type streamIndicatorMeta struct {
	Name string `json:"name"`
	// Outputs are in the API's order.
	Outputs       []string `json:"outputs"`
	DefaultOutput string   `json:"default_output"`
	// Params are in the indicator's own order, e.g. fast, slow, signal.
	Params []paramMeta `json:"params"`
	Fixed  []fixedMeta `json:"fixed"`
}

type paramMeta struct {
	Name    string  `json:"name"`
	Default float64 `json:"default"`
	Integer bool    `json:"integer"`
	Min     float64 `json:"min"`
	Max     float64 `json:"max"`
}

type fixedMeta struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// apiIndicatorMeta is an indicator daily rules read from the Twelve Data API.
type apiIndicatorMeta struct {
	Name          string   `json:"name"`
	Outputs       []string `json:"outputs"`
	DefaultOutput string   `json:"default_output"`
	Summary       string   `json:"summary"`
}

// meta is built once: the registries are filled at package initialisation
// and never change afterwards.
var meta = sync.OnceValue(func() metaBody {
	body := metaBody{
		Operands:         condition.OperandNames(),
		Operators:        []operatorMeta{},
		Intervals:        intervalsMeta{Stream: condition.StreamIntervals(), Daily: condition.DailyInterval},
		StreamIndicators: []streamIndicatorMeta{},
		APIIndicators:    []apiIndicatorMeta{},
		News: newsMeta{
			Condition: json.RawMessage(condition.NewsForm),
			Summary:   "Fires once for every news item of a symbol that is published after the rule was created. It is the whole condition of a rule and cannot be combined with other conditions.",
		},
	}
	for _, name := range condition.OperatorNames() {
		body.Operators = append(body.Operators, operatorMeta{Name: name, Crossing: condition.Crossing(name)})
	}
	for _, name := range indicator.Names() {
		def, _ := indicator.Lookup(name)
		ind := streamIndicatorMeta{
			Name:          name,
			Outputs:       listOrEmpty(def.Outputs),
			DefaultOutput: defaultOutput(name, body.Intervals.Stream[0]),
			Params:        []paramMeta{},
			Fixed:         []fixedMeta{},
		}
		for _, p := range def.Params {
			ind.Params = append(ind.Params, paramMeta{Name: p.Name, Default: p.Default, Integer: p.Integer, Min: p.Min, Max: p.Max})
		}
		for _, f := range def.Fixed {
			ind.Fixed = append(ind.Fixed, fixedMeta{Name: f.Name, Value: f.Value})
		}
		body.StreamIndicators = append(body.StreamIndicators, ind)
	}
	for _, name := range twelvedata.IndicatorNames() {
		info, _ := twelvedata.Indicator(name)
		body.APIIndicators = append(body.APIIndicators, apiIndicatorMeta{
			Name:          name,
			Outputs:       listOrEmpty(info.Outputs),
			DefaultOutput: defaultOutput(name, body.Intervals.Daily),
			Summary:       info.Summary,
		})
	}
	return body
})

// defaultOutput returns the output a rule gets when it names none. It asks
// the rule parser instead of repeating its choice, so the two cannot differ.
func defaultOutput(name, interval string) string {
	raw, err := json.Marshal(gin.H{
		"left":  gin.H{"indicator": gin.H{"name": name, "interval": interval}},
		"op":    condition.OperatorNames()[0],
		"right": gin.H{"value": 0},
	})
	if err != nil {
		panic("meta: encode a probe rule for " + name + ": " + err.Error())
	}
	parsed, err := condition.Parse(raw)
	if err != nil {
		// A registered indicator with its defaults is a valid rule; if it is
		// not, a registry is broken.
		panic("meta: indicator " + name + " on " + interval + " does not parse: " + err.Error())
	}
	for _, operand := range parsed.Operands() {
		if ind, ok := operand.(*condition.Indicator); ok {
			return ind.Output
		}
	}
	panic("meta: the probe rule for " + name + " has no indicator operand")
}

func (ctl *Controller) meta(c *gin.Context) {
	c.JSON(http.StatusOK, meta())
}

func (ctl *Controller) openAPI(c *gin.Context) {
	c.Data(http.StatusOK, "application/json; charset=utf-8", api.OpenAPI())
}
