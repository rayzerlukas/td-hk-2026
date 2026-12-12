package controller

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/rayzerlukas/td-hk-2026/api"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/pkg/indicator"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// getMeta decodes GET /meta into the body's own type, refusing keys the type
// does not know, so the test also notices a key that is spelled differently.
func getMeta(t *testing.T) (metaBody, string) {
	t.Helper()
	w := get(t, New(nil, "off", nil, fakeSeries{}), "/meta")
	if w.Code != http.StatusOK {
		t.Fatalf("GET /meta = %d, want 200", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q, want JSON", ct)
	}
	var body metaBody
	dec := json.NewDecoder(strings.NewReader(w.Body.String()))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		t.Fatalf("decode /meta: %v", err)
	}
	return body, w.Body.String()
}

func TestMetaMatchesRegistries(t *testing.T) {
	body, raw := getMeta(t)

	if strings.Contains(raw, "null") {
		t.Errorf("/meta holds a null; every list is an array: %s", raw)
	}
	if want := condition.OperandNames(); !slices.Equal(body.Operands, want) {
		t.Errorf("operands = %v, want %v", body.Operands, want)
	}
	if want := condition.StreamIntervals(); !slices.Equal(body.Intervals.Stream, want) {
		t.Errorf("intervals.stream = %v, want %v", body.Intervals.Stream, want)
	}
	if body.Intervals.Daily != condition.DailyInterval {
		t.Errorf("intervals.daily = %q, want %q", body.Intervals.Daily, condition.DailyInterval)
	}

	// The news condition /meta shows is one the validator takes as a news rule.
	news, err := condition.Parse(body.News.Condition)
	if err != nil || news.Kind() != condition.News {
		t.Errorf("news.condition = %s: parsed as %v, %v; want a news rule", body.News.Condition, news, err)
	}
	if body.News.Summary == "" {
		t.Error("news.summary is empty")
	}

	var operators []string
	for _, op := range body.Operators {
		operators = append(operators, op.Name)
		if want := condition.Crossing(op.Name); op.Crossing != want {
			t.Errorf("operator %s: crossing = %v, want %v", op.Name, op.Crossing, want)
		}
	}
	if want := condition.OperatorNames(); !slices.Equal(operators, want) {
		t.Errorf("operators = %v, want %v", operators, want)
	}

	var streamNames []string
	for _, ind := range body.StreamIndicators {
		streamNames = append(streamNames, ind.Name)
		def, ok := indicator.Lookup(ind.Name)
		if !ok {
			t.Errorf("stream indicator %s is not registered", ind.Name)
			continue
		}
		if !slices.Equal(ind.Outputs, def.Outputs) {
			t.Errorf("%s: outputs = %v, want %v", ind.Name, ind.Outputs, def.Outputs)
		}
		var params []indicator.ParamDef
		for _, p := range ind.Params {
			params = append(params, indicator.ParamDef{Name: p.Name, Default: p.Default, Integer: p.Integer, Min: p.Min, Max: p.Max})
		}
		if !slices.Equal(params, def.Params) {
			t.Errorf("%s: params = %v, want %v", ind.Name, params, def.Params)
		}
		var fixed []indicator.FixedParam
		for _, f := range ind.Fixed {
			fixed = append(fixed, indicator.FixedParam{Name: f.Name, Value: f.Value})
		}
		if !slices.Equal(fixed, def.Fixed) {
			t.Errorf("%s: fixed = %v, want %v", ind.Name, fixed, def.Fixed)
		}
	}
	if want := indicator.Names(); !slices.Equal(streamNames, want) {
		t.Errorf("stream indicators = %v, want %v", streamNames, want)
	}

	var apiNames []string
	for _, ind := range body.APIIndicators {
		apiNames = append(apiNames, ind.Name)
		info, ok := twelvedata.Indicator(ind.Name)
		if !ok {
			t.Errorf("API indicator %s is not in the list", ind.Name)
			continue
		}
		if !slices.Equal(ind.Outputs, info.Outputs) || ind.Summary != info.Summary {
			t.Errorf("%s = %+v, want outputs %v and summary %q", ind.Name, ind, info.Outputs, info.Summary)
		}
		if !slices.Contains(ind.Outputs, ind.DefaultOutput) {
			t.Errorf("%s: default output %q is not one of %v", ind.Name, ind.DefaultOutput, ind.Outputs)
		}
	}
	if want := twelvedata.IndicatorNames(); !slices.Equal(apiNames, want) {
		t.Errorf("API indicators: got %d names, want the %d of the list, in its order", len(apiNames), len(want))
	}
}

// The task defines the default lines of the two indicators it names; the
// others follow the same rule.
func TestMetaDefaultOutputs(t *testing.T) {
	body, _ := getMeta(t)
	want := map[string]string{"macd": "macd", "bbands": "upper_band", "rsi": "rsi"}
	for _, ind := range body.StreamIndicators {
		if output, ok := want[ind.Name]; ok && ind.DefaultOutput != output {
			t.Errorf("stream %s: default output = %q, want %q", ind.Name, ind.DefaultOutput, output)
		}
	}
	for _, ind := range body.APIIndicators {
		if output, ok := want[ind.Name]; ok && ind.DefaultOutput != output {
			t.Errorf("API %s: default output = %q, want %q", ind.Name, ind.DefaultOutput, output)
		}
	}
}

func TestOpenAPIIsServed(t *testing.T) {
	w := get(t, New(nil, "off", nil, fakeSeries{}), "/openapi.json")
	if w.Code != http.StatusOK {
		t.Fatalf("GET /openapi.json = %d, want 200", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q, want JSON", ct)
	}
	if w.Body.String() != string(api.OpenAPI()) {
		t.Error("GET /openapi.json is not the embedded document")
	}
}
