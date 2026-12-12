package condition

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestParseNews(t *testing.T) {
	tests := []struct {
		name string
		raw  string
	}{
		{"the form itself", `{"news": {}}`},
		{"unknown keys inside are ignored", `{"news": {"source": "press", "limit": 5}}`},
		{"unknown keys next to it are ignored", `{"news": {}, "note": "tell me first"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := mustParse(t, tt.raw)
			if c.Kind() != News {
				t.Errorf("Kind() = %v, want News", c.Kind())
			}
			if c.Backtestable() {
				t.Error("Backtestable() = true, want false: candles hold no news")
			}
			if got := c.Operands(); len(got) != 0 {
				t.Errorf("Operands() = %v, want none", got)
			}
			if got := c.Values(nil); len(got) != 0 {
				t.Errorf("Values() = %v, want none", got)
			}
			// A price snapshot carries no news, so on a tick the rule cannot hold.
			if c.Eval(nil, &countingSnapshot{}) {
				t.Error("Eval() = true on a snapshot, want false")
			}
		})
	}
}

func TestParseNewsErrors(t *testing.T) {
	const (
		ok       = `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`
		combined = `"news" cannot be combined with other conditions; a news rule's condition is exactly {"news": {}}`
		object   = `must be an object; a news rule's condition is exactly {"news": {}}`
	)
	tests := []struct {
		name    string
		raw     string
		path    string
		message string
	}{
		{"inside all", `{"all": [{"news": {}}]}`, "condition.all[0]", combined},
		{"inside any, after a comparison", `{"any": [` + ok + `, {"news": {}}]}`, "condition.any[1]", combined},
		{"nested two levels down", `{"all": [{"any": [{"news": {}}]}]}`, "condition.all[0].any[0]", combined},
		{"value is null", `{"news": null}`, "condition.news", object},
		{"value is true", `{"news": true}`, "condition.news", object},
		{"value is an array", `{"news": []}`, "condition.news", object},
		{"value is a string", `{"news": "AAPL"}`, "condition.news", object},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Parse(json.RawMessage(tt.raw))
			if err == nil {
				t.Fatalf("Parse accepted the condition (kind %v), want error %s: %s", c.Kind(), tt.path, tt.message)
			}
			var got *Error
			if !errors.As(err, &got) {
				t.Fatalf("Parse error is %T, want *Error", err)
			}
			if got.Path != tt.path || got.Message != tt.message {
				t.Errorf("error = %q, want %q", err.Error(), tt.path+": "+tt.message)
			}
		})
	}
}

// Next to a group or a comparison "news" is a key the node does not read,
// exactly as before news rules existed: the rule stays what its comparison
// makes it.
func TestNewsKeyNextToAConditionIsIgnored(t *testing.T) {
	for _, raw := range []string{
		`{"news": {}, "left": {"price": {}}, "op": "gt", "right": {"value": 1}}`,
		`{"news": 1, "all": [{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}]}`,
		`{"any": [{"news": true, "left": {"price": {}}, "op": "gt", "right": {"value": 1}}]}`,
	} {
		c, err := Parse(json.RawMessage(raw))
		if err != nil {
			t.Errorf("Parse(%s) = %v, want it accepted", raw, err)
			continue
		}
		if c.Kind() != Stream {
			t.Errorf("Parse(%s) kind = %v, want Stream", raw, c.Kind())
		}
	}
}
