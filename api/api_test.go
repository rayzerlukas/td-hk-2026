package api

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/pkg/indicator"
)

// document decodes the embedded description.
func document(t *testing.T) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(OpenAPI(), &doc); err != nil {
		t.Fatalf("openapi.json is not valid JSON: %v", err)
	}
	return doc
}

// at walks doc along keys and fails the test when a step is missing.
func at(t *testing.T, doc map[string]any, keys ...string) any {
	t.Helper()
	var v any = doc
	for i, key := range keys {
		obj, ok := v.(map[string]any)
		if !ok {
			t.Fatalf("%s is not an object", strings.Join(keys[:i], "."))
		}
		if v, ok = obj[key]; !ok {
			t.Fatalf("%s is missing", strings.Join(keys[:i+1], "."))
		}
	}
	return v
}

// enum returns the enum of the schema called name, sorted.
func enum(t *testing.T, doc map[string]any, path ...string) []string {
	t.Helper()
	items, ok := at(t, doc, path...).([]any)
	if !ok {
		t.Fatalf("%s is not an array", strings.Join(path, "."))
	}
	names := make([]string, 0, len(items))
	for _, item := range items {
		name, ok := item.(string)
		if !ok {
			t.Fatalf("%s holds %v, want strings only", strings.Join(path, "."), item)
		}
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func TestOpenAPIVersion(t *testing.T) {
	version, _ := at(t, document(t), "openapi").(string)
	if !strings.HasPrefix(version, "3.1.") {
		t.Errorf("openapi = %q, want 3.1.x", version)
	}
}

// The enums of the document are compared with the registries, so a new
// operand, operator, interval or stream indicator cannot be added without
// describing it.
func TestEnumsMatchRegistries(t *testing.T) {
	doc := document(t)
	sorted := func(names []string) []string {
		names = slices.Clone(names)
		slices.Sort(names)
		return names
	}
	tests := []struct {
		name string
		path []string
		want []string
	}{
		{"operands", []string{"components", "schemas", "Operand", "propertyNames", "enum"}, condition.OperandNames()},
		{"operators", []string{"components", "schemas", "Operator", "enum"}, condition.OperatorNames()},
		{"intervals", []string{"components", "schemas", "Interval", "enum"},
			sorted(append(condition.StreamIntervals(), condition.DailyInterval))},
		{"stream intervals", []string{"components", "schemas", "StreamInterval", "enum"}, sorted(condition.StreamIntervals())},
		{"stream indicators", []string{"components", "schemas", "StreamIndicatorName", "enum"}, indicator.Names()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := enum(t, doc, tt.path...); !slices.Equal(got, tt.want) {
				t.Errorf("%s = %v, want the registered %v", strings.Join(tt.path, "."), got, tt.want)
			}
		})
	}
}

// Every operand has a schema of its own among the alternatives of Operand:
// an object that requires exactly the operand's key.
func TestEveryOperandHasASchema(t *testing.T) {
	doc := document(t)
	alternatives, _ := at(t, doc, "components", "schemas", "Operand", "oneOf").([]any)
	var described []string
	for _, alternative := range alternatives {
		ref, _ := alternative.(map[string]any)["$ref"].(string)
		name, ok := strings.CutPrefix(ref, "#/components/schemas/")
		if !ok {
			t.Fatalf("Operand.oneOf holds %v, want references to schemas", alternative)
		}
		required := enum(t, doc, "components", "schemas", name, "required")
		if len(required) != 1 {
			t.Fatalf("%s requires %v, want exactly the operand's key", name, required)
		}
		at(t, doc, "components", "schemas", name, "properties", required[0])
		described = append(described, required[0])
	}
	slices.Sort(described)
	if want := condition.OperandNames(); !slices.Equal(described, want) {
		t.Errorf("Operand.oneOf describes %v, want the registered %v", described, want)
	}
}

// The daily interval is spelled out in /meta's schema as a constant.
func TestDailyInterval(t *testing.T) {
	got := at(t, document(t), "components", "schemas", "Meta", "properties", "intervals", "properties", "daily", "const")
	if got != condition.DailyInterval {
		t.Errorf("Meta.intervals.daily const = %v, want %q", got, condition.DailyInterval)
	}
}

// A reference that points nowhere would only be found by whoever reads the
// document with a tool.
func TestReferencesResolve(t *testing.T) {
	doc := document(t)
	var walk func(v any)
	walk = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			if ref, ok := v["$ref"].(string); ok {
				path, local := strings.CutPrefix(ref, "#/")
				if !local {
					t.Errorf("$ref %q is not a reference into this document", ref)
				} else {
					at(t, doc, strings.Split(path, "/")...)
				}
			}
			for _, child := range v {
				walk(child)
			}
		case []any:
			for _, child := range v {
				walk(child)
			}
		}
	}
	walk(doc)
}
