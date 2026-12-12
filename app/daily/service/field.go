package service

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"

	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
)

// decodeDocument parses a fundamentals response. Numbers stay json.Number so
// that a value is converted once, where a field reads it.
func decodeDocument(raw json.RawMessage) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("response is not valid JSON: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("response has data after the JSON value")
	}
	return doc, nil
}

// resolveField walks the field's path through its endpoint's response. ok is
// false when the path leads nowhere or to something that is not a number:
// the value does not exist for this symbol. doc is nil when the API has no
// such document for the symbol.
func resolveField(doc any, field *condition.Field) (v float64, ok bool) {
	cur := doc
	// Some endpoints wrap their response in an object named like the endpoint
	// ({"statistics": {...}}) and some do not ({"earnings": [...]}). The path
	// is written without the wrapper, so it is tried from the root first.
	if root, isObject := doc.(map[string]any); isObject {
		if _, direct := root[field.Path[0]]; !direct {
			if wrapped, has := root[field.Endpoint]; has {
				cur = wrapped
			}
		}
	}
	for _, segment := range field.Path {
		switch node := cur.(type) {
		case map[string]any:
			// On an object a number is an ordinary key.
			next, has := node[segment]
			if !has {
				return 0, false
			}
			cur = next
		case []any:
			i, isIndex := arrayIndex(segment)
			if !isIndex || i >= len(node) {
				return 0, false
			}
			cur = node[i]
		default:
			return 0, false
		}
	}
	return number(cur)
}

// arrayIndex reads a path segment as an array index: decimal digits only.
func arrayIndex(segment string) (int, bool) {
	for _, r := range segment {
		if r < '0' || r > '9' {
			return 0, false
		}
	}
	i, err := strconv.Atoi(segment)
	return i, err == nil
}

// number reads a JSON value as a number. The API writes some numbers as
// strings, so a string counts when all of it is a number. Everything else,
// null included, is not a value.
func number(v any) (float64, bool) {
	var text string
	switch v := v.(type) {
	case json.Number:
		text = v.String()
	case string:
		text = v
	default:
		return 0, false
	}
	f, err := strconv.ParseFloat(text, 64)
	// ParseFloat also reads "NaN" and "Inf", which compare with nothing.
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}
