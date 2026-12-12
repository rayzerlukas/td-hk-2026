// Package condition is the rule language: it parses a rule's condition once
// into a tree, validates it, and evaluates the tree against the previous and
// the current snapshot of a symbol.
//
// The language is built around two registries. An operand type (value, price,
// indicator, field) is one file that registers its JSON key and parser; an
// operator is one registration in operators.go. Validation, evaluation and
// the name lists read by the API description all go through the registries.
package condition

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
)

// Kind says how a rule is evaluated.
type Kind int

// The kinds of rule. The kind is derived from the operands, never declared.
const (
	Stream Kind = iota // evaluated on every tick
	Daily              // evaluated over closed daily candles
	News               // fires once for every fresh news item of a symbol
)

// Condition is a parsed, validated condition. It is immutable and safe for
// concurrent use.
type Condition struct {
	root         node
	operands     []Operand
	kind         Kind
	backtestable bool
}

// node is one element of the tree: an all, an any, a comparison, or the news
// condition, which is a tree of its own.
type node interface {
	eval(prev, cur Snapshot) bool
}

// newsNode is the condition of a news rule. It compares nothing: the rule
// fires on news items, which no snapshot of prices carries, so on a snapshot
// it never holds.
type newsNode struct{}

func (newsNode) eval(_, _ Snapshot) bool {
	return false
}

type allNode []node

func (n allNode) eval(prev, cur Snapshot) bool {
	for _, child := range n {
		if !child.eval(prev, cur) {
			return false
		}
	}
	return true
}

type anyNode []node

func (n anyNode) eval(prev, cur Snapshot) bool {
	for _, child := range n {
		if child.eval(prev, cur) {
			return true
		}
	}
	return false
}

type comparison struct {
	left, right Operand
	op          operator
}

func (c *comparison) eval(prev, cur Snapshot) bool {
	var before pair
	// A nil prev is a rule's first evaluation for a symbol: nothing has a
	// previous value then, not even a constant, so a crossing cannot hold.
	if c.op.crossing && prev != nil {
		before = c.read(prev)
	}
	return c.op.holds(before, c.read(cur))
}

func (c *comparison) read(s Snapshot) pair {
	left, ok := c.left.Value(s)
	if !ok {
		return pair{}
	}
	right, ok := c.right.Value(s)
	if !ok {
		return pair{}
	}
	return pair{left: left, right: right, ok: true}
}

// Parse validates raw and builds the tree. The error is always a *Error.
func Parse(raw json.RawMessage) (*Condition, error) {
	// The whole condition is decoded in one pass and the tree is built from
	// the decoded values. Decoding node by node would rescan every subtree
	// once per level above it, which is quadratic in a deeply nested rule.
	v, err := decode(raw)
	if err != nil {
		return nil, errorf(rootPath, "not valid JSON: %s", err)
	}
	p := parser{seen: map[Ref]struct{}{}}
	root, err := p.node(v, rootPath)
	if err != nil {
		return nil, err
	}
	c := &Condition{root: root, operands: p.operands}
	if err := c.classify(); err != nil {
		return nil, err
	}
	return c, nil
}

// decode reads one JSON value, keeping numbers as json.Number so that each
// operand reports its own out-of-range number with its own path.
func decode(raw json.RawMessage) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected data after the JSON value")
	}
	return v, nil
}

// parser builds the tree and collects the operands it meets on the way.
type parser struct {
	operands []Operand
	seen     map[Ref]struct{}
}

const nodeForms = `"all", "any" or a comparison with "left", "op" and "right"`

// newsKey is the key of the news condition.
const newsKey = "news"

// NewsForm is the one way a news rule's condition is written.
const NewsForm = `{"news": {}}`

func (p *parser) node(v any, at *path) (node, error) {
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, errorf(at, "must be an object with %s", nodeForms)
	}
	// Keys other than the five the language knows are ignored: a note or an id
	// next to a comparison does not stop it from being evaluated. A misspelled
	// key still surfaces, as the missing key it leaves behind.
	group := firstKey(obj, "all", "any")
	compared := firstKey(obj, "left", "op", "right")
	_, hasAny := obj["any"]
	// Next to a group or a comparison "news" is one more key the node does
	// not read, as it was before news rules existed.
	if news, ok := obj[newsKey]; ok && group+compared == "" {
		return p.news(news, at)
	}
	switch {
	case group == "all" && hasAny:
		return nil, errorf(at, `"all" and "any" cannot be in one object; nest one inside the other`)
	case group != "" && compared != "":
		return nil, errorf(at, `%q and %q cannot be in one object; put the comparison inside the %q array`, group, compared, group)
	case group != "":
		children, err := p.children(obj[group], at.child(group))
		if err != nil {
			return nil, err
		}
		if group == "all" {
			return allNode(children), nil
		}
		return anyNode(children), nil
	case compared != "":
		return p.comparison(obj, at)
	default:
		return nil, errorf(at, "needs %s", nodeForms)
	}
}

// news checks the news condition found at at. News is an event of its own
// with nothing to compare, so it cannot be one part of a larger condition.
func (p *parser) news(v any, at *path) (node, error) {
	if at != rootPath {
		return nil, errorf(at, `"news" cannot be combined with other conditions; a news rule's condition is exactly %s`, NewsForm)
	}
	if _, ok := v.(map[string]any); !ok {
		return nil, errorf(at.child(newsKey), "must be an object; a news rule's condition is exactly %s", NewsForm)
	}
	return newsNode{}, nil
}

// firstKey returns the first of keys that obj has, or "".
func firstKey(obj map[string]any, keys ...string) string {
	for _, key := range keys {
		if _, ok := obj[key]; ok {
			return key
		}
	}
	return ""
}

func (p *parser) children(v any, at *path) ([]node, error) {
	items, ok := v.([]any)
	if !ok || len(items) == 0 {
		// An empty all would be always true and an empty any always false;
		// neither is a rule anyone means to write.
		return nil, errorf(at, "must be a non-empty array of conditions")
	}
	children := make([]node, len(items))
	for i, item := range items {
		child, err := p.node(item, at.element(i))
		if err != nil {
			return nil, err
		}
		children[i] = child
	}
	return children, nil
}

func (p *parser) comparison(obj map[string]any, at *path) (node, error) {
	for _, key := range []string{"left", "op", "right"} {
		if _, ok := obj[key]; !ok {
			return nil, errorf(at, "missing %q", key)
		}
	}
	left, err := p.operand(obj["left"], at.child("left"))
	if err != nil {
		return nil, err
	}
	supported := strings.Join(OperatorNames(), ", ")
	name, ok := obj["op"].(string)
	if !ok {
		return nil, errorf(at.child("op"), "must be a string; supported: %s", supported)
	}
	op, ok := operators[name]
	if !ok {
		return nil, errorf(at.child("op"), "unknown operator %q; supported: %s", name, supported)
	}
	right, err := p.operand(obj["right"], at.child("right"))
	if err != nil {
		return nil, err
	}
	return &comparison{left: left, right: right, op: op}, nil
}

// operand parses one side of a comparison and records it the first time its
// reference is seen.
func (p *parser) operand(v any, at *path) (Operand, error) {
	operand, err := parseOperand(v, at)
	if err != nil {
		return nil, err
	}
	if ref, ok := operand.Ref(); ok {
		if _, dup := p.seen[ref]; !dup {
			p.seen[ref] = struct{}{}
			p.operands = append(p.operands, operand)
		}
	}
	return operand, nil
}

// classify derives the rule kind from the operands. Stream candles and daily
// API data are evaluated by different parts of the engine at different
// moments, so one rule cannot wait for both.
func (c *Condition) classify() error {
	if _, ok := c.root.(newsNode); ok {
		// News has no history on candles, so there is nothing to backtest.
		c.kind = News
		return nil
	}
	var intraday, daily string
	for _, operand := range c.operands {
		s, ok := operand.(scoped)
		if !ok {
			continue
		}
		switch kind, what := s.scope(); {
		case kind == scopeIntraday && intraday == "":
			intraday = what
		case kind == scopeDaily && daily == "":
			daily = what
		}
	}
	switch {
	case intraday != "" && daily != "":
		return errorf(rootPath, "a rule cannot combine an intraday indicator (%s) with daily data (%s); use one kind per rule", intraday, daily)
	case intraday != "":
		c.kind = Stream
	case daily != "":
		c.kind, c.backtestable = Daily, true
	default:
		c.kind, c.backtestable = Stream, true
	}
	return nil
}

// Eval reports whether the condition holds. prev is nil on a rule's first
// evaluation for a symbol; then every operand of prev has no value. prev must
// be a nil interface then: a typed nil pointer in the interface is not nil and
// would be dereferenced. It does not allocate.
func (c *Condition) Eval(prev, cur Snapshot) bool {
	return c.root.eval(prev, cur)
}

// Kind returns how the rule is evaluated.
func (c *Condition) Kind() Kind {
	return c.kind
}

// Backtestable is false for a rule with an intraday indicator, because daily
// candles cannot rebuild an intraday series, and for a news rule, because
// candles hold no news.
func (c *Condition) Backtestable() bool {
	return c.backtestable
}

// Operands returns the distinct non-constant operands, in first-appearance order.
func (c *Condition) Operands() []Operand {
	return slices.Clone(c.operands)
}

// Values returns label → value for every non-constant operand that has a
// value in cur. It is called only when a rule fires and may allocate.
func (c *Condition) Values(cur Snapshot) map[string]float64 {
	values := make(map[string]float64, len(c.operands))
	for _, operand := range c.operands {
		if v, ok := operand.Value(cur); ok {
			values[operand.Label()] = v
		}
	}
	return values
}
