// Package service validates rule requests and hands accepted rules to the
// store that makes them durable.
package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
)

// Store makes rule changes durable. It receives the parsed condition along
// with the rule so that an implementation that also evaluates rules can
// commit the rule and its own index change together.
type Store interface {
	Create(ctx context.Context, r rule.Rule, c *condition.Condition) error
	Delete(ctx context.Context, userID, ruleID string) (found bool, err error)
}

// Reader reads stored rules.
type Reader interface {
	List(ctx context.Context, userID string) ([]rule.Rule, error)
	Get(ctx context.Context, userID, ruleID string) (rule.Rule, bool, error)
}

// Service is the rules use case: create, list, get and delete, each scoped to
// one user.
type Service struct {
	store  Store
	reader Reader
}

// New returns a Service that writes through store and reads through reader.
func New(store Store, reader Reader) *Service {
	return &Service{store: store, reader: reader}
}

// Create validates the request body and stores the rule. A validation problem
// is returned as *condition.Error (also for name and symbols, with paths
// "name", "symbols", "symbols[2]").
func (s *Service) Create(ctx context.Context, userID string, body []byte) (rule.Rule, error) {
	req, err := parseRequest(body)
	if err != nil {
		return rule.Rule{}, err
	}
	id, err := newID()
	if err != nil {
		return rule.Rule{}, err
	}
	r := rule.Rule{
		ID:        id,
		UserID:    userID,
		Name:      req.name,
		Symbols:   req.symbols,
		Condition: req.raw,
		CreatedAt: time.Now().UTC(),
	}
	if err := s.store.Create(ctx, r, req.condition); err != nil {
		return rule.Rule{}, fmt.Errorf("store rule: %w", err)
	}
	return r, nil
}

// List returns the user's rules, oldest first.
func (s *Service) List(ctx context.Context, userID string) ([]rule.Rule, error) {
	return s.reader.List(ctx, userID)
}

// Get returns one rule of the user. found is false when the rule does not
// exist or belongs to someone else.
func (s *Service) Get(ctx context.Context, userID, ruleID string) (r rule.Rule, found bool, err error) {
	return s.reader.Get(ctx, userID, ruleID)
}

// Delete removes one rule of the user. found is false when the rule does not
// exist or belongs to someone else.
func (s *Service) Delete(ctx context.Context, userID, ruleID string) (found bool, err error) {
	return s.store.Delete(ctx, userID, ruleID)
}

// request is a validated rule request.
type request struct {
	name      string
	symbols   []string
	raw       json.RawMessage // the condition, compacted
	condition *condition.Condition
}

// parseRequest checks the body in the order a reader meets it: the JSON
// itself, name, symbols, condition. The first problem is the one reported.
func parseRequest(body []byte) (request, error) {
	// The JSON decoder would replace invalid bytes with U+FFFD without a word,
	// and the rule would be stored under a symbol or name nobody sent.
	if !utf8.Valid(body) {
		return request{}, invalid("body", "not valid UTF-8")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		var wrongType *json.UnmarshalTypeError
		if errors.As(err, &wrongType) {
			return request{}, invalid("body", "must be a JSON object")
		}
		return request{}, invalid("body", "not valid JSON: "+err.Error())
	}
	if fields == nil {
		// The body was the literal null.
		return request{}, invalid("body", "must be a JSON object")
	}

	var req request
	// A null name is what a client sends for a field it left unset; it means
	// the same as no name.
	if raw, ok := fields["name"]; ok && !isNull(raw) {
		if err := json.Unmarshal(raw, &req.name); err != nil {
			return request{}, invalid("name", "must be a string")
		}
	}

	symbols, err := parseSymbols(fields["symbols"])
	if err != nil {
		return request{}, err
	}
	req.symbols = symbols

	raw, ok := fields["condition"]
	if !ok {
		return request{}, invalid("condition", `missing; expected an object with "all", "any" or a comparison with "left", "op" and "right"`)
	}
	req.condition, err = condition.Parse(raw)
	if err != nil {
		return request{}, err
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		return request{}, fmt.Errorf("compact condition: %w", err)
	}
	req.raw = compact.Bytes()
	return req, nil
}

// parseSymbols returns the rule's symbols without surrounding spaces and
// without repeats, in the order given. Their spelling is otherwise untouched:
// "EVAL:A" and "eval:a" are different symbols to whoever sends ticks.
func parseSymbols(raw json.RawMessage) ([]string, error) {
	var items []any
	if err := json.Unmarshal(raw, &items); err != nil || len(items) == 0 {
		return nil, invalid("symbols", `must be a non-empty array of symbol strings, e.g. ["EUR/USD"]`)
	}
	symbols := make([]string, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for i, item := range items {
		s, _ := item.(string)
		s = strings.TrimSpace(s)
		if s == "" {
			return nil, invalid(fmt.Sprintf("symbols[%d]", i), `must be a non-empty string, e.g. "EUR/USD"`)
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		symbols = append(symbols, s)
	}
	return symbols, nil
}

func isNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func invalid(path, message string) *condition.Error {
	return &condition.Error{Path: path, Message: message}
}

// newID returns "r_" and 16 hex characters. The identifier is random rather
// than a counter so that it carries no information about other users' rules.
func newID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate rule id: %w", err)
	}
	return "r_" + hex.EncodeToString(b[:]), nil
}
