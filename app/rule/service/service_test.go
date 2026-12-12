package service

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/app/rule/repository"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

const validCondition = `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`

// fakeStore records what the service asks it to store.
type fakeStore struct {
	created    []rule.Rule
	conditions []*condition.Condition
	err        error
}

func (f *fakeStore) Create(_ context.Context, r rule.Rule, c *condition.Condition) error {
	if f.err != nil {
		return f.err
	}
	f.created = append(f.created, r)
	f.conditions = append(f.conditions, c)
	return nil
}

func (f *fakeStore) Delete(context.Context, string, string) (bool, error) {
	return false, f.err
}

// newStoredService returns a service on a real database in a temporary directory.
func newStoredService(t *testing.T) *Service {
	t.Helper()
	db, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close storage: %v", err)
		}
	})
	repo := repository.New(db)
	return New(NewDirectStore(db, repo), repo)
}

func TestCreateValidation(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{"V06 malformed JSON", `{"name": `, "body: not valid JSON: unexpected end of JSON input"},
		{"empty body", ``, "body: not valid JSON: unexpected end of JSON input"},
		{"not JSON at all", `name=x`, "body: not valid JSON: invalid character 'a' in literal null (expecting 'u')"},
		{"invalid UTF-8 in a string", "{\"name\": \"caf\xe9\", \"symbols\": [\"EUR/USD\"], \"condition\": " + validCondition + "}",
			"body: not valid UTF-8"},
		{"invalid UTF-8 comes before the JSON check", "{\"name\": \"\xff", "body: not valid UTF-8"},
		{"array body", `[{"symbols": ["A"]}]`, "body: must be a JSON object"},
		{"null body", `null`, "body: must be a JSON object"},
		{"string body", `"rule"`, "body: must be a JSON object"},

		{"name is not a string", `{"name": 5, "symbols": [], "condition": {}}`, "name: must be a string"},

		{"V05 empty symbols", `{"name": "no symbols", "symbols": [], "condition": ` + validCondition + `}`,
			`symbols: must be a non-empty array of symbol strings, e.g. ["EUR/USD"]`},
		{"missing symbols", `{"condition": ` + validCondition + `}`,
			`symbols: must be a non-empty array of symbol strings, e.g. ["EUR/USD"]`},
		{"symbols is null", `{"symbols": null, "condition": ` + validCondition + `}`,
			`symbols: must be a non-empty array of symbol strings, e.g. ["EUR/USD"]`},
		{"symbols is a string", `{"symbols": "EUR/USD", "condition": ` + validCondition + `}`,
			`symbols: must be a non-empty array of symbol strings, e.g. ["EUR/USD"]`},
		{"empty symbol", `{"symbols": ["EUR/USD", ""], "condition": ` + validCondition + `}`,
			`symbols[1]: must be a non-empty string, e.g. "EUR/USD"`},
		{"blank symbol", `{"symbols": ["   "], "condition": ` + validCondition + `}`,
			`symbols[0]: must be a non-empty string, e.g. "EUR/USD"`},
		{"symbol is a number", `{"symbols": ["EUR/USD", "BTC/USD", 7], "condition": ` + validCondition + `}`,
			`symbols[2]: must be a non-empty string, e.g. "EUR/USD"`},
		{"symbols before condition", `{"symbols": [], "condition": {"left": {"vibes": {}}}}`,
			`symbols: must be a non-empty array of symbol strings, e.g. ["EUR/USD"]`},

		{"missing condition", `{"symbols": ["EUR/USD"]}`,
			`condition: missing; expected an object with "all", "any" or a comparison with "left", "op" and "right"`},
		{"condition is null", `{"symbols": ["EUR/USD"], "condition": null}`,
			`condition: must be an object with "all", "any" or a comparison with "left", "op" and "right"`},
		{"condition problem carries its path", `{"symbols": ["EUR/USD"], "condition": {"all": [` + validCondition + `, {"left": {"price": {}}, "op": "between", "right": {"value": 1}}]}}`,
			`condition.all[1].op: unknown operator "between"; supported: crosses_above, crosses_below, gt, gte, lt, lte`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &fakeStore{}
			_, err := New(store, nil).Create(context.Background(), "u1", []byte(tt.body))
			var invalid *condition.Error
			if !errors.As(err, &invalid) {
				t.Fatalf("Create error = %v, want a *condition.Error", err)
			}
			if invalid.Error() != tt.want {
				t.Errorf("error = %q, want %q", invalid.Error(), tt.want)
			}
			if len(store.created) != 0 {
				t.Errorf("an invalid rule reached the store: %+v", store.created)
			}
		})
	}
}

func TestCreate(t *testing.T) {
	tests := []struct {
		name          string
		body          string
		wantName      string
		wantSymbols   []string
		wantCondition string
		wantKind      condition.Kind
	}{
		{"all fields",
			`{"name": "crud", "symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1e9}}}`,
			"crud", []string{"EUR/USD"}, `{"left":{"price":{}},"op":"gt","right":{"value":1e9}}`, condition.Stream},
		{"name is optional",
			`{"symbols": ["AAPL"], "condition": ` + validCondition + `}`,
			"", []string{"AAPL"}, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`, condition.Stream},
		{"null name is no name",
			`{"name": null, "symbols": ["AAPL"], "condition": ` + validCondition + `}`,
			"", []string{"AAPL"}, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`, condition.Stream},
		{"unknown top-level keys are ignored",
			`{"name": "x", "symbols": ["AAPL"], "condition": ` + validCondition + `, "note": {"a": 1}, "enabled": true}`,
			"x", []string{"AAPL"}, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`, condition.Stream},
		{"symbols are trimmed and de-duplicated, first occurrence kept, case untouched",
			`{"symbols": ["EUR/USD", " BTC/USD ", "EUR/USD", "eur/usd", "EVAL:A", "BTC/USD"], "condition": ` + validCondition + `}`,
			"", []string{"EUR/USD", "BTC/USD", "eur/usd", "EVAL:A"}, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`, condition.Stream},
		{"the condition is stored compact, numbers as written",
			"{\"symbols\": [\"AAPL\"], \"condition\": {\n  \"left\": {\"indicator\": {\"name\": \"rsi\", \"interval\": \"1day\", \"time_period\": 14.0}},\n  \"op\": \"lt\",\n  \"right\": {\"value\": 30}\n}}",
			"", []string{"AAPL"}, `{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14.0}},"op":"lt","right":{"value":30}}`, condition.Daily},
	}
	idFormat := regexp.MustCompile(`^r_[0-9a-f]{16}$`)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &fakeStore{}
			before := time.Now()
			got, err := New(store, nil).Create(context.Background(), "u1", []byte(tt.body))
			if err != nil {
				t.Fatalf("Create error: %v", err)
			}
			if !idFormat.MatchString(got.ID) {
				t.Errorf("ID = %q, want r_ and 16 hex characters", got.ID)
			}
			if got.UserID != "u1" {
				t.Errorf("UserID = %q, want u1", got.UserID)
			}
			if got.Name != tt.wantName {
				t.Errorf("Name = %q, want %q", got.Name, tt.wantName)
			}
			if !slices.Equal(got.Symbols, tt.wantSymbols) {
				t.Errorf("Symbols = %q, want %q", got.Symbols, tt.wantSymbols)
			}
			if string(got.Condition) != tt.wantCondition {
				t.Errorf("Condition = %s, want %s", got.Condition, tt.wantCondition)
			}
			if got.CreatedAt.Location() != time.UTC || got.CreatedAt.Before(before) || got.CreatedAt.After(time.Now()) {
				t.Errorf("CreatedAt = %v, want the current time in UTC", got.CreatedAt)
			}

			if len(store.created) != 1 {
				t.Fatalf("store received %d rules, want 1", len(store.created))
			}
			if stored := store.created[0]; stored.ID != got.ID || string(stored.Condition) != tt.wantCondition {
				t.Errorf("store received %+v, want the returned rule", stored)
			}
			if c := store.conditions[0]; c == nil || c.Kind() != tt.wantKind {
				t.Errorf("store received the condition %v, want one of kind %v", c, tt.wantKind)
			}
		})
	}
}

func TestCreateIDsAreUnique(t *testing.T) {
	store := &fakeStore{}
	svc := New(store, nil)
	body := []byte(`{"symbols": ["EUR/USD"], "condition": ` + validCondition + `}`)
	seen := map[string]struct{}{}
	for range 1000 {
		r, err := svc.Create(context.Background(), "u1", body)
		if err != nil {
			t.Fatalf("Create error: %v", err)
		}
		if _, dup := seen[r.ID]; dup {
			t.Fatalf("rule id %s was issued twice", r.ID)
		}
		seen[r.ID] = struct{}{}
	}
}

func TestCreateStoreFailure(t *testing.T) {
	failure := errors.New("disk full")
	_, err := New(&fakeStore{err: failure}, nil).Create(context.Background(), "u1",
		[]byte(`{"symbols": ["EUR/USD"], "condition": `+validCondition+`}`))
	if !errors.Is(err, failure) {
		t.Fatalf("Create error = %v, want it to wrap %v", err, failure)
	}
	var invalid *condition.Error
	if errors.As(err, &invalid) {
		t.Error("a store failure is reported as a validation error")
	}
}

func TestRulesAreScopedToTheirUser(t *testing.T) {
	ctx := context.Background()
	svc := newStoredService(t)

	first, err := svc.Create(ctx, "alice", []byte(`{"name": "first", "symbols": ["EUR/USD"], "condition": `+validCondition+`}`))
	if err != nil {
		t.Fatalf("Create error: %v", err)
	}
	second, err := svc.Create(ctx, "alice", []byte(`{"name": "second", "symbols": ["BTC/USD", "ETH/USD"], "condition": `+validCondition+`}`))
	if err != nil {
		t.Fatalf("Create error: %v", err)
	}

	listed, err := svc.List(ctx, "alice")
	if err != nil {
		t.Fatalf("List error: %v", err)
	}
	if len(listed) != 2 || listed[0].ID != first.ID || listed[1].ID != second.ID {
		t.Fatalf("List(alice) = %+v, want %s then %s", listed, first.ID, second.ID)
	}
	if got := listed[1]; got.Name != "second" || !slices.Equal(got.Symbols, second.Symbols) ||
		string(got.Condition) != string(second.Condition) || !got.CreatedAt.Equal(second.CreatedAt) {
		t.Errorf("stored rule = %+v, want %+v", got, second)
	}

	if others, err := svc.List(ctx, "bob"); err != nil || len(others) != 0 {
		t.Errorf("List(bob) = %+v, %v, want no rules", others, err)
	}
	if _, found, err := svc.Get(ctx, "bob", first.ID); err != nil || found {
		t.Errorf("Get(bob, alice's rule) found = %v, err = %v, want not found", found, err)
	}
	if found, err := svc.Delete(ctx, "bob", first.ID); err != nil || found {
		t.Errorf("Delete(bob, alice's rule) found = %v, err = %v, want not found", found, err)
	}

	got, found, err := svc.Get(ctx, "alice", first.ID)
	if err != nil || !found || got.Name != "first" {
		t.Fatalf("Get(alice) = %+v, %v, %v, want the first rule still there", got, found, err)
	}

	if found, err := svc.Delete(ctx, "alice", first.ID); err != nil || !found {
		t.Fatalf("Delete(alice) found = %v, err = %v, want found", found, err)
	}
	if found, err := svc.Delete(ctx, "alice", first.ID); err != nil || found {
		t.Errorf("second Delete(alice) found = %v, err = %v, want not found", found, err)
	}
	if _, found, err := svc.Get(ctx, "alice", first.ID); err != nil || found {
		t.Errorf("Get after delete found = %v, err = %v, want not found", found, err)
	}
	listed, err = svc.List(ctx, "alice")
	if err != nil || len(listed) != 1 || listed[0].ID != second.ID {
		t.Errorf("List(alice) after delete = %+v, %v, want only %s", listed, err, second.ID)
	}
}
