package tarodomain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
)

// accountOpened is at 1.2.0. Its 1.0.0 form was {"name"}, 1.1.0 renamed name
// to owner, and 1.2.0 added currency.
type accountOpened struct {
	Owner    string `json:"owner"`
	Currency string `json:"currency"`
}

func (accountOpened) EventName() string    { return "AccountOpened" }
func (accountOpened) EventVersion() string { return "1.2.0" }

// accountOpenedClone claims the same name from another Go type.
type accountOpenedClone struct{}

func (accountOpenedClone) EventName() string { return "AccountOpened" }

type unnamedEvent struct{}

func (unnamedEvent) EventName() string { return "" }

type emptyVersionEvent struct{}

func (emptyVersionEvent) EventName() string    { return "EmptyVersion" }
func (emptyVersionEvent) EventVersion() string { return "" }

func renameNameToOwner(data json.RawMessage) (json.RawMessage, error) {
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	m["owner"] = m["name"]
	delete(m, "name")
	return json.Marshal(m)
}

func addCurrency(data json.RawMessage) (json.RawMessage, error) {
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	m["currency"] = "IDR"
	return json.Marshal(m)
}

func stored(t *testing.T, name, version, data string) SerializedEvent {
	t.Helper()
	env := NewEventEnvelope(context.Background())
	return SerializedEvent{
		EventID:       env.ID,
		EventType:     name,
		EventVersion:  version,
		CorrelationID: env.CorrelationID,
		Data:          json.RawMessage(data),
		Metadata:      MustMetadata(map[string]any{"tenant": "t1"}),
		OccurredAt:    env.OccurredAt,
	}
}

func mustRegister(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// accountRegistry registers the upcasters before the event, and the second
// step before the first.
func accountRegistry(t *testing.T) *EventRegistry {
	t.Helper()
	r := NewEventRegistry()
	mustRegister(t, r.RegisterUpcaster("AccountOpened", "1.1.0", "1.2.0", addCurrency))
	mustRegister(t, r.RegisterUpcaster("AccountOpened", "1.0.0", "1.1.0", renameNameToOwner))
	mustRegister(t, RegisterEvent[accountOpened](r))
	return r
}

func TestRegistryUpcastsChainRegisteredOutOfOrder(t *testing.T) {
	r := accountRegistry(t)
	cases := []struct{ version, data string }{
		{"1.0.0", `{"name":"ana"}`},
		{"1.1.0", `{"owner":"ana"}`},
		{"1.2.0", `{"owner":"ana","currency":"IDR"}`},
	}
	for _, c := range cases {
		s := stored(t, "AccountOpened", c.version, c.data)
		d, err := r.Deserialize(s)
		if err != nil {
			t.Fatalf("%s: %v", c.version, err)
		}
		got, ok := EventAs[accountOpened](d)
		if !ok || got.Event != (accountOpened{Owner: "ana", Currency: "IDR"}) {
			t.Errorf("%s: %+v %v", c.version, got, ok)
		}
		if d.Name() != "AccountOpened" || d.Version() != "1.2.0" {
			t.Errorf("%s: name %s version %s", c.version, d.Name(), d.Version())
		}
		env := d.Envelope()
		if env.ID != s.EventID || env.CorrelationID != s.CorrelationID ||
			!env.OccurredAt.Equal(s.OccurredAt) || !env.Metadata.Equal(s.Metadata) {
			t.Errorf("%s: envelope %+v, stored %+v", c.version, env, s)
		}
	}
}

func TestRegistryStopsAtRegisteredVersion(t *testing.T) {
	// A chain that goes past the registered version stops at it.
	r := NewEventRegistry()
	mustRegister(t, RegisterEvent[moneyDeposited](r))
	mustRegister(t, r.RegisterUpcaster("MoneyDeposited", "0.9.0", "1.0.0", func(d json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage(`{"amount":9}`), nil
	}))
	mustRegister(t, r.RegisterUpcaster("MoneyDeposited", "1.0.0", "1.1.0", func(json.RawMessage) (json.RawMessage, error) {
		return nil, errors.New("must not run")
	}))
	d, err := r.Deserialize(stored(t, "MoneyDeposited", "0.9.0", `{}`))
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := EventAs[moneyDeposited](d); got.Event.Amount != 9 {
		t.Errorf("%+v", got)
	}
}

func TestRegistryVersionMismatch(t *testing.T) {
	r := NewEventRegistry()
	mustRegister(t, r.RegisterUpcaster("AccountOpened", "1.1.0", "1.2.0", addCurrency))
	mustRegister(t, RegisterEvent[accountOpened](r))
	for _, v := range []string{"1.0.0", "2.0.0"} { // a missing step; a newer version
		_, err := r.Deserialize(stored(t, "AccountOpened", v, `{"name":"ana"}`))
		if !isCode(err, CodeEventVersionMismatch) {
			t.Fatalf("%s: %v", v, err)
		}
		e, _ := AsError(err)
		if e.Context["storedVersion"] != v || e.Context["registeredVersion"] != "1.2.0" {
			t.Errorf("%s: context %v", v, e.Context)
		}
	}
}

func TestRegistryUnknownType(t *testing.T) {
	r := accountRegistry(t)
	_, err := r.Deserialize(stored(t, "Nope", "1.0.0", `{}`))
	if !isCode(err, CodeUnknownEventType) {
		t.Fatal(err)
	}
	if e, _ := AsError(err); e.Context["eventType"] != "Nope" {
		t.Errorf("context %v", e.Context)
	}
}

func TestRegistryJSONFailure(t *testing.T) {
	r := accountRegistry(t)
	// At the registered version, and after an upcaster produced bad data.
	_, err := r.Deserialize(stored(t, "AccountOpened", "1.2.0", `{"owner":5}`))
	if !isCode(err, CodeSerializationError) {
		t.Errorf("registered version: %v", err)
	}
	_, err = r.Deserialize(stored(t, "AccountOpened", "1.0.0", `{"name":["x"]}`))
	if !isCode(err, CodeSerializationError) {
		t.Errorf("after upcasting: %v", err)
	}
	_, err = r.Deserialize(stored(t, "AccountOpened", "1.0.0", `not json`))
	if !isCode(err, CodeSerializationError) {
		t.Errorf("upcaster on bad JSON: %v", err)
	}
}

func TestRegistryUpcasterError(t *testing.T) {
	boom := NewDomainError("BOOM", "boom")
	r := NewEventRegistry()
	mustRegister(t, RegisterEvent[accountOpened](r))
	mustRegister(t, r.RegisterUpcaster("AccountOpened", "1.1.0", "1.2.0", func(json.RawMessage) (json.RawMessage, error) {
		return nil, boom
	}))
	_, err := r.Deserialize(stored(t, "AccountOpened", "1.1.0", `{}`))
	if !isCode(err, CodeSerializationError) || !errors.Is(err, boom) {
		t.Fatalf("%v", err)
	}
	if !strings.Contains(err.Error(), "1.1.0 → 1.2.0") {
		t.Errorf("message %q", err)
	}
}

func TestRegistryDuplicateNamesBothTypes(t *testing.T) {
	r := accountRegistry(t)
	err := RegisterEvent[accountOpenedClone](r)
	if !isCode(err, CodeDuplicateEventRegistration) {
		t.Fatal(err)
	}
	for _, typ := range []string{"tarodomain.accountOpened", "tarodomain.accountOpenedClone"} {
		if !strings.Contains(err.Error(), typ) {
			t.Errorf("%q does not name %s", err, typ)
		}
	}
	if !isCode(RegisterEvent[accountOpened](r), CodeDuplicateEventRegistration) {
		t.Error("same type twice")
	}
	if v, _ := r.RegisteredVersion("AccountOpened"); v != "1.2.0" {
		t.Errorf("first registration replaced: %s", v)
	}
}

func TestRegistryInvalidEventTypes(t *testing.T) {
	r := NewEventRegistry()
	for name, err := range map[string]error{
		"pointer":       RegisterEvent[*moneyDeposited](r),
		"interface":     RegisterEvent[Event](r),
		"empty name":    RegisterEvent[unnamedEvent](r),
		"empty version": RegisterEvent[emptyVersionEvent](r),
	} {
		if !isCode(err, CodeInvalidConfiguration) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if len(r.Names()) != 0 {
		t.Errorf("registered %v", r.Names())
	}
}

func TestRegistryInvalidUpcasters(t *testing.T) {
	r := NewEventRegistry()
	mustRegister(t, r.RegisterUpcaster("E", "1.0.0", "1.1.0", addCurrency))
	mustRegister(t, r.RegisterUpcaster("E", "1.1.0", "2.0.0", addCurrency))
	mustRegister(t, r.RegisterUpcaster("Other", "2.0.0", "1.0.0", addCurrency)) // another event's chain is separate
	for name, err := range map[string]error{
		"to itself":     r.RegisterUpcaster("E", "3.0.0", "3.0.0", addCurrency),
		"same from":     r.RegisterUpcaster("E", "1.0.0", "1.2.0", addCurrency),
		"closes a loop": r.RegisterUpcaster("E", "2.0.0", "1.0.0", addCurrency),
		"short loop":    r.RegisterUpcaster("E", "2.0.0", "1.1.0", addCurrency),
		"nil function":  r.RegisterUpcaster("E", "2.0.0", "3.0.0", nil),
		"empty name":    r.RegisterUpcaster("", "2.0.0", "3.0.0", addCurrency),
		"empty from":    r.RegisterUpcaster("E", "", "3.0.0", addCurrency),
		"empty to":      r.RegisterUpcaster("E", "2.0.0", "", addCurrency),
	} {
		if !isCode(err, CodeInvalidConfiguration) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// The refused ones changed nothing: 2.0.0 → 3.0.0 is still free.
	mustRegister(t, r.RegisterUpcaster("E", "2.0.0", "3.0.0", addCurrency))
}

func TestRegistryLookups(t *testing.T) {
	r := accountRegistry(t)
	mustRegister(t, RegisterEvent[moneyWithdrawn](r))
	mustRegister(t, RegisterEvent[moneyDeposited](r))
	if got := r.Names(); !slices.Equal(got, []string{"AccountOpened", "MoneyDeposited", "MoneyWithdrawn"}) {
		t.Errorf("names %v", got)
	}
	if v, ok := r.RegisteredVersion("MoneyWithdrawn"); !ok || v != "2.1.0" {
		t.Errorf("version %s %v", v, ok)
	}
	if _, ok := r.RegisteredVersion("Nope"); ok {
		t.Error("unknown name has a version")
	}
	for _, c := range []struct {
		name, version string
		want          bool
	}{
		{"AccountOpened", "1.2.0", true},
		{"AccountOpened", "", true},
		{"AccountOpened", "1.0.0", false}, // upcastable, but not registered at it
		{"Nope", "", false},
	} {
		if got := r.Knows(c.name, c.version); got != c.want {
			t.Errorf("Knows(%q, %q) = %v", c.name, c.version, got)
		}
	}
}

func TestRegistryConcurrentReads(t *testing.T) {
	r := accountRegistry(t)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 50 {
				owner := fmt.Sprintf("o%d-%d", i, j)
				d, err := r.Deserialize(stored(t, "AccountOpened", "1.0.0", `{"name":"`+owner+`"}`))
				if err != nil {
					t.Error(err)
					return
				}
				if got, _ := EventAs[accountOpened](d); got.Event.Owner != owner {
					t.Errorf("owner %q, want %q", got.Event.Owner, owner)
				}
				_ = r.Names()
				_ = r.Knows("AccountOpened", "1.2.0")
			}
		}()
	}
	wg.Wait()
}
