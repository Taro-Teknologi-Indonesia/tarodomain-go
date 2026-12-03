package tarodomain_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
	"github.com/Taro-Teknologi-Indonesia/tarodomain-go/local"
)

// fundsDeposited is the current build's event, at 1.1.0. At 1.0.0 it was
// {"cents"}; 1.1.0 renamed cents to amount and added currency.
type fundsDeposited struct {
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

func (fundsDeposited) EventName() string    { return "FundsDeposited" }
func (fundsDeposited) EventVersion() string { return "1.1.0" }

// fundsDepositedV1 is the same event as an older build wrote it.
type fundsDepositedV1 struct {
	Cents int64 `json:"cents"`
}

func (fundsDepositedV1) EventName() string { return "FundsDeposited" }

type accountClosed struct {
	Reason string `json:"reason"`
}

func (accountClosed) EventName() string { return "AccountClosed" }

// callbackSet has no JSON form: encoding/json refuses a func field.
type callbackSet struct {
	Callback func() `json:"callback"`
}

func (callbackSet) EventName() string { return "CallbackSet" }

type unregistered struct{}

func (unregistered) EventName() string { return "Unregistered" }

func upcastFundsDeposited(data json.RawMessage) (json.RawMessage, error) {
	var v1 struct {
		Cents int64 `json:"cents"`
	}
	if err := json.Unmarshal(data, &v1); err != nil {
		return nil, err
	}
	return json.Marshal(fundsDeposited{Amount: v1.Cents, Currency: "IDR"})
}

func currentRegistry(t *testing.T) *tarodomain.EventRegistry {
	t.Helper()
	r := tarodomain.NewEventRegistry()
	must(t, tarodomain.RegisterEvent[fundsDeposited](r))
	must(t, tarodomain.RegisterEvent[accountClosed](r))
	must(t, tarodomain.RegisterEvent[callbackSet](r))
	must(t, r.RegisterUpcaster("FundsDeposited", "1.0.0", "1.1.0", upcastFundsDeposited))
	return r
}

func newStore(t *testing.T) *tarodomain.EventStore {
	t.Helper()
	adapter, err := local.NewProvider().CreateEventStoreAdapter()
	must(t, err)
	return tarodomain.NewEventStore(adapter, currentRegistry(t))
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func hasCode(err error, code tarodomain.ErrorCode) bool {
	return errors.Is(err, tarodomain.ErrCode(code))
}

func contextOf(err error, key string) any {
	if fe, ok := tarodomain.AsError(err); ok {
		return fe.Context[key]
	}
	return nil
}

var testEpoch = time.Date(2026, 3, 4, 5, 6, 7, 8_000_000, time.UTC)

// raise wraps payload in an envelope with every field set; n varies the time.
func raise(t *testing.T, correlation tarodomain.UUID, n int, payload tarodomain.Event) tarodomain.DomainEvent {
	t.Helper()
	e, err := tarodomain.NewDomainEvent(tarodomain.EventEnvelope{
		ID:                 tarodomain.NewUUIDv7(),
		CorrelationID:      correlation,
		CausationID:        tarodomain.NewUUIDv7(),
		CommandCausationID: tarodomain.NewUUIDv7(),
		Metadata:           tarodomain.MustMetadata(map[string]any{"source": "test", "n": n}),
		OccurredAt:         testEpoch.Add(time.Duration(n) * time.Millisecond),
	}, payload)
	must(t, err)
	return e
}

func accountStream(category string) string {
	return tarodomain.StreamForAggregate(category, tarodomain.NewAggregateID())
}

func ids(events []tarodomain.DomainEvent) []tarodomain.UUID {
	out := make([]tarodomain.UUID, len(events))
	for i, e := range events {
		out[i] = e.Envelope().ID
	}
	return out
}

func TestEventStoreTypedRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := newStore(t)
	stream := accountStream("Account")
	corr := tarodomain.NewUUIDv7()
	in := []tarodomain.DomainEvent{
		raise(t, corr, 1, fundsDeposited{Amount: 500, Currency: "IDR"}),
		raise(t, corr, 2, accountClosed{Reason: "moved"}),
	}
	res, err := store.AppendToStream(ctx, stream, in, 0)
	must(t, err)
	if res.StreamID != stream || res.PreviousVersion != 0 || res.NewVersion != 2 {
		t.Fatalf("append result %+v", res)
	}

	out, err := store.LoadStream(ctx, stream, 0, 0)
	must(t, err)
	if len(out) != 2 {
		t.Fatalf("loaded %d events", len(out))
	}
	for i := range in {
		if !reflect.DeepEqual(out[i].Envelope(), in[i].Envelope()) {
			t.Errorf("event %d envelope:\n got %+v\nwant %+v", i, out[i].Envelope(), in[i].Envelope())
		}
		if out[i].Name() != in[i].Name() || out[i].Version() != in[i].Version() {
			t.Errorf("event %d: %s@%s", i, out[i].Name(), out[i].Version())
		}
	}
	if got, ok := tarodomain.EventAs[fundsDeposited](out[0]); !ok || got.Event != (fundsDeposited{500, "IDR"}) {
		t.Errorf("first payload %#v", out[0].Payload())
	}
	if got, ok := tarodomain.EventAs[accountClosed](out[1]); !ok || got.Event.Reason != "moved" {
		t.Errorf("second payload %#v", out[1].Payload())
	}

	tail, err := store.LoadStream(ctx, stream, 1, 0)
	must(t, err)
	if len(tail) != 1 || tail[0].Envelope().ID != in[1].Envelope().ID {
		t.Errorf("after version 1: %v", ids(tail))
	}
	if v, err := store.StreamVersion(ctx, stream); err != nil || v != 2 {
		t.Errorf("version %d, %v", v, err)
	}
	if ok, err := store.StreamExists(ctx, stream); err != nil || !ok {
		t.Errorf("exists %v, %v", ok, err)
	}
	if md, ok, err := store.StreamMetadata(ctx, stream); err != nil || !ok || md.Version != 2 {
		t.Errorf("metadata %+v %v %v", md, ok, err)
	}
	byID, err := store.LoadByIDs(ctx, []tarodomain.UUID{in[1].Envelope().ID, in[0].Envelope().ID})
	must(t, err)
	if len(byID) != 2 || byID[0].Envelope().ID != in[1].Envelope().ID || !tarodomain.EventIs[fundsDeposited](byID[1]) {
		t.Errorf("by IDs: %v", ids(byID))
	}
	must(t, store.DeleteStream(ctx, stream))
	if ok, err := store.StreamExists(ctx, stream); err != nil || ok {
		t.Errorf("exists after delete %v, %v", ok, err)
	}
}

func TestEventStoreCrossStreamReads(t *testing.T) {
	ctx := context.Background()
	store := newStore(t)
	a1, a2, other := accountStream("Account"), accountStream("Account"), accountStream("Ledger")
	corr := tarodomain.NewUUIDv7()
	e1 := raise(t, corr, 1, fundsDeposited{Amount: 1})
	e2 := raise(t, tarodomain.NewUUIDv7(), 2, fundsDeposited{Amount: 2})
	e3 := raise(t, corr, 3, accountClosed{Reason: "x"})
	e4 := raise(t, tarodomain.NewUUIDv7(), 4, fundsDeposited{Amount: 4})
	_, err := store.AppendToStream(ctx, a1, []tarodomain.DomainEvent{e1}, 0)
	must(t, err)
	_, err = store.AppendToStream(ctx, other, []tarodomain.DomainEvent{e2}, 0)
	must(t, err)
	_, err = store.AppendToStream(ctx, a2, []tarodomain.DomainEvent{e3}, 0)
	must(t, err)
	_, err = store.AppendToStream(ctx, a1, []tarodomain.DomainEvent{e4}, 1)
	must(t, err)
	id := func(e tarodomain.DomainEvent) tarodomain.UUID { return e.Envelope().ID }

	all, err := store.LoadAll(ctx, tarodomain.UUID{}, 0)
	must(t, err)
	if want := []tarodomain.UUID{id(e1), id(e2), id(e3), id(e4)}; !reflect.DeepEqual(ids(all), want) {
		t.Errorf("$all: %v", ids(all))
	}
	after, err := store.LoadAll(ctx, id(e2), 1)
	must(t, err)
	if !reflect.DeepEqual(ids(after), []tarodomain.UUID{id(e3)}) {
		t.Errorf("$all after e2, max 1: %v", ids(after))
	}
	viaAll, err := store.LoadStreamAfterEvent(ctx, tarodomain.StreamAll, id(e3), 0)
	must(t, err)
	if !reflect.DeepEqual(ids(viaAll), []tarodomain.UUID{id(e4)}) {
		t.Errorf("$all stream after e3: %v", ids(viaAll))
	}
	category, err := store.LoadStreamAfterEvent(ctx, "Account", tarodomain.UUID{}, 0)
	must(t, err)
	if want := []tarodomain.UUID{id(e1), id(e3), id(e4)}; !reflect.DeepEqual(ids(category), want) {
		t.Errorf("category: %v", ids(category))
	}
	if !tarodomain.EventIs[accountClosed](category[1]) {
		t.Errorf("category event 2 is %T", category[1].Payload())
	}
	correlated, err := store.LoadByCorrelationID(ctx, corr)
	must(t, err)
	if want := []tarodomain.UUID{id(e1), id(e3)}; !reflect.DeepEqual(ids(correlated), want) {
		t.Errorf("correlation: %v", ids(correlated))
	}
}

func TestEventStoreRefusesBadEventsAndStoresNone(t *testing.T) {
	ctx := context.Background()
	corr := tarodomain.NewUUIDv7()
	for _, tc := range []struct {
		name    string
		bad     tarodomain.Event
		code    tarodomain.ErrorCode
		context map[string]any
	}{
		{"unknown type", unregistered{}, tarodomain.CodeUnknownEventType,
			map[string]any{"eventType": "Unregistered"}},
		{"old version", fundsDepositedV1{Cents: 5}, tarodomain.CodeEventVersionMismatch,
			map[string]any{"eventVersion": "1.0.0", "registeredVersion": "1.1.0"}},
		{"unserializable payload", callbackSet{Callback: func() {}}, tarodomain.CodeSerializationError,
			map[string]any{"eventType": "CallbackSet"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newStore(t)
			stream := accountStream("Account")
			// The bad event comes last, so a store that wrote as it went
			// would already have written the first.
			bad := raise(t, corr, 2, tc.bad)
			events := []tarodomain.DomainEvent{raise(t, corr, 1, fundsDeposited{Amount: 1}), bad}
			_, err := store.AppendToStream(ctx, stream, events, 0)
			if !hasCode(err, tc.code) {
				t.Fatalf("err = %v, want %s", err, tc.code)
			}
			if got := contextOf(err, "streamId"); got != stream {
				t.Errorf("streamId = %v", got)
			}
			if got := contextOf(err, "eventId"); got != bad.Envelope().ID.String() {
				t.Errorf("eventId = %v", got)
			}
			for k, v := range tc.context {
				if got := contextOf(err, k); got != v {
					t.Errorf("%s = %v, want %v", k, got, v)
				}
			}
			if v, err := store.StreamVersion(ctx, stream); err != nil || v != 0 {
				t.Errorf("stream version %d, %v: something was stored", v, err)
			}
			if all, err := store.Adapter().LoadAll(ctx, tarodomain.UUID{}, 0); err != nil || len(all) != 0 {
				t.Errorf("store holds %d events, %v", len(all), err)
			}
		})
	}
}

func TestEventStoreUpcastsWhatAnOlderBuildStored(t *testing.T) {
	ctx := context.Background()
	adapter, err := local.NewProvider().CreateEventStoreAdapter()
	must(t, err)
	oldRegistry := tarodomain.NewEventRegistry()
	must(t, tarodomain.RegisterEvent[fundsDepositedV1](oldRegistry))
	oldBuild := tarodomain.NewEventStore(adapter, oldRegistry)
	newBuild := tarodomain.NewEventStore(adapter, currentRegistry(t))

	stream := accountStream("Account")
	old := raise(t, tarodomain.NewUUIDv7(), 1, fundsDepositedV1{Cents: 750})
	_, err = oldBuild.AppendToStream(ctx, stream, []tarodomain.DomainEvent{old}, 0)
	must(t, err)

	// The new build refuses to write the old version, but reads it upcast.
	_, err = newBuild.AppendToStream(ctx, stream, []tarodomain.DomainEvent{raise(t, tarodomain.NewUUIDv7(), 2, fundsDepositedV1{})}, 1)
	if !hasCode(err, tarodomain.CodeEventVersionMismatch) {
		t.Fatalf("new build appended an old version: %v", err)
	}
	out, err := newBuild.LoadStream(ctx, stream, 0, 0)
	must(t, err)
	if len(out) != 1 || out[0].Version() != "1.1.0" {
		t.Fatalf("loaded %v", out)
	}
	got, ok := tarodomain.EventAs[fundsDeposited](out[0])
	if !ok || got.Event != (fundsDeposited{Amount: 750, Currency: "IDR"}) {
		t.Errorf("upcast payload %#v", out[0].Payload())
	}
	if !reflect.DeepEqual(got.Envelope, old.Envelope()) {
		t.Errorf("envelope changed: %+v", got.Envelope)
	}
	raw, err := newBuild.Adapter().LoadStream(ctx, stream, 0, 0)
	must(t, err)
	if raw[0].EventVersion != "1.0.0" {
		t.Errorf("stored version rewritten to %s", raw[0].EventVersion)
	}
}

func TestEventStoreUnreadableEventFailsTheWholeLoad(t *testing.T) {
	ctx := context.Background()
	store := newStore(t)
	stream := accountStream("Account")
	corr := tarodomain.NewUUIDv7()
	good := raise(t, corr, 1, fundsDeposited{Amount: 1})
	_, err := store.AppendToStream(ctx, stream, []tarodomain.DomainEvent{good}, 0)
	must(t, err)
	strange := tarodomain.SerializedEvent{
		EventID:       tarodomain.NewUUIDv7(),
		EventType:     "FromTheFuture",
		EventVersion:  "1.0.0",
		CorrelationID: corr,
		Data:          json.RawMessage(`{}`),
		OccurredAt:    testEpoch,
	}
	_, err = store.Adapter().AppendToStream(ctx, stream, []tarodomain.SerializedEvent{strange}, 1)
	must(t, err)

	for _, tc := range []struct {
		name       string
		load       func() ([]tarodomain.DomainEvent, error)
		key, value string
	}{
		{"stream", func() ([]tarodomain.DomainEvent, error) { return store.LoadStream(ctx, stream, 0, 0) }, "streamId", stream},
		{"category", func() ([]tarodomain.DomainEvent, error) {
			return store.LoadStreamAfterEvent(ctx, "Account", tarodomain.UUID{}, 0)
		}, "streamId", "Account"},
		{"all", func() ([]tarodomain.DomainEvent, error) { return store.LoadAll(ctx, tarodomain.UUID{}, 0) }, "streamId", tarodomain.StreamAll},
		{"correlation", func() ([]tarodomain.DomainEvent, error) { return store.LoadByCorrelationID(ctx, corr) }, "correlationId", corr.String()},
		{"ids", func() ([]tarodomain.DomainEvent, error) {
			return store.LoadByIDs(ctx, []tarodomain.UUID{good.Envelope().ID, strange.EventID})
		}, "eventId", strange.EventID.String()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := tc.load()
			if !hasCode(err, tarodomain.CodeUnknownEventType) || out != nil {
				t.Fatalf("got %d events, err %v", len(out), err)
			}
			if got := contextOf(err, tc.key); got != tc.value {
				t.Errorf("%s = %v, want %v", tc.key, got, tc.value)
			}
		})
	}

	// Raw reads still see both, so a reader can step past the bad one.
	raw, err := store.Adapter().LoadAll(ctx, good.Envelope().ID, 0)
	must(t, err)
	if len(raw) != 1 || raw[0].EventID != strange.EventID {
		t.Errorf("raw read after the good event: %+v", raw)
	}
}

func TestEventStoreConcurrentAppendsOneConflicts(t *testing.T) {
	ctx := context.Background()
	store := newStore(t)
	stream := accountStream("Account")
	events := []tarodomain.DomainEvent{
		raise(t, tarodomain.NewUUIDv7(), 1, fundsDeposited{Amount: 1}),
		raise(t, tarodomain.NewUUIDv7(), 2, fundsDeposited{Amount: 2}),
	}
	errs := make([]error, len(events))
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range events {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, errs[i] = store.AppendToStream(ctx, stream, events[i:i+1], 0)
		}()
	}
	close(start)
	wg.Wait()

	winner := -1
	for i, err := range errs {
		switch {
		case err == nil:
			if winner >= 0 {
				t.Fatal("both appends won")
			}
			winner = i
		case !hasCode(err, tarodomain.CodeOptimisticConcurrency):
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if winner < 0 {
		t.Fatalf("no append won: %v", errs)
	}
	out, err := store.LoadStream(ctx, stream, 0, 0)
	must(t, err)
	if len(out) != 1 || out[0].Envelope().ID != events[winner].Envelope().ID {
		t.Errorf("stream holds %v, want the winner's event", ids(out))
	}
}
