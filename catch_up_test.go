package tarodomain_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
	"github.com/Taro-Teknologi-Indonesia/tarodomain-go/local"
)

// Catch-up (§18) on the local provider: raw events appended straight to the
// adapter, a SubscriptionManager, and a CronDispatcher whose handlers record
// what they get.

// tick is the catch-up tests' event.
type tick struct {
	N int `json:"n"`
}

func (tick) EventName() string { return "Tick" }

type catchUpRig struct {
	provider  *local.Provider
	events    tarodomain.EventStoreAdapter
	dead      tarodomain.DeadLetterStore
	processed tarodomain.ProcessedEventStore
	registry  *tarodomain.EventRegistry
	subs      *tarodomain.SubscriptionManager
}

func newCatchUpRig(t *testing.T) *catchUpRig {
	t.Helper()
	p := local.NewProvider()
	events, err := p.CreateEventStoreAdapter()
	must(t, err)
	dead, err := p.CreateDeadLetterStore()
	must(t, err)
	processed, err := p.CreateProcessedEventStore()
	must(t, err)
	registry := tarodomain.NewEventRegistry()
	must(t, tarodomain.RegisterEvent[tick](registry))
	return &catchUpRig{provider: p, events: events, dead: dead, processed: processed, registry: registry,
		subs: tarodomain.NewSubscriptionManager(events)}
}

func (r *catchUpRig) dispatcher(t *testing.T, opts ...tarodomain.CronOption) *tarodomain.CronDispatcher {
	t.Helper()
	d, err := tarodomain.NewCronDispatcher(r.subs, r.registry, r.dead, opts...)
	must(t, err)
	return d
}

// appendRaw appends one stored event to the stream, with the ID given (a
// fresh one if zero) and the data given (a tick numbered n if empty).
func (r *catchUpRig) appendRaw(t *testing.T, stream string, id tarodomain.UUID, n int, data string) tarodomain.UUID {
	t.Helper()
	ctx := context.Background()
	if id.IsZero() {
		id = tarodomain.NewUUIDv7()
	}
	if data == "" {
		data = fmt.Sprintf(`{"n":%d}`, n)
	}
	version, err := r.events.StreamVersion(ctx, stream)
	must(t, err)
	_, err = r.events.AppendToStream(ctx, stream, []tarodomain.SerializedEvent{{
		EventID: id, EventType: "Tick", EventVersion: "1.0.0", CorrelationID: tarodomain.NewUUIDv7(),
		Data: json.RawMessage(data), OccurredAt: time.Now().UTC(),
	}}, version)
	must(t, err)
	return id
}

// ticks appends n ticks, numbered from 1, to a new aggregate stream of type
// typ and returns their IDs.
func (r *catchUpRig) ticks(t *testing.T, typ string, n int) []tarodomain.UUID {
	t.Helper()
	stream := tarodomain.StreamForAggregate(typ, tarodomain.NewAggregateID())
	ids := make([]tarodomain.UUID, n)
	for i := range ids {
		ids[i] = r.appendRaw(t, stream, tarodomain.UUID{}, i+1, "")
	}
	return ids
}

func (r *catchUpRig) sub(t *testing.T, name string) tarodomain.Subscription {
	t.Helper()
	s, ok, err := r.subs.Get(context.Background(), name)
	must(t, err)
	if !ok {
		t.Fatalf("subscription %s is not stored", name)
	}
	return s
}

func (r *catchUpRig) deadLetters(t *testing.T, name string) []tarodomain.DeadLetterEntry {
	t.Helper()
	entries, err := r.dead.List(context.Background(), name, 0)
	must(t, err)
	return entries
}

// recorder is an EventHandler that records the IDs it gets. fail, when set,
// decides an event's error before it is recorded.
type recorder struct {
	name string
	mu   sync.Mutex
	got  []tarodomain.UUID
	fail func(ctx context.Context, e tarodomain.DomainEvent) error
}

func (h *recorder) Name() string { return h.name }

func (h *recorder) Handle(ctx context.Context, e tarodomain.DomainEvent) error {
	if h.fail != nil {
		if err := h.fail(ctx, e); err != nil {
			return err
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.got = append(h.got, e.Envelope().ID)
	return nil
}

func (h *recorder) ids() []tarodomain.UUID {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.got)
}

func failOn(id tarodomain.UUID, err error) func(context.Context, tarodomain.DomainEvent) error {
	return func(_ context.Context, e tarodomain.DomainEvent) error {
		if e.Envelope().ID == id {
			return err
		}
		return nil
	}
}

func catchUp(t *testing.T, d *tarodomain.CronDispatcher, name string) tarodomain.CatchUpResult {
	t.Helper()
	res, err := d.CatchUp(context.Background(), name)
	must(t, err)
	return res
}

func sameIDs(t *testing.T, what string, got, want []tarodomain.UUID) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s: got %v, want %v", what, got, want)
	}
}

var errReadModelDown = tarodomain.NewInfrastructureError("READ_MODEL_DOWN", "the read model is down")

func TestCatchUp(t *testing.T) {
	t.Run("batches and an exact HasMore", func(t *testing.T) {
		r := newCatchUpRig(t)
		ids := r.ticks(t, "Account", 4)
		d := r.dispatcher(t, tarodomain.CatchUpBatchSize(2))
		h := &recorder{name: "All"}
		must(t, d.Register(h, ""))
		for i, want := range []tarodomain.CatchUpResult{
			{Processed: 2, HasMore: true}, {Processed: 2}, {},
		} {
			if got := catchUp(t, d, "All"); got != want {
				t.Errorf("pass %d: %+v, want %+v", i+1, got, want)
			}
		}
		sameIDs(t, "handled", h.ids(), ids)
		if s := r.sub(t, "All"); s.LastSeen != ids[3] || s.StreamID != tarodomain.StreamAll {
			t.Errorf("subscription %+v, want $all at the last event", s)
		}
	})

	positionOrder := func(t *testing.T) {
		r := newCatchUpRig(t)
		i1, i2 := tarodomain.NewUUIDv7(), tarodomain.NewUUIDv7()
		if bytes.Compare(i1[:], i2[:]) > 0 {
			i1, i2 = i2, i1
		}
		d := r.dispatcher(t)
		h := &recorder{name: "All"}
		must(t, d.Register(h, tarodomain.StreamAll))
		slow := tarodomain.StreamForAggregate("Account", tarodomain.NewAggregateID())
		fast := tarodomain.StreamForAggregate("Account", tarodomain.NewAggregateID())
		r.appendRaw(t, fast, i2, 1, "")
		catchUp(t, d, "All")
		r.appendRaw(t, slow, i1, 1, "")
		catchUp(t, d, "All")
		sameIDs(t, "handled", h.ids(), []tarodomain.UUID{i2, i1})
		if s := r.sub(t, "All"); s.LastSeen != i1 {
			t.Errorf("lastSeen %v, want the lower ID I1 %v", s.LastSeen, i1)
		}
		if res := catchUp(t, d, "All"); res.Processed != 0 {
			t.Errorf("third pass handled %d events", res.Processed)
		}
		ok, err := r.subs.IsCaughtUp(context.Background(), "All")
		must(t, err)
		if !ok {
			t.Error("not caught up after the third pass")
		}
	}
	t.Run("catch-up.reads-by-position", positionOrder)
	t.Run("replay.p4-commit-out-of-id-order", positionOrder)

	t.Run("a category stream", func(t *testing.T) {
		r := newCatchUpRig(t)
		a := r.ticks(t, "Account", 2)
		r.ticks(t, "Ledger", 2)
		b := r.ticks(t, "Account", 1)
		d := r.dispatcher(t)
		h := &recorder{name: "Accounts"}
		must(t, d.Register(h, "Account"))
		catchUp(t, d, "Accounts")
		sameIDs(t, "handled", h.ids(), append(a, b...))
	})

	t.Run("catch-up.retryable-stops", func(t *testing.T) {
		r := newCatchUpRig(t)
		ids := r.ticks(t, "Account", 3)
		d := r.dispatcher(t)
		h := &recorder{name: "All", fail: failOn(ids[1], errReadModelDown)}
		must(t, d.Register(h, ""))
		res := catchUp(t, d, "All")
		if res.Processed != 1 || !res.Failed || res.FailedEventID != ids[1] || !res.HasMore ||
			!errors.Is(res.Err, tarodomain.ErrCode("READ_MODEL_DOWN")) {
			t.Errorf("first pass %+v, want a stop at the second event", res)
		}
		if s := r.sub(t, "All"); s.LastSeen != ids[0] || s.FailedEventID != ids[1] || s.FailedAttempts != 1 {
			t.Errorf("subscription %+v, want the cursor at the first event and one attempt", s)
		}
		// The next run resumes at the failed event.
		h.fail = nil
		if res := catchUp(t, d, "All"); res.Processed != 2 || res.Failed {
			t.Errorf("second pass %+v", res)
		}
		sameIDs(t, "handled", h.ids(), ids)
		if s := r.sub(t, "All"); s.LastSeen != ids[2] || s.FailedAttempts != 0 {
			t.Errorf("subscription %+v, want the cursor at the end and no failure", s)
		}
		if n := len(r.deadLetters(t, "All")); n != 0 {
			t.Errorf("%d dead letters, want none", n)
		}
	})

	t.Run("catch-up.non-retryable-skips", func(t *testing.T) {
		r := newCatchUpRig(t)
		ids := r.ticks(t, "Account", 3)
		d := r.dispatcher(t)
		h := &recorder{name: "All", fail: failOn(ids[1], tarodomain.NewDomainError("BAD_TICK", "bad tick"))}
		must(t, d.Register(h, ""))
		if res := catchUp(t, d, "All"); res != (tarodomain.CatchUpResult{Processed: 2, DeadLettered: 1}) {
			t.Errorf("pass %+v, want 2 handled and 1 dead-lettered", res)
		}
		sameIDs(t, "handled", h.ids(), []tarodomain.UUID{ids[0], ids[2]})
		if s := r.sub(t, "All"); s.LastSeen != ids[2] {
			t.Errorf("cursor %v, want past the failed event", s.LastSeen)
		}
		dl := r.deadLetters(t, "All")
		if len(dl) != 1 || dl[0].EventID != ids[1] || dl[0].ErrorCode != "BAD_TICK" || dl[0].Attempts != 1 ||
			dl[0].EventType != "Tick" || string(dl[0].EventData) != `{"n":2}` {
			t.Errorf("dead letters %+v", dl)
		}
	})

	t.Run("MaxAttempts dead-letters a retryable failure", func(t *testing.T) {
		r := newCatchUpRig(t)
		ids := r.ticks(t, "Account", 2)
		d := r.dispatcher(t, tarodomain.CatchUpMaxAttempts(3))
		h := &recorder{name: "All", fail: failOn(ids[0], errReadModelDown)}
		must(t, d.Register(h, ""))
		for run := 1; run <= 2; run++ {
			if res := catchUp(t, d, "All"); !res.Failed || res.DeadLettered != 0 {
				t.Errorf("run %d: %+v, want a stop", run, res)
			}
		}
		if res := catchUp(t, d, "All"); res != (tarodomain.CatchUpResult{Processed: 1, DeadLettered: 1}) {
			t.Errorf("run 3: %+v, want the event dead-lettered and the next one handled", res)
		}
		dl := r.deadLetters(t, "All")
		if len(dl) != 1 || dl[0].EventID != ids[0] || dl[0].Attempts != 3 || dl[0].ErrorCode != "READ_MODEL_DOWN" {
			t.Errorf("dead letters %+v", dl)
		}
		sameIDs(t, "handled", h.ids(), ids[1:])
	})

	t.Run("an unreadable event is dead-lettered", func(t *testing.T) {
		r := newCatchUpRig(t)
		stream := tarodomain.StreamForAggregate("Account", tarodomain.NewAggregateID())
		first := r.appendRaw(t, stream, tarodomain.UUID{}, 1, "")
		// SERIALIZATION_ERROR is retryable by its category, yet no run would
		// ever read this event.
		bad := r.appendRaw(t, stream, tarodomain.UUID{}, 0, `{"n":"two"}`)
		last := r.appendRaw(t, stream, tarodomain.UUID{}, 3, "")
		d := r.dispatcher(t)
		h := &recorder{name: "All"}
		must(t, d.Register(h, ""))
		if res := catchUp(t, d, "All"); res != (tarodomain.CatchUpResult{Processed: 2, DeadLettered: 1}) {
			t.Errorf("pass %+v", res)
		}
		sameIDs(t, "handled", h.ids(), []tarodomain.UUID{first, last})
		dl := r.deadLetters(t, "All")
		if len(dl) != 1 || dl[0].EventID != bad || dl[0].ErrorCode != string(tarodomain.CodeSerializationError) {
			t.Errorf("dead letters %+v", dl)
		}
	})

	t.Run("a failed dead-letter write leaves the cursor", func(t *testing.T) {
		r := newCatchUpRig(t)
		ids := r.ticks(t, "Account", 3)
		d, err := tarodomain.NewCronDispatcher(r.subs, r.registry, failingDeadLetters{r.dead})
		must(t, err)
		h := &recorder{name: "All", fail: failOn(ids[1], tarodomain.NewDomainError("BAD_TICK", "bad tick"))}
		must(t, d.Register(h, ""))
		res, err := d.CatchUp(context.Background(), "All")
		if !hasCode(err, "DEAD_LETTERS_DOWN") || res.Processed != 1 {
			t.Errorf("pass %+v, %v; want the dead-letter store's error after one event", res, err)
		}
		if s := r.sub(t, "All"); s.LastSeen != ids[0] {
			t.Errorf("cursor %v, want it still at the first event", s.LastSeen)
		}
	})

	t.Run("units of work", func(t *testing.T) {
		for _, withUnits := range []bool{true, false} {
			t.Run(fmt.Sprintf("units=%v", withUnits), func(t *testing.T) {
				r := newCatchUpRig(t)
				ids := r.ticks(t, "Account", 2)
				var opts []tarodomain.CronOption
				if withUnits {
					opts = append(opts, tarodomain.CatchUpUnitsOfWork(r.provider.CreateUnitOfWork))
				}
				d := r.dispatcher(t, opts...)
				// The handler writes a mark, then fails on the second event.
				h := &recorder{name: "All", fail: func(ctx context.Context, e tarodomain.DomainEvent) error {
					if err := r.processed.MarkProcessed(ctx, "All", "All", e.Envelope().ID); err != nil {
						return err
					}
					if e.Envelope().ID == ids[1] {
						return errReadModelDown
					}
					return nil
				}}
				must(t, d.Register(h, ""))
				if res := catchUp(t, d, "All"); res.Processed != 1 || !res.Failed {
					t.Fatalf("pass %+v", res)
				}
				ctx := context.Background()
				kept, err := r.processed.Exists(ctx, "All", "All", ids[0])
				must(t, err)
				leaked, err := r.processed.Exists(ctx, "All", "All", ids[1])
				must(t, err)
				if !kept {
					t.Error("the handled event's write was lost")
				}
				if leaked != !withUnits {
					t.Errorf("the failed event's write is stored: %v; want it rolled back only with units", leaked)
				}
			})
		}
	})

	t.Run("catch-up.advance-forward-only", func(t *testing.T) {
		r := newCatchUpRig(t)
		ids := r.ticks(t, "Account", 3)
		ctx := context.Background()
		must(t, r.subs.Register("All", ""))
		created, err := r.subs.EnsureAllSubscriptions(ctx)
		must(t, err)
		sameStrings(t, created, []string{"All"})
		must(t, r.subs.Advance(ctx, "All", ids[2]))
		must(t, r.subs.Advance(ctx, "All", ids[0]))
		must(t, r.subs.Advance(ctx, "All", ids[2]))
		if s := r.sub(t, "All"); s.LastSeen != ids[2] {
			t.Errorf("cursor %v, want it kept at the third event %v", s.LastSeen, ids[2])
		}
		if !hasCode(r.subs.Advance(ctx, "Missing", ids[0]), tarodomain.CodeEventStoreError) {
			t.Error("advancing a missing subscription is not EVENT_STORE_ERROR")
		}
	})

	t.Run("lag report", func(t *testing.T) {
		r := newCatchUpRig(t)
		ctx := context.Background()
		ids := r.ticks(t, "Account", 3)
		r.ticks(t, "Ledger", 1)
		must(t, r.subs.Register("All", ""))
		must(t, r.subs.Register("Accounts", "Account"))
		must(t, r.subs.Register("Ledgers", "Ledger"))
		_, err := r.events.Subscribe(ctx, "All", tarodomain.StreamAll)
		must(t, err)
		_, err = r.events.Subscribe(ctx, "Accounts", "Account")
		must(t, err)
		must(t, r.subs.Advance(ctx, "Accounts", ids[2]))
		report, err := r.subs.GetLagReport(ctx, 2)
		must(t, err)
		want := []tarodomain.SubscriptionLag{
			{Name: "Accounts", StreamID: "Account", Stored: true, LastSeen: ids[2]},
			{Name: "All", StreamID: tarodomain.StreamAll, Stored: true, Behind: 2, AtLeast: true},
			{Name: "Ledgers", StreamID: "Ledger", Behind: 1},
		}
		if !slices.Equal(report.Subscriptions, want) || report.CaughtUp() {
			t.Errorf("report %+v\nwant %+v", report.Subscriptions, want)
		}
		all, err := r.subs.GetLagReport(ctx, 0)
		must(t, err)
		if all.Subscriptions[1].Behind != 4 || all.Subscriptions[1].AtLeast {
			t.Errorf("without a limit: %+v, want all 4 events counted", all.Subscriptions[1])
		}
		caughtUp, err := r.subs.AreAllCaughtUp(ctx)
		must(t, err)
		if caughtUp {
			t.Error("AreAllCaughtUp with events behind")
		}
	})

	t.Run("reset", func(t *testing.T) {
		r := newCatchUpRig(t)
		ctx := context.Background()
		ids := r.ticks(t, "Account", 2)
		d := r.dispatcher(t)
		h := &recorder{name: "All"}
		must(t, d.Register(h, ""))
		catchUp(t, d, "All")
		must(t, r.subs.ResetAll(ctx))
		if s := r.sub(t, "All"); !s.LastSeen.IsZero() {
			t.Errorf("cursor %v after a reset", s.LastSeen)
		}
		catchUp(t, d, "All")
		sameIDs(t, "handled", h.ids(), append(slices.Clone(ids), ids...))
	})

	t.Run("cancellation", func(t *testing.T) {
		r := newCatchUpRig(t)
		ids := r.ticks(t, "Account", 3)
		d := r.dispatcher(t, tarodomain.CatchUpMaxAttempts(1))
		ctx, cancel := context.WithCancel(context.Background())
		h := &recorder{name: "All", fail: func(ctx context.Context, e tarodomain.DomainEvent) error {
			if e.Envelope().ID == ids[1] {
				cancel()
				return ctx.Err()
			}
			return nil
		}}
		must(t, d.Register(h, ""))
		res, err := d.CatchUp(ctx, "All")
		if !errors.Is(err, context.Canceled) || res.Processed != 1 || res.Failed {
			t.Errorf("pass %+v, %v; want context.Canceled after one event", res, err)
		}
		if s := r.sub(t, "All"); s.LastSeen != ids[0] || s.FailedAttempts != 0 {
			t.Errorf("subscription %+v, want the cursor at the first event and no attempt counted", s)
		}
		if n := len(r.deadLetters(t, "All")); n != 0 {
			t.Errorf("%d dead letters, want none", n)
		}
		if _, err := d.CatchUp(ctx, "All"); !errors.Is(err, context.Canceled) {
			t.Errorf("a pass on a cancelled ctx: %v", err)
		}
		if _, err := d.RunAll(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("RunAll on a cancelled ctx: %v", err)
		}
	})

	t.Run("RunAll", func(t *testing.T) {
		r := newCatchUpRig(t)
		accounts := r.ticks(t, "Account", 2)
		ledgers := r.ticks(t, "Ledger", 1)
		d := r.dispatcher(t)
		ha, hl := &recorder{name: "Accounts"}, &recorder{name: "Ledgers"}
		must(t, d.Register(hl, "Ledger"))
		must(t, d.Register(ha, "Account"))
		sameStrings(t, d.Subscriptions(), []string{"Accounts", "Ledgers"})
		results, err := d.RunAll(context.Background())
		must(t, err)
		if results["Accounts"].Processed != 2 || results["Ledgers"].Processed != 1 {
			t.Errorf("results %+v", results)
		}
		sameIDs(t, "accounts", ha.ids(), accounts)
		sameIDs(t, "ledgers", hl.ids(), ledgers)
		caughtUp, err := r.subs.AreAllCaughtUp(context.Background())
		must(t, err)
		if !caughtUp {
			t.Error("not all caught up after RunAll")
		}
	})

	t.Run("configuration errors", func(t *testing.T) {
		r := newCatchUpRig(t)
		ctx := context.Background()
		d := r.dispatcher(t)
		must(t, d.Register(&recorder{name: "All"}, ""))
		for what, err := range map[string]error{
			"a second handler of a name":    d.Register(&recorder{name: "All"}, ""),
			"a name on another stream":      r.subs.Register("All", "Account"),
			"a subscription without a name": r.subs.Register("", ""),
			"a nil handler":                 d.Register(nil, ""),
		} {
			if !hasCode(err, tarodomain.CodeInvalidConfiguration) {
				t.Errorf("%s: %v, want INVALID_CONFIGURATION", what, err)
			}
		}
		if _, err := d.CatchUp(ctx, "Nobody"); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
			t.Errorf("an unregistered subscription: %v", err)
		}
		// A stored cursor on another stream than the registered one.
		_, err := r.events.Subscribe(ctx, "Accounts", "Ledger")
		must(t, err)
		must(t, d.Register(&recorder{name: "Accounts"}, "Account"))
		if _, err := r.subs.EnsureAllSubscriptions(ctx); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
			t.Errorf("EnsureAllSubscriptions over a stored cursor on another stream: %v", err)
		}
		if _, err := d.CatchUp(ctx, "Accounts"); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
			t.Errorf("CatchUp over a stored cursor on another stream: %v", err)
		}
		if _, err := tarodomain.NewCronDispatcher(r.subs, r.registry, nil); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
			t.Errorf("a nil dead-letter store: %v", err)
		}
	})
}

func sameStrings(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

// failingDeadLetters is a dead-letter store whose writes fail.
type failingDeadLetters struct{ tarodomain.DeadLetterStore }

func (failingDeadLetters) Write(context.Context, tarodomain.DeadLetterInput) (int64, error) {
	return 0, tarodomain.NewInfrastructureError("DEAD_LETTERS_DOWN", "the dead-letter store is down")
}
