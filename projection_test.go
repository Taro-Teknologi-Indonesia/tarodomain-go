package tarodomain

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// fakeProcessed is a ProcessedEventStore in a map.
type fakeProcessed struct {
	mu    sync.Mutex
	marks map[string]bool
}

func newFakeProcessed() *fakeProcessed { return &fakeProcessed{marks: map[string]bool{}} }

func markKey(name, instance string, id UUID) string { return name + "|" + instance + "|" + id.String() }

func (f *fakeProcessed) Exists(_ context.Context, name, instance string, id UUID) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.marks[markKey(name, instance, id)], nil
}

func (f *fakeProcessed) MarkProcessed(_ context.Context, name, instance string, id UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marks[markKey(name, instance, id)] = true
	return nil
}

func (f *fakeProcessed) Count(context.Context, string, string) (int, error)           { return 0, nil }
func (f *fakeProcessed) DeleteByHandler(context.Context, string, string) (int, error) { return 0, nil }
func (f *fakeProcessed) DeleteOld(context.Context, time.Time) (int, error)            { return 0, nil }

func (f *fakeProcessed) marked(name, instance string, id UUID) bool {
	ok, _ := f.Exists(context.Background(), name, instance, id)
	return ok
}

// balances is a projection of deposits and withdrawals.
type balances struct {
	total  int64
	calls  int
	fail   error
	routes func(*ProjectionRoutes)
}

func (b *balances) Name() string { return "balances" }

func (b *balances) Routes(r *ProjectionRoutes) {
	if b.routes != nil {
		b.routes(r)
		return
	}
	On(r, b.onDeposited)
}

func (b *balances) onDeposited(_ context.Context, e Recorded[moneyDeposited]) error {
	b.calls++
	if b.fail != nil {
		return b.fail
	}
	b.total += e.Event.Amount
	return nil
}

// instancedBalances marks per event amount parity.
type instancedBalances struct{ balances }

func (b *instancedBalances) InstanceID(e DomainEvent) string {
	if d, ok := EventAs[moneyDeposited](e); ok && d.Event.Amount%2 == 0 {
		return "even"
	}
	return "odd"
}

func newBalancesHandler(t *testing.T, p Projection, store ProcessedEventStore, opts ...ProjectionOption) *ProjectionHandler {
	t.Helper()
	h, err := NewProjectionHandler(p, store, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestProjectionRedeliveredEventSkipped(t *testing.T) {
	ctx := context.Background()
	store := newFakeProcessed()
	p := &balances{}
	h := newBalancesHandler(t, p, store)
	e := newEvent(t, ctx, moneyDeposited{5})
	for range 3 {
		if err := h.Handle(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if p.calls != 1 || p.total != 5 {
		t.Errorf("calls %d, total %d", p.calls, p.total)
	}
	if !store.marked("balances", "balances", e.Envelope().ID) {
		t.Error("event not marked under the projection's name")
	}
	if h.Name() != "balances" || h.Projection() != p {
		t.Errorf("name %q", h.Name())
	}
}

func TestProjectionUnknownEventMarkedAndReported(t *testing.T) {
	ctx := context.Background()
	store := newFakeProcessed()
	var reported []string
	h := newBalancesHandler(t, &balances{}, store, OnUnhandled(func(_ context.Context, projection string, e DomainEvent) {
		reported = append(reported, projection+":"+e.Name())
	}))
	e := newEvent(t, ctx, moneyWithdrawn{3})
	if err := h.Handle(ctx, e); err != nil {
		t.Fatal(err)
	}
	if err := h.Handle(ctx, e); err != nil { // redelivered: skipped, not reported again
		t.Fatal(err)
	}
	if !slices.Equal(reported, []string{"balances:MoneyWithdrawn"}) {
		t.Errorf("reported %v", reported)
	}
	if !store.marked("balances", "balances", e.Envelope().ID) {
		t.Error("unknown event not marked")
	}

	// A nil hook ignores it, and the event is still marked.
	h = newBalancesHandler(t, &balances{}, store, OnUnhandled(nil))
	e = newEvent(t, ctx, moneyWithdrawn{4})
	if err := h.Handle(ctx, e); err != nil || !store.marked("balances", "balances", e.Envelope().ID) {
		t.Errorf("nil hook: %v", err)
	}
}

func TestProjectionFailedEventNotMarked(t *testing.T) {
	ctx := context.Background()
	store := newFakeProcessed()
	boom := errors.New("read model down")
	p := &balances{fail: boom}
	h := newBalancesHandler(t, p, store)
	e := newEvent(t, ctx, moneyDeposited{7})
	if err := h.Handle(ctx, e); !errors.Is(err, boom) {
		t.Fatalf("got %v", err)
	}
	if store.marked("balances", "balances", e.Envelope().ID) {
		t.Fatal("failed event was marked")
	}
	p.fail = nil
	if err := h.Handle(ctx, e); err != nil {
		t.Fatal(err)
	}
	if p.calls != 2 || p.total != 7 || !store.marked("balances", "balances", e.Envelope().ID) {
		t.Errorf("calls %d, total %d", p.calls, p.total)
	}
}

func TestProjectionInstanceID(t *testing.T) {
	ctx := context.Background()
	store := newFakeProcessed()
	h := newBalancesHandler(t, &instancedBalances{}, store)
	odd, even := newEvent(t, ctx, moneyDeposited{1}), newEvent(t, ctx, moneyDeposited{2})
	for _, e := range []DomainEvent{odd, even} {
		if err := h.Handle(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if !store.marked("balances", "odd", odd.Envelope().ID) || !store.marked("balances", "even", even.Envelope().ID) {
		t.Error("marks not stored per instance")
	}
}

// otherDeposited claims MoneyDeposited's name from another Go type.
type otherDeposited struct{}

func (otherDeposited) EventName() string { return "MoneyDeposited" }

type pointerEvent struct{}

func (*pointerEvent) EventName() string { return "Pointer" }

type namelessEvent struct{}

func (namelessEvent) EventName() string { return "" }

func TestProjectionInvalidRoutes(t *testing.T) {
	ok := func(context.Context, Recorded[moneyDeposited]) error { return nil }
	cases := map[string]func(*ProjectionRoutes){
		"duplicate": func(r *ProjectionRoutes) { On(r, ok); On(r, ok) },
		"duplicate name from another type": func(r *ProjectionRoutes) {
			On(r, ok)
			On(r, func(context.Context, Recorded[otherDeposited]) error { return nil })
		},
		"pointer":   func(r *ProjectionRoutes) { On(r, func(context.Context, Recorded[*pointerEvent]) error { return nil }) },
		"interface": func(r *ProjectionRoutes) { On(r, func(context.Context, Recorded[Event]) error { return nil }) },
		"nameless":  func(r *ProjectionRoutes) { On(r, func(context.Context, Recorded[namelessEvent]) error { return nil }) },
		"nil":       func(r *ProjectionRoutes) { On[moneyDeposited](r, nil) },
	}
	for name, routes := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := NewProjectionHandler(&balances{routes: routes}, newFakeProcessed())
			var fe *Error
			if !errors.As(err, &fe) || fe.Code != CodeInvalidConfiguration || fe.Context["projection"] != "balances" {
				t.Errorf("got %v", err)
			}
		})
	}

	if _, err := NewProjectionHandler(&balances{}, nil); !errors.Is(err, ErrCode(CodeInvalidConfiguration)) {
		t.Errorf("nil store: %v", err)
	}
	if _, err := NewProjectionHandler(nil, newFakeProcessed()); !errors.Is(err, ErrCode(CodeInvalidConfiguration)) {
		t.Errorf("nil projection: %v", err)
	}
}

func TestProjectionRouteTypeMismatch(t *testing.T) {
	ctx := context.Background()
	store := newFakeProcessed()
	h := newBalancesHandler(t, &balances{}, store)
	e := newEvent(t, ctx, otherDeposited{}) // same name, other Go type
	if err := h.Handle(ctx, e); !errors.Is(err, ErrCode(CodeInvalidConfiguration)) {
		t.Fatalf("got %v", err)
	}
	if store.marked("balances", "balances", e.Envelope().ID) {
		t.Error("mismatched event was marked")
	}
}

func TestProjectionHandledEvents(t *testing.T) {
	p := &balances{routes: func(r *ProjectionRoutes) {
		On(r, func(context.Context, Recorded[moneyWithdrawn]) error { return nil })
		On(r, func(context.Context, Recorded[moneyDeposited]) error { return nil })
	}}
	h := newBalancesHandler(t, p, newFakeProcessed())
	if got := h.HandledEvents(); !slices.Equal(got, []string{"MoneyDeposited", "MoneyWithdrawn"}) {
		t.Errorf("got %v", got)
	}
}

func TestShardForReferenceVectors(t *testing.T) {
	// FNV-1a 32-bit reference values.
	for key, hash := range map[string]uint32{"": 0x811c9dc5, "a": 0xe40c292c, "foobar": 0xbf9cf968} {
		for _, n := range []int{1, 3, 7, 16} {
			if got, want := ShardFor(key, n), int(hash%uint32(n)); got != want {
				t.Errorf("ShardFor(%q, %d) = %d, want %d", key, n, got, want)
			}
		}
	}
}

func TestShardProjectionEachEventHandledByItsShard(t *testing.T) {
	ctx := context.Background()
	store := newFakeProcessed()
	p := &balances{}
	const shards = 4
	key := func(e DomainEvent) string {
		d, _ := EventAs[moneyDeposited](e)
		return fmt.Sprint(d.Event.Amount)
	}
	handlers, err := NewShardProjection(p, store, shards, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(handlers) != shards {
		t.Fatalf("%d handlers", len(handlers))
	}
	for i, h := range handlers {
		if want := fmt.Sprintf("balances-shard-%d", i); h.Name() != want {
			t.Errorf("handler %d named %q", i, h.Name())
		}
	}

	var want int64
	for amount := int64(1); amount <= 40; amount++ {
		e := newEvent(t, ctx, moneyDeposited{amount})
		want += amount
		for _, h := range handlers {
			if err := h.Handle(ctx, e); err != nil {
				t.Fatal(err)
			}
		}
		shard := ShardFor(fmt.Sprint(amount), shards)
		for i := range shards {
			got := store.marked("balances", ShardName("balances", i), e.Envelope().ID)
			if got != (i == shard) {
				t.Errorf("amount %d: shard %d marked %v, its shard is %d", amount, i, got, shard)
			}
		}
	}
	if p.calls != 40 || p.total != want {
		t.Errorf("calls %d, total %d, want 40 and %d", p.calls, p.total, want)
	}
}

func TestShardProjectionRejected(t *testing.T) {
	key := func(DomainEvent) string { return "" }
	for name, build := range map[string]func() error{
		"zero shards": func() error { _, err := NewShardProjection(&balances{}, newFakeProcessed(), 0, key); return err },
		"negative":    func() error { _, err := NewShardProjection(&balances{}, newFakeProcessed(), -1, key); return err },
		"nil key":     func() error { _, err := NewShardProjection(&balances{}, newFakeProcessed(), 2, nil); return err },
		"bad routes": func() error {
			_, err := NewShardProjection(&balances{routes: func(r *ProjectionRoutes) {
				On[moneyDeposited](r, nil)
			}}, newFakeProcessed(), 2, key)
			return err
		},
	} {
		if err := build(); !errors.Is(err, ErrCode(CodeInvalidConfiguration)) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
