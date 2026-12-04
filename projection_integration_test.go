package tarodomain_test

import (
	"context"
	"sync"
	"testing"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
)

// Projections on the bank: the eventual pipeline's events, delivered to a
// ProjectionHandler whose marks are in the local provider's database.

// balanceView is a read model of account balances.
type balanceView struct {
	mu       sync.Mutex
	balances map[tarodomain.AggregateID]int64
	// fail, when set, makes the route of that event fail.
	fail string
}

func newBalanceView() *balanceView {
	return &balanceView{balances: map[tarodomain.AggregateID]int64{}}
}

func (v *balanceView) Name() string { return "Balances" }

func (v *balanceView) Routes(r *tarodomain.ProjectionRoutes) {
	tarodomain.On(r, func(_ context.Context, e tarodomain.Recorded[moneyDeposited]) error {
		return v.add("MoneyDeposited", e.Event.AccountID, e.Event.Amount)
	})
	tarodomain.On(r, func(_ context.Context, e tarodomain.Recorded[moneyWithdrawn]) error {
		return v.add("MoneyWithdrawn", e.Event.AccountID, -e.Event.Amount)
	})
}

func (v *balanceView) add(event string, id tarodomain.AggregateID, amount int64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.fail == event {
		return tarodomain.NewInfrastructureError("READ_MODEL_DOWN", "the read model is down")
	}
	v.balances[id] += amount
	return nil
}

func (v *balanceView) balance(id tarodomain.AggregateID) int64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.balances[id]
}

// accountOf is the shard key: the account an event concerns.
func accountOf(e tarodomain.DomainEvent) string {
	switch p := e.Payload().(type) {
	case accountOpened:
		return p.AccountID.String()
	case moneyDeposited:
		return p.AccountID.String()
	case moneyWithdrawn:
		return p.AccountID.String()
	}
	return ""
}

// published returns what the eventual bus has sent.
func (b *bank) published() []tarodomain.DomainEvent {
	b.eventualBus.mu.Lock()
	defer b.eventualBus.mu.Unlock()
	return append([]tarodomain.DomainEvent(nil), b.eventualBus.published...)
}

// eventualAccount opens an account and deposits into it through the
// eventual pipeline.
func (b *bank) eventualAccount(t *testing.T, ctx context.Context, deposits ...int64) tarodomain.AggregateID {
	t.Helper()
	id := tarodomain.NewAggregateID()
	_, err := b.eventual.Dispatch(ctx, command(ctx, openAccount{AccountID: id}))
	must(t, err)
	for _, amount := range deposits {
		_, err := b.eventual.Dispatch(ctx, command(ctx, depositMoney{AccountID: id, Amount: amount}))
		must(t, err)
	}
	return id
}

func TestProjectionOnTheBank(t *testing.T) {
	t.Run("a redelivered event is skipped", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := b.eventualAccount(t, ctx, 30, 20)
		view := newBalanceView()
		h, err := tarodomain.NewProjectionHandler(view, b.projected)
		must(t, err)
		for range 2 {
			for _, e := range b.published() {
				must(t, h.Handle(ctx, e))
			}
		}
		if got := view.balance(id); got != 50 {
			t.Errorf("balance %d, want 50", got)
		}
		if n, _ := b.projected.Count(ctx, "Balances", "Balances"); n != 3 {
			t.Errorf("%d marks, want one per event", n)
		}
	})

	t.Run("an unknown event is marked and reported", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		b.eventualAccount(t, ctx)
		var unhandled []string
		h, err := tarodomain.NewProjectionHandler(newBalanceView(), b.projected,
			tarodomain.OnUnhandled(func(_ context.Context, projection string, e tarodomain.DomainEvent) {
				unhandled = append(unhandled, projection+"/"+e.Name())
			}))
		must(t, err)
		opened := b.published()[0]
		must(t, h.Handle(ctx, opened))
		must(t, h.Handle(ctx, opened))
		if len(unhandled) != 1 || unhandled[0] != "Balances/AccountOpened" {
			t.Errorf("reported %v, want the opening once", unhandled)
		}
		if ok, _ := b.projected.Exists(ctx, "Balances", "Balances", opened.Envelope().ID); !ok {
			t.Error("the unknown event isn't marked")
		}
	})

	t.Run("a failing handler is not marked", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := b.eventualAccount(t, ctx, 30)
		view := newBalanceView()
		h, err := tarodomain.NewProjectionHandler(view, b.projected)
		must(t, err)
		deposit := b.published()[1]
		view.fail = "MoneyDeposited"
		if err := h.Handle(ctx, deposit); !hasCode(err, "READ_MODEL_DOWN") {
			t.Fatalf("err %v, want the route's", err)
		}
		if ok, _ := b.projected.Exists(ctx, "Balances", "Balances", deposit.Envelope().ID); ok {
			t.Error("a failed event is marked")
		}
		view.fail = ""
		must(t, h.Handle(ctx, deposit))
		must(t, h.Handle(ctx, deposit))
		if got := view.balance(id); got != 30 {
			t.Errorf("balance %d, want 30", got)
		}
	})

	t.Run("shards split deterministically", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		const shards = 3
		var accounts []tarodomain.AggregateID
		for i := range 12 {
			accounts = append(accounts, b.eventualAccount(t, ctx, int64(i+1)))
		}
		view := newBalanceView()
		handlers, err := tarodomain.NewShardProjection(view, b.projected, shards, accountOf)
		must(t, err)
		events := b.published()
		// Every handler sees every event, twice.
		for range 2 {
			for _, e := range events {
				for _, h := range handlers {
					must(t, h.Handle(ctx, e))
				}
			}
		}
		used := map[int]bool{}
		for _, e := range events {
			want := tarodomain.ShardFor(accountOf(e), shards)
			used[want] = true
			for i := range shards {
				ok, err := b.projected.Exists(ctx, "Balances", tarodomain.ShardName("Balances", i), e.Envelope().ID)
				must(t, err)
				if ok != (i == want) {
					t.Errorf("event %s marked by shard %d: %v, want only shard %d", e.Envelope().ID, i, ok, want)
				}
			}
		}
		if len(used) < 2 {
			t.Errorf("12 accounts all fell in shards %v", used)
		}
		for i, id := range accounts {
			if got := view.balance(id); got != int64(i+1) {
				t.Errorf("account %d has %d, want %d", i, got, i+1)
			}
		}
	})
}
