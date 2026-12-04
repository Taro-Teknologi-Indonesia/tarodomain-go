package tarodomain_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
)

// The BackpressureController (§18.4) over the catch-up rig: a ManualClock in
// the ctx, which handlers move on, and a RecordingSleeper for the throttle.

type backpressureRig struct {
	*catchUpRig
	clock   *tarodomain.ManualClock
	sleeper *tarodomain.RecordingSleeper
	ctx     context.Context
}

func newBackpressureRig(t *testing.T) *backpressureRig {
	t.Helper()
	clock := tarodomain.NewManualClock(time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC))
	return &backpressureRig{catchUpRig: newCatchUpRig(t), clock: clock,
		sleeper: &tarodomain.RecordingSleeper{}, ctx: tarodomain.WithClock(context.Background(), clock)}
}

// controller makes a dispatcher of batch size 2 with the handlers registered
// on their streams, and a controller over it with the rig's sleeper.
func (r *backpressureRig) controller(t *testing.T, subs map[string]string, handlers []*recorder,
	opts ...tarodomain.BackpressureOption) *tarodomain.BackpressureController {
	t.Helper()
	d := r.dispatcher(t, tarodomain.CatchUpBatchSize(2))
	for _, h := range handlers {
		must(t, d.Register(h, subs[h.name]))
	}
	c, err := tarodomain.NewBackpressureController(d,
		append([]tarodomain.BackpressureOption{tarodomain.BackpressureSleeper(r.sleeper)}, opts...)...)
	must(t, err)
	return c
}

// batches records the subscription of each progress report.
type batches struct {
	reports []tarodomain.BackpressureProgress
}

func (b *batches) hook(_ context.Context, p tarodomain.BackpressureProgress) {
	b.reports = append(b.reports, p)
}

func (b *batches) order() []string {
	names := make([]string, len(b.reports))
	for i, p := range b.reports {
		names[i] = p.Subscription
	}
	return names
}

func line(t *testing.T, res tarodomain.BackpressureResult, name string) tarodomain.SubscriptionRun {
	t.Helper()
	for _, l := range res.Subscriptions {
		if l.Name == name {
			return l
		}
	}
	t.Fatalf("no line for %s in %+v", name, res.Subscriptions)
	return tarodomain.SubscriptionRun{}
}

func TestBackpressure(t *testing.T) {
	t.Run("round-robin until every subscription is caught up", func(t *testing.T) {
		r := newBackpressureRig(t)
		accounts := r.ticks(t, "Account", 5)
		ledger := r.ticks(t, "Ledger", 3)
		a, l := &recorder{name: "Accounts"}, &recorder{name: "Ledger"}
		var b batches
		c := r.controller(t, map[string]string{"Accounts": "Account", "Ledger": "Ledger"},
			[]*recorder{l, a}, tarodomain.OnBackpressureProgress(b.hook))
		res, err := c.Run(r.ctx)
		must(t, err)
		// Batches of 2: Accounts takes three, Ledger two.
		sameStrings(t, b.order(), []string{"Accounts", "Ledger", "Accounts", "Ledger", "Accounts"})
		if res.Reason != tarodomain.StopCompleted || res.Events != 8 || res.Processed != 8 || !res.CaughtUp() {
			t.Errorf("result %+v, want completed after 8 events", res)
		}
		if got := line(t, res, "Accounts"); got.Passes != 3 || got.Processed != 5 || got.HasMore {
			t.Errorf("Accounts %+v", got)
		}
		if got := line(t, res, "Ledger"); got.Passes != 2 || got.Processed != 3 || got.HasMore {
			t.Errorf("Ledger %+v", got)
		}
		sameIDs(t, "Accounts handled", a.ids(), accounts)
		sameIDs(t, "Ledger handled", l.ids(), ledger)
		sameStrings(t, []string{res.Subscriptions[0].Name, res.Subscriptions[1].Name}, []string{"Accounts", "Ledger"})
	})

	t.Run("the event budget stops the run", func(t *testing.T) {
		r := newBackpressureRig(t)
		ids := r.ticks(t, "Account", 9)
		h := &recorder{name: "All"}
		c := r.controller(t, map[string]string{"All": ""}, []*recorder{h}, tarodomain.BackpressureMaxEvents(3))
		res, err := c.Run(r.ctx)
		must(t, err)
		// Checked between batches: the second batch goes one past the budget.
		if res.Reason != tarodomain.StopEventBudget || res.Events != 4 || res.CaughtUp() {
			t.Errorf("result %+v, want an event-budget stop after 4 events", res)
		}
		if s := r.sub(t, "All"); s.LastSeen != ids[3] {
			t.Errorf("cursor at %v, want the fourth event", s.LastSeen)
		}
	})

	t.Run("the time budget stops the run", func(t *testing.T) {
		r := newBackpressureRig(t)
		r.ticks(t, "Account", 9)
		h := &recorder{name: "All", fail: func(context.Context, tarodomain.DomainEvent) error {
			r.clock.Advance(4 * time.Second)
			return nil
		}}
		c := r.controller(t, map[string]string{"All": ""}, []*recorder{h},
			tarodomain.BackpressureMaxDuration(10*time.Second))
		res, err := c.Run(r.ctx)
		must(t, err)
		// 8 s after the first batch, 16 s after the second.
		if res.Reason != tarodomain.StopTimeBudget || res.Events != 4 || res.Elapsed != 16*time.Second {
			t.Errorf("result %+v, want a time-budget stop after 4 events and 16 s", res)
		}
	})

	t.Run("the default budgets", func(t *testing.T) {
		r := newBackpressureRig(t)
		r.ticks(t, "Account", 3)
		h := &recorder{name: "All", fail: func(context.Context, tarodomain.DomainEvent) error {
			r.clock.Advance(13 * time.Second)
			return nil
		}}
		c := r.controller(t, map[string]string{"All": ""}, []*recorder{h})
		res, err := c.Run(r.ctx)
		must(t, err)
		if res.Reason != tarodomain.StopTimeBudget || res.Events != 2 {
			t.Errorf("result %+v, want the 25 s budget to stop after one batch", res)
		}
	})

	t.Run("the pass limit, and the next run resumes", func(t *testing.T) {
		r := newBackpressureRig(t)
		accounts := r.ticks(t, "Account", 5)
		r.ticks(t, "Ledger", 1)
		a, l := &recorder{name: "Accounts"}, &recorder{name: "Ledger"}
		subs := map[string]string{"Accounts": "Account", "Ledger": "Ledger"}
		c := r.controller(t, subs, []*recorder{a, l}, tarodomain.BackpressureMaxPasses(2))
		res, err := c.Run(r.ctx)
		must(t, err)
		if res.Reason != tarodomain.StopPassLimit || res.Events != 5 || res.CaughtUp() {
			t.Errorf("first run %+v, want a pass-limit stop after 5 events", res)
		}
		if got := line(t, res, "Accounts"); got.Passes != 2 || !got.HasMore {
			t.Errorf("Accounts %+v, want two passes and more", got)
		}
		if got := line(t, res, "Ledger"); got.Passes != 1 || got.HasMore {
			t.Errorf("Ledger %+v, want caught up in one pass", got)
		}
		res, err = c.Run(r.ctx)
		must(t, err)
		if res.Reason != tarodomain.StopCompleted || res.Events != 1 || !res.CaughtUp() {
			t.Errorf("second run %+v, want the last event and completed", res)
		}
		sameIDs(t, "Accounts handled", a.ids(), accounts)
	})

	t.Run("the throttle waits after a batch that leaves more", func(t *testing.T) {
		r := newBackpressureRig(t)
		r.ticks(t, "Account", 5)
		h := &recorder{name: "All"}
		c := r.controller(t, map[string]string{"All": ""}, []*recorder{h},
			tarodomain.BackpressureThrottle(50*time.Millisecond))
		_, err := c.Run(r.ctx)
		must(t, err)
		// Batches of 2, 2 and 1: the last leaves nothing.
		if got, want := r.sleeper.Delays(), []time.Duration{50 * time.Millisecond, 50 * time.Millisecond}; !slices.Equal(got, want) {
			t.Errorf("waits %v, want %v", got, want)
		}
	})

	t.Run("no throttle by default", func(t *testing.T) {
		r := newBackpressureRig(t)
		r.ticks(t, "Account", 5)
		c := r.controller(t, map[string]string{"All": ""}, []*recorder{{name: "All"}})
		_, err := c.Run(r.ctx)
		must(t, err)
		if d := r.sleeper.Delays(); len(d) != 0 {
			t.Errorf("waits %v, want none", d)
		}
	})

	t.Run("progress", func(t *testing.T) {
		r := newBackpressureRig(t)
		r.ticks(t, "Account", 5)
		r.ticks(t, "Ledger", 1)
		var b batches
		h := func(name string) *recorder {
			return &recorder{name: name, fail: func(context.Context, tarodomain.DomainEvent) error {
				r.clock.Advance(500 * time.Millisecond)
				return nil
			}}
		}
		c := r.controller(t, map[string]string{"Accounts": "Account", "Ledger": "Ledger"},
			[]*recorder{h("Accounts"), h("Ledger")},
			tarodomain.OnBackpressureProgress(b.hook), tarodomain.BackpressureCountRemaining(2))
		_, err := c.Run(r.ctx)
		must(t, err)
		type want struct {
			sub       string
			pass      int
			events    int
			elapsed   time.Duration
			rate      float64
			remaining int
			atLeast   bool
			active    []string
		}
		for i, w := range []want{
			{"Accounts", 1, 2, time.Second, 2, 2, true, []string{"Accounts", "Ledger"}},
			{"Ledger", 1, 3, 1500 * time.Millisecond, 2, 0, false, []string{"Accounts"}},
			{"Accounts", 2, 5, 2500 * time.Millisecond, 2, 1, false, []string{"Accounts"}},
			{"Accounts", 3, 6, 3 * time.Second, 2, 0, false, nil},
		} {
			if i >= len(b.reports) {
				t.Fatalf("%d reports, want 4", len(b.reports))
			}
			p := b.reports[i]
			if p.Subscription != w.sub || p.Pass != w.pass || p.Events != w.events || p.Elapsed != w.elapsed ||
				p.Rate != w.rate || p.Remaining != w.remaining || p.RemainingAtLeast != w.atLeast ||
				!slices.Equal(p.Active, w.active) {
				t.Errorf("report %d: %+v, want %+v", i+1, p, w)
			}
		}
		if len(b.reports) != 4 {
			t.Errorf("%d reports, want 4", len(b.reports))
		}
	})

	t.Run("a failing subscription leaves the rotation", func(t *testing.T) {
		r := newBackpressureRig(t)
		accounts := r.ticks(t, "Account", 3)
		r.ticks(t, "Ledger", 5)
		a := &recorder{name: "Accounts", fail: failOn(accounts[1], errReadModelDown)}
		l := &recorder{name: "Ledger"}
		var b batches
		c := r.controller(t, map[string]string{"Accounts": "Account", "Ledger": "Ledger"},
			[]*recorder{a, l}, tarodomain.OnBackpressureProgress(b.hook))
		res, err := c.Run(r.ctx)
		must(t, err)
		sameStrings(t, b.order(), []string{"Accounts", "Ledger", "Ledger", "Ledger"})
		if res.Reason != tarodomain.StopCompleted || res.Events != 6 || res.CaughtUp() {
			t.Errorf("result %+v, want completed with Accounts behind", res)
		}
		got := line(t, res, "Accounts")
		if !got.Failed || got.FailedEventID != accounts[1] || !got.HasMore || got.Passes != 1 ||
			!errors.Is(got.Err, tarodomain.ErrCode("READ_MODEL_DOWN")) {
			t.Errorf("Accounts %+v, want a stop at its second event", got)
		}
	})

	t.Run("a subscription whose pass errors leaves the rotation", func(t *testing.T) {
		r := newBackpressureRig(t)
		r.ticks(t, "Account", 1)
		r.ticks(t, "Ledger", 3)
		d, err := tarodomain.NewCronDispatcher(r.subs, r.registry, failingDeadLetters{}, tarodomain.CatchUpBatchSize(2))
		must(t, err)
		bad := tarodomain.NewDomainError("BAD_EVENT", "this event is wrong")
		must(t, d.Register(&recorder{name: "Accounts", fail: func(context.Context, tarodomain.DomainEvent) error { return bad }}, "Account"))
		l := &recorder{name: "Ledger"}
		must(t, d.Register(l, "Ledger"))
		c, err := tarodomain.NewBackpressureController(d)
		must(t, err)
		res, err := c.Run(r.ctx)
		if err == nil {
			t.Fatal("no error, want the failed dead-letter write")
		}
		if got := line(t, res, "Accounts"); got.Err == nil || got.Failed || !got.HasMore {
			t.Errorf("Accounts %+v, want its pass's error", got)
		}
		if got := line(t, res, "Ledger"); got.Processed != 3 || got.HasMore {
			t.Errorf("Ledger %+v, want caught up", got)
		}
		if res.Reason != tarodomain.StopCompleted {
			t.Errorf("reason %s, want completed", res.Reason)
		}
	})

	t.Run("cancellation ends the run", func(t *testing.T) {
		r := newBackpressureRig(t)
		r.ticks(t, "Account", 6)
		ctx, cancel := context.WithCancel(r.ctx)
		defer cancel()
		var b batches
		c := r.controller(t, map[string]string{"All": ""}, []*recorder{{name: "All"}},
			tarodomain.OnBackpressureProgress(func(ctx context.Context, p tarodomain.BackpressureProgress) {
				b.hook(ctx, p)
				cancel()
			}))
		res, err := c.Run(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error %v, want cancelled", err)
		}
		if res.Reason != tarodomain.StopCancelled || res.Events != 2 || len(b.reports) != 1 {
			t.Errorf("result %+v after %d batches, want a cancelled stop after one", res, len(b.reports))
		}
	})

	t.Run("no subscriptions", func(t *testing.T) {
		r := newBackpressureRig(t)
		c := r.controller(t, nil, nil)
		res, err := c.Run(r.ctx)
		must(t, err)
		if res.Reason != tarodomain.StopCompleted || res.Events != 0 || len(res.Subscriptions) != 0 {
			t.Errorf("result %+v", res)
		}
	})

	t.Run("a nil dispatcher", func(t *testing.T) {
		_, err := tarodomain.NewBackpressureController(nil)
		if !errors.Is(err, tarodomain.ErrCode(tarodomain.CodeInvalidConfiguration)) {
			t.Errorf("error %v, want INVALID_CONFIGURATION", err)
		}
	})
}
