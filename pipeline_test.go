package tarodomain_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
)

// modes runs f once per pipeline, each on a new bank.
func modes(t *testing.T, f func(t *testing.T, b *bank, p *tarodomain.CommandPipeline)) {
	t.Run("strong", func(t *testing.T) {
		b := newBank(t)
		f(t, b, b.strong)
	})
	t.Run("eventual", func(t *testing.T) {
		b := newBank(t)
		f(t, b, b.eventual)
	})
}

func TestPipelineRetry(t *testing.T) {
	t.Run("pipeline.retry-on-conflict", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			id := b.open(t, ctx)
			b.rivals = 2
			r, err := p.Dispatch(ctx, command(ctx, depositMoney{AccountID: id, Amount: 50}))
			must(t, err)
			if got := b.runsOf("Deposit"); got != 3 {
				t.Errorf("handler ran %d times, want 3", got)
			}
			// Each rival save rolled back with its attempt: the last attempt
			// reloaded the account at the version before them.
			if bal, _ := b.balance(t, id); bal != 50 {
				t.Errorf("balance %d, want 50", bal)
			}
			if len(r.Events) != 1 || r.Events[0].Version != 2 {
				t.Errorf("events %+v, want one at version 2", r.Events)
			}
			if got, want := b.sleeper.Delays(), []time.Duration{10 * time.Millisecond, 20 * time.Millisecond}; !slices.Equal(got, want) {
				t.Errorf("delays %v, want %v", got, want)
			}
		})
	})

	t.Run("gives up after 3 retries", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			id := b.open(t, ctx)
			b.rivals = 10
			c := command(ctx, depositMoney{AccountID: id, Amount: 50})
			_, err := p.Dispatch(ctx, c)
			if !hasCode(err, tarodomain.CodeOptimisticConcurrency) {
				t.Fatalf("err %v, want OPTIMISTIC_CONCURRENCY", err)
			}
			if got := b.runsOf("Deposit"); got != 4 {
				t.Errorf("handler ran %d times, want 4", got)
			}
			if got := len(b.sleeper.Delays()); got != 3 {
				t.Errorf("%d sleeps, want 3", got)
			}
			if got := b.stream(t, id); len(got) != 1 {
				t.Errorf("stream %v, want only the opening", got)
			}
			if b.marked(t, c.Envelope().ID) {
				t.Error("a failed command is marked")
			}
		})
	})

	t.Run("pipeline.no-retry-on-domain-error", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			id := b.open(t, ctx)
			c := command(ctx, depositMoney{AccountID: id, Amount: -5})
			_, err := p.Dispatch(ctx, c)
			if !hasCode(err, "INVALID_AMOUNT") {
				t.Fatalf("err %v, want INVALID_AMOUNT", err)
			}
			_, err = p.Dispatch(ctx, command(ctx, depositMoney{AccountID: tarodomain.NewAggregateID(), Amount: 5}))
			if !hasCode(err, tarodomain.CodeAggregateNotFound) {
				t.Fatalf("err %v, want AGGREGATE_NOT_FOUND", err)
			}
			if got := b.runsOf("Deposit"); got != 2 {
				t.Errorf("handler ran %d times, want once per command", got)
			}
			if got := b.sleeper.Delays(); len(got) != 0 {
				t.Errorf("slept %v", got)
			}
			if b.marked(t, c.Envelope().ID) {
				t.Error("a failed command is marked")
			}
		})
	})
}

func TestPipelineStrongAllOrNothing(t *testing.T) {
	t.Run("pipeline.strong-all-or-nothing", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := b.open(t, ctx)
		projected := b.projectedCount(t)

		b.failProjection = "MoneyDeposited"
		c := command(ctx, depositMoney{AccountID: id, Amount: 50})
		if _, err := b.dispatcher.Dispatch(ctx, c); !hasCode(err, "READ_MODEL_DOWN") {
			t.Fatalf("err %v, want the projection's", err)
		}
		if got := b.stream(t, id); len(got) != 1 {
			t.Errorf("stream %v: the deposit stayed", got)
		}
		if got := b.projectedCount(t); got != projected {
			t.Errorf("projection marks %d, want %d: its write stayed", got, projected)
		}
		if b.marked(t, c.Envelope().ID) {
			t.Error("the command's mark stayed")
		}

		// Once the projection recovers, the same command runs.
		b.failProjection = ""
		r, err := b.dispatcher.Dispatch(ctx, c)
		must(t, err)
		if r.Status != tarodomain.CommandProcessed || len(r.Events) != 1 {
			t.Errorf("result %+v, want processed with one event", r)
		}
		if bal, _ := b.balance(t, id); bal != 50 {
			t.Errorf("balance %d, want 50", bal)
		}
		if got := b.projectedCount(t); got != projected+1 {
			t.Errorf("projection marks %d, want %d", got, projected+1)
		}
	})
}

func TestPipelineRepeat(t *testing.T) {
	t.Run("pipeline.repeat-answers-duplicate", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			id := b.open(t, ctx)
			c := command(ctx, depositMoney{AccountID: id, Amount: 50})
			first, err := p.Dispatch(ctx, c)
			must(t, err)
			again, err := p.Dispatch(ctx, c)
			must(t, err)
			if first.Status != tarodomain.CommandProcessed || again.Status != tarodomain.CommandDuplicate {
				t.Errorf("statuses %s then %s, want processed then duplicate", first.Status, again.Status)
			}
			sameAnswer(t, again, first)
			if got := b.runsOf("Deposit"); got != 1 {
				t.Errorf("handler ran %d times, want once", got)
			}
			if bal, _ := b.balance(t, id); bal != 50 {
				t.Errorf("balance %d, want 50", bal)
			}
		})
	})

	t.Run("replay.p5-retry-after-lost-answer", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := b.open(t, ctx)
		c := command(ctx, depositMoney{AccountID: id, Amount: 50})
		first, err := b.dispatcher.Dispatch(ctx, c)
		must(t, err)
		// The answer is lost; the client sends the same command ID again.
		resent := tarodomain.Erase(tarodomain.NewCommandMessage(ctx, depositMoney{AccountID: id, Amount: 50}).
			WithID(c.Envelope().ID))
		again, err := b.dispatcher.Dispatch(ctx, resent)
		must(t, err)
		if again.Status != tarodomain.CommandDuplicate {
			t.Errorf("status %s, want duplicate", again.Status)
		}
		sameAnswer(t, again, first)
		if len(again.Events) != 1 || again.Events[0].EventType != "MoneyDeposited" {
			t.Errorf("events %+v, want the first run's deposit", again.Events)
		}
	})
}

func TestPipelineMarkRace(t *testing.T) {
	t.Run("pipeline.mark-race-is-duplicate", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			id := b.open(t, ctx)
			projected := b.projectedCount(t)
			c := command(ctx, depositMoney{AccountID: id, Amount: 50})
			first, err := p.Dispatch(ctx, c)
			must(t, err)

			// Run 2 checked before run 1 committed: its check finds no
			// mark, it handles the command, and its mark hits run 1's.
			b.idempotency.hideNextCheck(c.Envelope().ID)
			sent, _ := b.eventualBus.sent()
			second, err := p.Dispatch(ctx, c)
			must(t, err)
			if got := b.runsOf("Deposit"); got != 2 {
				t.Fatalf("handler ran %d times, want twice (the race)", got)
			}
			if second.Status != tarodomain.CommandDuplicate {
				t.Errorf("status %s, want duplicate", second.Status)
			}
			sameAnswer(t, second, first)
			if got := b.stream(t, id); len(got) != 2 {
				t.Errorf("stream %v: run 2 appended", got)
			}
			if bal, _ := b.balance(t, id); bal != 50 {
				t.Errorf("balance %d, want 50", bal)
			}
			if p == b.strong && b.projectedCount(t) != projected+1 {
				t.Error("run 2's projection write stayed")
			}
			if after, _ := b.eventualBus.sent(); len(after) != len(sent) {
				t.Errorf("run 2 sent %d events", len(after)-len(sent))
			}
		})
	})
}

func TestPipelineEventual(t *testing.T) {
	t.Run("pipeline.eventual-publish-after-commit", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := b.open(t, ctx)

		// A conflict rolls back the first attempt, whose rival save was
		// scheduled for publishing: only the committed deposit is sent.
		b.rivals = 1
		r, err := b.eventual.Dispatch(ctx, command(ctx, depositMoney{AccountID: id, Amount: 50}))
		must(t, err)
		sent, inUnit := b.eventualBus.sent()
		if inUnit != 0 {
			t.Errorf("%d publishes inside the unit of work", inUnit)
		}
		if len(sent) != 1 || sent[0] != r.Events[0].EventID {
			t.Errorf("sent %v, want only the committed %v", sent, r.Events[0].EventID)
		}

		// A failing command sends nothing.
		if _, err := b.eventual.Dispatch(ctx, command(ctx, depositMoney{AccountID: id, Amount: -1})); err == nil {
			t.Fatal("a bad deposit succeeded")
		}
		if after, _ := b.eventualBus.sent(); len(after) != 1 {
			t.Errorf("sent %d events, want 1", len(after))
		}
	})

	t.Run("the append survives a failing bus", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := b.open(t, ctx)
		b.eventualBus.set(true, false)
		c := command(ctx, depositMoney{AccountID: id, Amount: 50})
		r, err := b.eventual.Dispatch(ctx, c)
		must(t, err)
		if r.Status != tarodomain.CommandProcessed || len(r.Events) != 1 || r.Events[0].Version != 2 {
			t.Errorf("result %+v, want the stored deposit", r)
		}
		if bal, _ := b.balance(t, id); bal != 50 {
			t.Errorf("balance %d, want 50", bal)
		}
		if !b.marked(t, c.Envelope().ID) {
			t.Error("the command isn't marked")
		}
		if b.eventualBus.failures != 1 {
			t.Errorf("%d failed publishes, want 1", b.eventualBus.failures)
		}
	})

	t.Run("pipeline.eventual-one-write", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := b.open(t, ctx)
		b.idempotency.failMark = true
		c := command(ctx, depositMoney{AccountID: id, Amount: 50})
		if _, err := b.eventual.Dispatch(ctx, c); !hasCode(err, "MARK_FAILED") {
			t.Fatalf("err %v, want MARK_FAILED", err)
		}
		if got := b.stream(t, id); len(got) != 1 {
			t.Errorf("stream %v: the append stayed without its mark", got)
		}
		if sent, _ := b.eventualBus.sent(); len(sent) != 0 {
			t.Errorf("sent %d events", len(sent))
		}
		b.idempotency.failMark = false
		_, err := b.eventual.Dispatch(ctx, c)
		must(t, err)
		if bal, _ := b.balance(t, id); bal != 50 || !b.marked(t, c.Envelope().ID) {
			t.Errorf("balance %d, marked %v: want 50 and marked", bal, b.marked(t, c.Envelope().ID))
		}
	})
}

func TestPipelineReplayP3(t *testing.T) {
	t.Run("replay.p3-crash-between-append-and-mark", func(t *testing.T) {
		// Every variant must leave one deposit from K and one mark, give the
		// same commandId and events in every answer, and send only what
		// committed.
		type answer = tarodomain.CommandDispatchResult
		check := func(t *testing.T, b *bank, id tarodomain.AggregateID, k tarodomain.UUID, answers ...answer) {
			t.Helper()
			if got := b.stream(t, id); !slices.Equal(got, []string{"AccountOpened", "MoneyDeposited"}) {
				t.Errorf("stream %v, want one deposit", got)
			}
			if !b.marked(t, k) {
				t.Error("K isn't marked")
			}
			n, err := b.idempotency.Count(context.Background(), "Deposit")
			must(t, err)
			if n != 1 {
				t.Errorf("%d marks, want 1", n)
			}
			for _, a := range answers[1:] {
				sameAnswer(t, a, answers[0])
			}
		}

		t.Run("crash after the commit", func(t *testing.T) {
			b := newBank(t)
			ctx := b.ctx(t)
			id := b.open(t, ctx)
			c := command(ctx, depositMoney{AccountID: id, Amount: 50})
			b.eventualBus.set(false, true)
			if !crashes(func() { _, _ = b.eventual.Dispatch(ctx, c) }) {
				t.Fatal("run 1 didn't crash")
			}
			again, err := b.eventual.Dispatch(ctx, c)
			must(t, err)
			if again.Status != tarodomain.CommandDuplicate || len(again.Events) != 1 {
				t.Errorf("answer %+v, want duplicate with run 1's event", again)
			}
			check(t, b, id, c.Envelope().ID, again)
			if got := b.runsOf("Deposit"); got != 1 {
				t.Errorf("handler ran %d times, want once", got)
			}
			// Stored but not sent: one catch-up pass delivers it (§11.2, §18.3).
			if sent, _ := b.eventualBus.sent(); len(sent) != 0 {
				t.Errorf("sent %d events", len(sent))
			}
			dead, err := b.provider.CreateDeadLetterStore()
			must(t, err)
			cron, err := tarodomain.NewCronDispatcher(tarodomain.NewSubscriptionManager(b.events.Adapter()),
				b.events.Registry(), dead)
			must(t, err)
			delivered := &recorder{name: "Delivery"}
			must(t, cron.Register(delivered, tarodomain.StreamForAggregate("Account", id)))
			must(t, func() error { _, err := cron.CatchUp(ctx, "Delivery"); return err }())
			if got := delivered.ids(); len(got) != 2 || got[1] != again.Events[0].EventID {
				t.Errorf("catch-up delivered %v, want the opening and then the deposit %v", got, again.Events[0].EventID)
			}
		})

		t.Run("crash before the commit", func(t *testing.T) {
			b := newBank(t)
			ctx := b.ctx(t)
			id := b.open(t, ctx)
			c := command(ctx, depositMoney{AccountID: id, Amount: 50})
			b.idempotency.crashMark = true
			if !crashes(func() { _, _ = b.eventual.Dispatch(ctx, c) }) {
				t.Fatal("run 1 didn't crash")
			}
			if got := b.stream(t, id); len(got) != 1 || b.marked(t, c.Envelope().ID) {
				t.Fatalf("stream %v after a crash before the commit", got)
			}
			r, err := b.eventual.Dispatch(ctx, c)
			must(t, err)
			if r.Status != tarodomain.CommandProcessed {
				t.Errorf("status %s, want processed", r.Status)
			}
			check(t, b, id, c.Envelope().ID, r)
			if sent, _ := b.eventualBus.sent(); len(sent) != 1 || sent[0] != r.Events[0].EventID {
				t.Errorf("sent %v, want only run 2's event", sent)
			}
		})

		t.Run("two runs race", func(t *testing.T) {
			b := newBank(t)
			ctx := b.ctx(t)
			id := b.open(t, ctx)
			c := command(ctx, depositMoney{AccountID: id, Amount: 50})
			// The local database runs one unit of work at a time, so the runs
			// commit in turn. Run 2's hidden check stands for a check made
			// before run 1 committed: both pass it, and run 2's mark loses.
			first, err := b.eventual.Dispatch(ctx, c)
			must(t, err)
			b.idempotency.hideNextCheck(c.Envelope().ID)
			second, err := b.eventual.Dispatch(ctx, c)
			must(t, err)
			if got := b.runsOf("Deposit"); got != 2 {
				t.Fatalf("handler ran %d times, want twice (both passed the check)", got)
			}
			if first.Status != tarodomain.CommandProcessed || second.Status != tarodomain.CommandDuplicate {
				t.Errorf("statuses %s then %s, want processed then duplicate", first.Status, second.Status)
			}
			check(t, b, id, c.Envelope().ID, first, second)
			if sent, _ := b.eventualBus.sent(); len(sent) != 1 || sent[0] != first.Events[0].EventID {
				t.Errorf("sent %v, want only run 1's event", sent)
			}
		})
	})
}

func TestPipelineNestedStrong(t *testing.T) {
	t.Run("two-step strong saga in one dispatch", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := tarodomain.NewAggregateID()
		r, err := b.dispatcher.Dispatch(ctx, command(ctx, openAccount{AccountID: id, Bonus: 25}))
		must(t, err)
		saga, found, err := b.sagas.Load(context.Background(), bonusSaga, id.UUID())
		must(t, err)
		// The second step loaded the first step's save from the same unit of
		// work and saved at its version (P18).
		if !found || saga.Status != tarodomain.SagaCompleted || saga.Version != 2 {
			t.Errorf("saga %+v found %v, want completed at version 2", saga, found)
		}
		if bal, _ := b.balance(t, id); bal != 25 {
			t.Errorf("balance %d, want 25", bal)
		}
		// The nested deposit's events are its own, not the outer command's.
		if len(r.Events) != 1 || r.Events[0].EventType != "AccountOpened" {
			t.Errorf("events %+v, want only the opening", r.Events)
		}
		if !b.marked(t, bonusCommandID(id)) {
			t.Error("the nested command isn't marked")
		}
	})

	t.Run("pipeline.nested-joins-unit-of-work", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := tarodomain.NewAggregateID()
		// The saga runs the nested deposit, then the projection fails on
		// the opening and the outer attempt rolls back (P15).
		b.failProjection = "AccountOpened"
		c := command(ctx, openAccount{AccountID: id, Bonus: 25})
		if _, err := b.dispatcher.Dispatch(ctx, c); !hasCode(err, "READ_MODEL_DOWN") {
			t.Fatalf("err %v, want the projection's", err)
		}
		if b.runsOf("Deposit") != 1 {
			t.Fatal("the nested command didn't run")
		}
		if got := b.stream(t, id); len(got) != 0 {
			t.Errorf("stream %v: the nested command's events stayed", got)
		}
		if b.marked(t, bonusCommandID(id)) || b.marked(t, c.Envelope().ID) {
			t.Error("a mark stayed")
		}
		if _, found, err := b.sagas.Load(context.Background(), bonusSaga, id.UUID()); err != nil || found {
			t.Errorf("the saga stayed (err %v)", err)
		}
		if got := b.projectedCount(t); got != 0 {
			t.Errorf("%d projection marks stayed", got)
		}
	})

	t.Run("pipeline.nested-conflict-reruns-outer", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := tarodomain.NewAggregateID()
		// The nested deposit loses to a rival once. The conflict goes up to
		// the outer command's retry, which reruns the whole attempt (P16).
		b.rivals = 1
		r, err := b.dispatcher.Dispatch(ctx, command(ctx, openAccount{AccountID: id, Bonus: 25}))
		must(t, err)
		if got := b.runsOf("OpenAccount"); got != 2 {
			t.Errorf("outer handler ran %d times, want 2", got)
		}
		if got := len(b.sleeper.Delays()); got != 1 {
			t.Errorf("%d sleeps, want 1: only the outermost retry", got)
		}
		if got := b.stream(t, id); !slices.Equal(got, []string{"AccountOpened", "MoneyDeposited"}) {
			t.Errorf("stream %v, want the opening and one bonus", got)
		}
		if len(r.Events) != 1 || r.Events[0].EventType != "AccountOpened" {
			t.Errorf("events %+v: the outer command's event was dropped", r.Events)
		}
		if bal, _ := b.balance(t, id); bal != 25 {
			t.Errorf("balance %d, want 25", bal)
		}
	})

	t.Run("pipeline.nested-mark-in-unit", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := tarodomain.NewAggregateID()
		// The nested deposit commits its mark in the first attempt's unit;
		// then the projection conflicts and the outer command reruns. The
		// mark rolled back, so the rerun runs the deposit again instead of
		// answering duplicate and leaving the account without its bonus (P17).
		b.conflictProjection = 1
		_, err := b.dispatcher.Dispatch(ctx, command(ctx, openAccount{AccountID: id, Bonus: 25}))
		must(t, err)
		if got := b.runsOf("Deposit"); got != 2 {
			t.Errorf("nested handler ran %d times, want 2", got)
		}
		if bal, _ := b.balance(t, id); bal != 25 {
			t.Errorf("balance %d, want 25", bal)
		}
		if !b.marked(t, bonusCommandID(id)) {
			t.Error("the nested command isn't marked")
		}
		saga, _, err := b.sagas.Load(context.Background(), bonusSaga, id.UUID())
		must(t, err)
		if saga.Status != tarodomain.SagaCompleted || saga.Version != 2 {
			t.Errorf("saga %s at version %d, want completed at 2", saga.Status, saga.Version)
		}
	})
}

func TestDispatcher(t *testing.T) {
	t.Run("an override routes to the other pipeline", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := b.open(t, ctx)
		projected := b.projectedCount(t)
		c := command(ctx, requestStatement{AccountID: id})
		reg, p, err := b.dispatcher.Resolve(c)
		must(t, err)
		if p != b.eventual || b.dispatcher.ConsistencyOf(reg) != tarodomain.ConsistencyEventual {
			t.Error("RequestStatement isn't routed to the eventual pipeline")
		}
		if _, p, _ := b.dispatcher.Resolve(command(ctx, depositMoney{})); p != b.strong {
			t.Error("Deposit isn't routed to the default, strong pipeline")
		}
		r, err := b.dispatcher.Dispatch(ctx, c)
		must(t, err)
		if sent, _ := b.eventualBus.sent(); len(sent) != 1 || sent[0] != r.Events[0].EventID {
			t.Errorf("eventual bus sent %v", sent)
		}
		if got := b.projectedCount(t); got != projected {
			t.Error("the strong bus got an eventual command's event")
		}
	})

	t.Run("an unknown command has no handler", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		c := command(ctx, unknownCommand{})
		if b.dispatcher.CanDispatch(c) {
			t.Error("CanDispatch is true")
		}
		if _, err := b.dispatcher.Dispatch(ctx, c); !hasCode(err, tarodomain.CodeCommandHandlerNotRegistered) {
			t.Errorf("err %v, want COMMAND_HANDLER_NOT_REGISTERED", err)
		}
		if !b.dispatcher.CanDispatch(command(ctx, depositMoney{})) {
			t.Error("CanDispatch is false for Deposit")
		}
	})

	t.Run("DispatchAll", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		id := b.open(t, ctx)
		batch := func() []tarodomain.AnyCommand {
			return []tarodomain.AnyCommand{
				command(ctx, depositMoney{AccountID: id, Amount: 1}),
				command(ctx, depositMoney{AccountID: id, Amount: -1}),
				command(ctx, depositMoney{AccountID: id, Amount: 2}),
			}
		}

		stop := batch()
		out := b.dispatcher.DispatchAll(ctx, stop, false)
		if len(out.Outcomes) != 2 || out.Outcomes[0].Err != nil || out.Outcomes[1].Err == nil {
			t.Errorf("outcomes %+v, want one success then the failure", out.Outcomes)
		}
		if !slices.Equal(out.Skipped, []tarodomain.UUID{stop[2].Envelope().ID}) {
			t.Errorf("skipped %v, want the third command", out.Skipped)
		}

		out = b.dispatcher.DispatchAll(ctx, batch(), true)
		if len(out.Outcomes) != 3 || len(out.Skipped) != 0 || len(out.Failed()) != 1 {
			t.Errorf("outcomes %+v skipped %v, want three with one failed", out.Outcomes, out.Skipped)
		}
		if bal, _ := b.balance(t, id); bal != 1+1+2 {
			t.Errorf("balance %d, want 4", bal)
		}
	})
}
