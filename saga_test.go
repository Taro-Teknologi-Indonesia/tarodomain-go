package tarodomain_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
	"github.com/Taro-Teknologi-Indonesia/tarodomain-go/local"
)

// Saga tests come in two parts. The TransferSaga runs on the bank harness,
// through real command pipelines in both consistency modes. The saga rig
// runs one SagaEventHandler on the local provider's stores, behind spies, with
// a dispatch that only records, for the cases that need a saga put in a
// given state or a fault at a given place.

// An order saga for the rig: reserve, charge, ship.

type orderPlaced struct{ Amount int64 }

func (orderPlaced) EventName() string { return "OrderPlaced" }

type itemsReserved struct{}

func (itemsReserved) EventName() string { return "ItemsReserved" }

type itemsUnavailable struct{}

func (itemsUnavailable) EventName() string { return "ItemsUnavailable" }

type cardCharged struct{ Amount int64 }

func (cardCharged) EventName() string { return "CardCharged" }

// chargeAdjusted changes the charge after the refund was registered.
type chargeAdjusted struct{ Delta int64 }

func (chargeAdjusted) EventName() string { return "ChargeAdjusted" }

type orderShipped struct{}

func (orderShipped) EventName() string { return "OrderShipped" }

type shipmentFailed struct{}

func (shipmentFailed) EventName() string { return "ShipmentFailed" }

// orderCmd is every command the order saga sends; Do names it.
type orderCmd struct {
	Do     string
	Amount int64
}

func (orderCmd) CommandName() string { return "OrderCmd" }

type orderState struct {
	Amount  int64
	Charged int64
}

type orderSaga struct {
	// unknownComp makes ItemsReserved register a compensation with no
	// factory.
	unknownComp bool
}

func (orderSaga) SagaType() string { return "Order" }

func (o orderSaga) Routes(r *tarodomain.SagaRoutes[orderState]) {
	type (
		ctx      = tarodomain.SagaCtx[orderState]
		commands = []tarodomain.Command
	)
	r.Steps("reserve", "charge", "ship")
	tarodomain.StartsWhen(r, func(c *ctx, e tarodomain.Recorded[orderPlaced]) (commands, error) {
		c.State.Amount = e.Event.Amount
		return commands{orderCmd{Do: "reserve"}}, nil
	})
	tarodomain.ContinueWhen(r, "reserve", func(c *ctx, _ tarodomain.Recorded[itemsReserved]) (commands, error) {
		if o.unknownComp {
			c.RegisterCompensation("nope")
		}
		c.RegisterCompensation("release")
		return commands{orderCmd{Do: "charge", Amount: c.State.Amount}}, nil
	})
	tarodomain.CompensateWhen(r, "reserve", func(*ctx, tarodomain.Recorded[itemsUnavailable]) (commands, error) {
		return nil, nil
	})
	tarodomain.ContinueWhen(r, "charge", func(c *ctx, e tarodomain.Recorded[cardCharged]) (commands, error) {
		c.State.Charged = e.Event.Amount
		c.RegisterCompensation("refund")
		return commands{orderCmd{Do: "ship"}}, nil
	})
	tarodomain.ContinueWhen(r, "charge", func(c *ctx, e tarodomain.Recorded[chargeAdjusted]) (commands, error) {
		c.State.Charged += e.Event.Delta
		return nil, nil
	})
	tarodomain.CompletedWhen(r, "ship", func(*ctx, tarodomain.Recorded[orderShipped]) (commands, error) {
		return nil, nil
	})
	tarodomain.CompensateWhen(r, "ship", func(c *ctx, _ tarodomain.Recorded[shipmentFailed]) (commands, error) {
		c.SetFailureReason("shipping failed")
		return nil, nil
	})
	tarodomain.DefineCompensation(r, "release", func(orderState) commands {
		return commands{orderCmd{Do: "release"}}
	})
	tarodomain.DefineCompensation(r, "refund", func(s orderState) commands {
		return commands{orderCmd{Do: "refund", Amount: s.Charged}}
	})
}

// The parallel saga of replay P1: two events of one step, each recorded in
// the state.

type collectStarted struct{}

func (collectStarted) EventName() string { return "CollectStarted" }

type paymentCaptured struct{}

func (paymentCaptured) EventName() string { return "PaymentCaptured" }

type stockReserved struct{}

func (stockReserved) EventName() string { return "StockReserved" }

type collectState struct {
	Received []string `json:"received"`
}

type parallelSaga struct{}

func (parallelSaga) SagaType() string { return "ParallelSaga" }

func (parallelSaga) Routes(r *tarodomain.SagaRoutes[collectState]) {
	type (
		ctx      = tarodomain.SagaCtx[collectState]
		commands = []tarodomain.Command
	)
	r.Steps("collect")
	tarodomain.StartsWhen(r, func(*ctx, tarodomain.Recorded[collectStarted]) (commands, error) { return nil, nil })
	tarodomain.ContinueWhen(r, "collect", func(c *ctx, e tarodomain.Recorded[paymentCaptured]) (commands, error) {
		c.State.Received = append(c.State.Received, e.Event.EventName())
		return nil, nil
	})
	tarodomain.ContinueWhen(r, "collect", func(c *ctx, e tarodomain.Recorded[stockReserved]) (commands, error) {
		c.State.Received = append(c.State.Received, e.Event.EventName())
		return nil, nil
	})
}

// opLog is the order of the rig's dispatches, saves and marks.
type opLog struct {
	mu  sync.Mutex
	ops []string
}

func (l *opLog) add(op string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ops = append(l.ops, op)
}

// take returns the operations so far and starts a new list.
func (l *opLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	ops := l.ops
	l.ops = nil
	return ops
}

// sagaSpy wraps the saga store: it logs each save that succeeded, keeps
// every save's input, unit of work and error, counts Complete and Fail
// calls, and can run a hook after a load or return a stale record.
type sagaSpy struct {
	tarodomain.SagaStoreAdapter
	log *opLog

	mu    sync.Mutex
	saves []tarodomain.SagaSaveInput
	units []tarodomain.UnitOfWork
	errs  []error
	ends  int
	// afterLoad runs once, after the next load.
	afterLoad func()
	// stale, when set, is returned by the next load instead of the store's
	// record: a load made before another run's save.
	stale *tarodomain.SagaRecord
}

func (s *sagaSpy) Save(ctx context.Context, in tarodomain.SagaSaveInput) error {
	err := s.SagaStoreAdapter.Save(ctx, in)
	u, _ := tarodomain.ActiveUnit(ctx)
	s.mu.Lock()
	s.saves, s.units = append(s.saves, in), append(s.units, u)
	if err != nil {
		s.errs = append(s.errs, err)
	}
	s.mu.Unlock()
	if err == nil {
		s.log.add(fmt.Sprintf("save %s %v", in.Status, in.Compensations))
	}
	return err
}

func (s *sagaSpy) Load(ctx context.Context, typ string, id tarodomain.UUID) (tarodomain.SagaRecord, bool, error) {
	s.mu.Lock()
	stale, hook := s.stale, s.afterLoad
	s.stale, s.afterLoad = nil, nil
	s.mu.Unlock()
	if stale != nil {
		return *stale, true, nil
	}
	rec, found, err := s.SagaStoreAdapter.Load(ctx, typ, id)
	if hook != nil {
		hook()
	}
	return rec, found, err
}

func (s *sagaSpy) Complete(ctx context.Context, typ string, id tarodomain.UUID) error {
	s.mu.Lock()
	s.ends++
	s.mu.Unlock()
	return s.SagaStoreAdapter.Complete(ctx, typ, id)
}

func (s *sagaSpy) Fail(ctx context.Context, typ string, id tarodomain.UUID, reason string, expected int64) error {
	s.mu.Lock()
	s.ends++
	s.mu.Unlock()
	return s.SagaStoreAdapter.Fail(ctx, typ, id, reason, expected)
}

// markSpy wraps the processed-event store: it logs and keeps the unit of
// work of each mark, can hide a mark from the next check, and can fail
// marks.
type markSpy struct {
	tarodomain.ProcessedEventStore
	log *opLog

	mu    sync.Mutex
	hide  map[tarodomain.UUID]int
	fail  bool
	units []tarodomain.UnitOfWork
}

func (m *markSpy) Exists(ctx context.Context, handler, instance string, id tarodomain.UUID) (bool, error) {
	m.mu.Lock()
	hidden := m.hide[id] > 0
	if hidden {
		m.hide[id]--
	}
	m.mu.Unlock()
	if hidden {
		return false, nil
	}
	return m.ProcessedEventStore.Exists(ctx, handler, instance, id)
}

func (m *markSpy) MarkProcessed(ctx context.Context, handler, instance string, id tarodomain.UUID) error {
	m.mu.Lock()
	fail := m.fail
	m.mu.Unlock()
	if fail {
		return tarodomain.NewInfrastructureError("MARK_FAILED", "the mark was not written")
	}
	if err := m.ProcessedEventStore.MarkProcessed(ctx, handler, instance, id); err != nil {
		return err
	}
	u, _ := tarodomain.ActiveUnit(ctx)
	m.mu.Lock()
	m.units = append(m.units, u)
	m.mu.Unlock()
	m.log.add("mark")
	return nil
}

// sagaRig runs one saga type's handler on a local provider whose clock is
// manual, for the saga with ID sagaID.
type sagaRig[S any] struct {
	t           *testing.T
	def         *tarodomain.SagaDefinition[S]
	provider    *local.Provider
	clock       *tarodomain.ManualClock
	log         *opLog
	sagas       *sagaSpy
	processed   *markSpy
	deadLetters tarodomain.DeadLetterStore
	sleeper     *tarodomain.RecordingSleeper
	checker     *tarodomain.ConcurrencyChecker
	handler     *tarodomain.SagaEventHandler[S]
	sagaID      tarodomain.UUID

	mu   sync.Mutex
	sent []tarodomain.AnyCommand
	// onDispatch runs after each dispatch is logged; its error is the
	// dispatch's.
	onDispatch func(ctx context.Context, c tarodomain.AnyCommand) error
}

func newSagaRig[S any](t *testing.T, pm tarodomain.ProcessManager[S]) *sagaRig[S] {
	t.Helper()
	clock := tarodomain.NewManualClock(testEpoch)
	p := local.NewProviderWithDatabase(local.NewDatabase(clock))
	log := &opLog{}
	sagas, err := p.CreateSagaStoreAdapter()
	must(t, err)
	processed, err := p.CreateProcessedEventStore()
	must(t, err)
	r := &sagaRig[S]{
		t: t, provider: p, clock: clock, log: log,
		sagas:     &sagaSpy{SagaStoreAdapter: sagas, log: log},
		processed: &markSpy{ProcessedEventStore: processed, log: log, hide: map[tarodomain.UUID]int{}},
		sleeper:   &tarodomain.RecordingSleeper{},
		sagaID:    tarodomain.NewUUIDv7(),
	}
	r.deadLetters, err = p.CreateDeadLetterStore()
	must(t, err)
	r.checker = tarodomain.NewConcurrencyChecker(r.sleeper, tarodomain.ConcurrencyRandom(halfRandom{}))
	r.def, err = tarodomain.NewSagaDefinition(pm)
	must(t, err)
	r.handler, err = tarodomain.NewSagaEventHandler(r.def, tarodomain.SagaEventHandlerConfig{
		Sagas: r.sagas, Processed: r.processed, DeadLetters: r.deadLetters,
		Dispatch: r.dispatch, NewUnit: p.CreateUnitOfWork, Checker: r.checker,
	})
	must(t, err)
	return r
}

// ctx returns a context with the rig's clock that ends with the test.
func (r *sagaRig[S]) ctx() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), bankTimeout)
	r.t.Cleanup(cancel)
	return tarodomain.WithClock(ctx, r.clock)
}

func (r *sagaRig[S]) dispatch(ctx context.Context, c tarodomain.AnyCommand) error {
	r.log.add("dispatch " + doOf(c))
	r.mu.Lock()
	r.sent = append(r.sent, c)
	hook := r.onDispatch
	r.mu.Unlock()
	if hook != nil {
		return hook(ctx, c)
	}
	return nil
}

// doOf names a command for the log: an orderCmd by what it does.
func doOf(c tarodomain.AnyCommand) string {
	if o, ok := c.Payload().(orderCmd); ok {
		return o.Do
	}
	return c.Name()
}

// sentDo returns what the dispatched commands do, in order, and forgets
// them.
func (r *sagaRig[S]) sentDo() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, c := range r.sent {
		out = append(out, doOf(c))
	}
	r.sent = nil
	return out
}

// takeSent returns the dispatched commands and forgets them.
func (r *sagaRig[S]) takeSent() []tarodomain.AnyCommand {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.sent
	r.sent = nil
	return out
}

// event returns the payload as an event of the rig's saga, occurring now.
func (r *sagaRig[S]) event(payload tarodomain.Event) tarodomain.DomainEvent {
	r.t.Helper()
	e, err := tarodomain.NewDomainEvent(tarodomain.EventEnvelope{
		ID: tarodomain.NewUUIDv7(), CorrelationID: r.sagaID, OccurredAt: r.clock.Now(),
	}, payload)
	must(r.t, err)
	return e
}

func (r *sagaRig[S]) handle(e tarodomain.DomainEvent) error {
	return r.handler.Handle(r.ctx(), e)
}

// inUnit handles the event inside a new unit of work, as a strong
// command's bus would.
func (r *sagaRig[S]) inUnit(e tarodomain.DomainEvent) error {
	return tarodomain.ExecuteInUnit(r.ctx(), r.provider.CreateUnitOfWork(), func(ctx context.Context) error {
		return r.handler.Handle(ctx, e)
	})
}

// seed stores the saga as given, at version 1, around the spies.
func (r *sagaRig[S]) seed(status tarodomain.SagaStatus, step string, stack []string, state S) tarodomain.SagaRecord {
	r.t.Helper()
	data, err := json.Marshal(state)
	must(r.t, err)
	must(r.t, r.sagas.SagaStoreAdapter.Save(context.Background(), tarodomain.SagaSaveInput{
		SagaID: r.sagaID, SagaType: r.def.SagaType(), CorrelationID: r.sagaID, State: data,
		Compensations: stack, Status: status, CurrentStep: step,
	}))
	return r.record()
}

// record returns the stored saga, failing the test if there is none.
func (r *sagaRig[S]) record() tarodomain.SagaRecord {
	r.t.Helper()
	rec, found := r.find()
	if !found {
		r.t.Fatal("no saga stored")
	}
	return rec
}

func (r *sagaRig[S]) find() (tarodomain.SagaRecord, bool) {
	r.t.Helper()
	rec, found, err := r.sagas.SagaStoreAdapter.Load(context.Background(), r.def.SagaType(), r.sagaID)
	must(r.t, err)
	return rec, found
}

// state returns the stored saga's state.
func (r *sagaRig[S]) state() S {
	r.t.Helper()
	var s S
	must(r.t, json.Unmarshal(r.record().State, &s))
	return s
}

// marked reports whether the saga has marked the event.
func (r *sagaRig[S]) marked(e tarodomain.DomainEvent) bool {
	r.t.Helper()
	ok, err := r.processed.ProcessedEventStore.Exists(context.Background(), r.def.SagaType(), r.sagaID.String(), e.Envelope().ID)
	must(r.t, err)
	return ok
}

// runTo starts an order saga and handles the events after the start.
func (r *sagaRig[S]) runTo(events ...tarodomain.Event) {
	r.t.Helper()
	for _, p := range append([]tarodomain.Event{orderPlaced{Amount: 50}}, events...) {
		must(r.t, r.handle(r.event(p)))
	}
	r.sentDo()
	r.log.take()
}

func TestSagaStart(t *testing.T) {
	t.Run("saga.starts-with-version-1", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		e := r.event(orderPlaced{Amount: 50})
		must(t, r.handle(e))
		rec := r.record()
		if rec.Version != 1 || rec.Status != tarodomain.SagaRunning || rec.CurrentStep != "" {
			t.Errorf("saga %+v, want RUNNING at version 1 with no step", rec)
		}
		if !rec.StartedAt.Equal(tarodomain.NormalizeTime(testEpoch)) {
			t.Errorf("started at %v", rec.StartedAt)
		}
		if !r.marked(e) {
			t.Error("the start isn't marked")
		}
		if len(r.sagas.saves) != 1 || r.sagas.saves[0].ExpectedVersion != 0 {
			t.Errorf("saves %+v, want one expecting version 0", r.sagas.saves)
		}
		if u := r.sagas.units[0]; u == nil || len(r.processed.units) != 1 || r.processed.units[0] != u {
			t.Error("the save and the mark aren't one unit of work")
		}
		if got := r.log.take(); !slices.Equal(got, []string{"dispatch reserve", "save RUNNING []", "mark"}) {
			t.Errorf("operations %v, want dispatch, then save and mark", got)
		}
	})

	t.Run("saga.no-start-skips", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		e := r.event(itemsReserved{})
		must(t, r.handle(e))
		if _, found := r.find(); found {
			t.Error("a saga was stored")
		}
		if r.marked(e) || len(r.sentDo()) != 0 {
			t.Error("the event was marked or sent commands")
		}
		// An event with no correlation belongs to no saga.
		none, err := tarodomain.NewDomainEvent(tarodomain.EventEnvelope{ID: tarodomain.NewUUIDv7()}, orderPlaced{})
		must(t, err)
		must(t, r.handle(none))
		if n, _ := r.sagas.Count(context.Background(), "", ""); n != 0 {
			t.Errorf("%d sagas stored", n)
		}
	})
}

// The order saga's events by handler kind, for the state machine table.
var (
	orderStarts     = orderPlaced{Amount: 50}
	orderContinue   = cardCharged{Amount: 50}
	orderCompensate = shipmentFailed{}
	orderCompleted  = orderShipped{}
)

func TestSagaStateMachineThroughTheHandler(t *testing.T) {
	t.Run("saga.state-machine", func(t *testing.T) {
		type row struct {
			from tarodomain.SagaState
			kind string
			on   tarodomain.Event
			// err is the code Handle returns, if any.
			err tarodomain.ErrorCode
			// to is the stored status after; "" means no saga.
			to     tarodomain.SagaStatus
			marked bool
			sent   []string
		}
		running, compensating := tarodomain.SagaRunning, tarodomain.SagaCompensating
		completed, failed := tarodomain.SagaCompleted, tarodomain.SagaFailed
		rows := []row{
			{tarodomain.SagaInitial, "startsWhen", orderStarts, "", running, true, []string{"reserve"}},
			{tarodomain.SagaInitial, "continueWhen", orderContinue, "", "", false, nil},
			{tarodomain.SagaInitial, "compensateWhen", orderCompensate, "", "", false, nil},
			{tarodomain.SagaInitial, "completedWhen", orderCompleted, "", "", false, nil},

			{tarodomain.SagaStateRunning, "continueWhen", orderContinue, "", running, true, []string{"ship"}},
			{tarodomain.SagaStateRunning, "compensateWhen", orderCompensate, "", failed, true, []string{"release"}},
			{tarodomain.SagaStateRunning, "completedWhen", orderCompleted, "", completed, true, nil},
			{tarodomain.SagaStateRunning, "startsWhen", orderStarts, tarodomain.CodeSagaAlreadyStarted, running, false, nil},

			// Late steps are held: the step's entry is popped first.
			{tarodomain.SagaStateCompensating, "continueWhen", orderContinue, "", failed, true, []string{"refund", "release"}},
			{tarodomain.SagaStateCompensating, "compensateWhen", orderCompensate, "", failed, true, []string{"release"}},
			{tarodomain.SagaStateCompensating, "completedWhen", orderCompleted, "", failed, true, []string{"release"}},
			{tarodomain.SagaStateCompensating, "startsWhen", orderStarts, tarodomain.CodeInvalidSagaTransition, compensating, false, nil},

			{tarodomain.SagaStateCompleted, "startsWhen", orderStarts, "", completed, true, nil},
			{tarodomain.SagaStateCompleted, "continueWhen", orderContinue, "", completed, true, nil},
			{tarodomain.SagaStateCompleted, "compensateWhen", orderCompensate, "", completed, true, nil},
			{tarodomain.SagaStateCompleted, "completedWhen", orderCompleted, "", completed, true, nil},

			// Late steps are undone: only the step's compensation is sent.
			{tarodomain.SagaStateFailed, "continueWhen", orderContinue, "", failed, true, []string{"refund"}},
			{tarodomain.SagaStateFailed, "completedWhen", orderCompleted, "", failed, true, nil},
			{tarodomain.SagaStateFailed, "startsWhen", orderStarts, "", failed, true, nil},
			{tarodomain.SagaStateFailed, "compensateWhen", orderCompensate, "", failed, true, nil},
		}
		for _, w := range rows {
			t.Run(fmt.Sprintf("%s + %s", w.from, w.kind), func(t *testing.T) {
				r := newSagaRig[orderState](t, orderSaga{})
				var before tarodomain.SagaRecord
				if status, ok := w.from.Status(); ok {
					var stack []string
					if status.IsActive() {
						stack = []string{"release"}
					}
					before = r.seed(status, "charge", stack, orderState{Amount: 50})
				}
				e := r.event(w.on)
				err := r.handle(e)
				if w.err == "" && err != nil || w.err != "" && !hasCode(err, w.err) {
					t.Fatalf("err %v, want %q", err, w.err)
				}
				rec, found := r.find()
				switch {
				case w.to == "" && found:
					t.Errorf("a saga was stored: %+v", rec)
				case w.to != "" && (!found || rec.Status != w.to):
					t.Errorf("saga %+v, want %s", rec, w.to)
				case w.to != "" && (w.err != "" || w.from == tarodomain.SagaStateCompleted || w.from == tarodomain.SagaStateFailed) && rec.Version != before.Version:
					t.Errorf("saga written: version %d, want %d", rec.Version, before.Version)
				}
				if r.marked(e) != w.marked {
					t.Errorf("marked %v, want %v", r.marked(e), w.marked)
				}
				if got := r.sentDo(); !slices.Equal(got, w.sent) {
					t.Errorf("sent %v, want %v", got, w.sent)
				}
			})
		}

		// The errors the handler turns into a skip.
		r := newSagaRig[orderState](t, orderSaga{})
		if _, err := r.def.New().Handle(r.event(orderContinue)); !hasCode(err, tarodomain.CodeSagaNotStarted) {
			t.Errorf("a saga not started: err %v", err)
		}
		saga, err := r.def.Restore(r.seed(tarodomain.SagaCompleted, "ship", nil, orderState{}))
		must(t, err)
		if _, err := saga.Handle(r.event(orderStarts)); !hasCode(err, tarodomain.CodeSagaAlreadyCompleted) {
			t.Errorf("a completed saga: err %v", err)
		}
	})
}

func TestSagaEarlyEvents(t *testing.T) {
	t.Run("saga.early-event-retryable", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		r.runTo()
		before := r.record()
		e := r.event(cardCharged{Amount: 50})
		err := r.handle(e)
		fe, ok := tarodomain.AsError(err)
		if !ok || fe.Code != tarodomain.CodeSagaEventEarly || !fe.Retryable() {
			t.Fatalf("err %v, want retryable SAGA_EVENT_EARLY", err)
		}
		for k, want := range map[string]any{
			"sagaType": "Order", "sagaId": r.sagaID.String(), "eventStep": "charge", "currentStep": "",
		} {
			if fe.Context[k] != want {
				t.Errorf("context %s = %v, want %v", k, fe.Context[k], want)
			}
		}
		if rec := r.record(); rec.Version != before.Version || r.marked(e) {
			t.Errorf("version %d, marked %v: the early event wrote", rec.Version, r.marked(e))
		}
		if got := r.log.take(); len(got) != 0 {
			t.Errorf("operations %v, want none", got)
		}
		// Once the step before it is saved, the event is handled.
		must(t, r.handle(r.event(itemsReserved{})))
		must(t, r.handle(e))
		if rec := r.record(); rec.CurrentStep != "charge" || !r.marked(e) {
			t.Errorf("saga at %q, marked %v", rec.CurrentStep, r.marked(e))
		}
	})

	t.Run("saga.early-event-window", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		r.runTo()
		before := r.record()
		e := r.event(cardCharged{Amount: 50})

		r.clock.Advance(tarodomain.DefaultEarlyEventWindow - time.Millisecond)
		if err := r.handle(e); !hasCode(err, tarodomain.CodeSagaEventEarly) {
			t.Fatalf("inside the window: err %v, want SAGA_EVENT_EARLY", err)
		}
		r.clock.Advance(time.Millisecond)
		must(t, r.handle(e))
		dl, found, err := r.deadLetters.Get(context.Background(), e.Envelope().ID, "Order")
		must(t, err)
		if !found || dl.ErrorCode != string(tarodomain.CodeSagaEventEarly) || dl.EventType != "CardCharged" || dl.CorrelationID != r.sagaID {
			t.Errorf("dead letter %+v found %v", dl, found)
		}
		if rec := r.record(); rec.Version != before.Version || r.marked(e) {
			t.Errorf("version %d, marked %v: want unchanged and unmarked", rec.Version, r.marked(e))
		}
	})
}

func TestSagaOneWrite(t *testing.T) {
	t.Run("saga.save-and-mark-one-write", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		r.runTo()
		before := r.record()
		e := r.event(itemsReserved{})
		r.processed.fail = true
		if err := r.handle(e); !hasCode(err, "MARK_FAILED") {
			t.Fatalf("err %v, want MARK_FAILED", err)
		}
		if rec := r.record(); rec.Version != before.Version || rec.CurrentStep != "" {
			t.Errorf("saga at version %d, step %q: the save stayed without its mark", rec.Version, rec.CurrentStep)
		}
		first := r.takeSent()

		r.processed.fail = false
		must(t, r.handle(e))
		if rec := r.record(); rec.Version != before.Version+1 || !r.marked(e) {
			t.Errorf("saga at version %d, marked %v", rec.Version, r.marked(e))
		}
		again := r.takeSent()
		if len(first) != 1 || len(again) != 1 || first[0].Envelope().ID != again[0].Envelope().ID {
			t.Errorf("sent %v then %v, want the same command", first, again)
		}
		n := len(r.sagas.units)
		if u := r.sagas.units[n-1]; u == nil || r.processed.units[len(r.processed.units)-1] != u {
			t.Error("the save and the mark aren't one unit of work")
		}
	})

	t.Run("saga.mark-rejected-is-repeat", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		r.runTo()
		before := r.record()
		e := r.event(itemsReserved{})
		// Another run marked e after this run's first check.
		must(t, r.processed.ProcessedEventStore.MarkProcessed(context.Background(), "Order", r.sagaID.String(), e.Envelope().ID))
		r.processed.hide[e.Envelope().ID] = 1
		must(t, r.handle(e))
		if rec := r.record(); rec.Version != before.Version || rec.CurrentStep != "" {
			t.Errorf("saga at version %d, step %q: a repeat was saved", rec.Version, rec.CurrentStep)
		}
		if got := r.log.take(); slices.ContainsFunc(got, func(op string) bool { return op != "dispatch charge" }) {
			t.Errorf("operations %v, want only the dispatch", got)
		}
	})
}

func TestSagaEnds(t *testing.T) {
	t.Run("saga.ends-in-the-save", func(t *testing.T) {
		done := newSagaRig[orderState](t, orderSaga{})
		done.runTo(itemsReserved{}, cardCharged{Amount: 50}, orderShipped{})
		rec := done.record()
		if rec.Status != tarodomain.SagaCompleted || rec.CompletedAt.IsZero() || rec.Version != 4 {
			t.Errorf("saga %+v, want COMPLETED with completedAt at version 4", rec)
		}
		failed := newSagaRig[orderState](t, orderSaga{})
		failed.runTo(itemsReserved{}, cardCharged{Amount: 50}, shipmentFailed{})
		rec = failed.record()
		if rec.Status != tarodomain.SagaFailed || rec.CompletedAt.IsZero() || rec.FailureReason != "shipping failed" {
			t.Errorf("saga %+v, want FAILED with completedAt and the reason", rec)
		}
		for _, r := range []*sagaRig[orderState]{done, failed} {
			if last := r.sagas.saves[len(r.sagas.saves)-1]; !last.Status.IsTerminal() {
				t.Errorf("last save is %s", last.Status)
			}
			if r.sagas.ends != 0 {
				t.Errorf("%d Complete or Fail calls", r.sagas.ends)
			}
		}
	})
}

func TestSagaCompensation(t *testing.T) {
	t.Run("saga.compensation-one-entry-per-save", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		r.runTo(itemsReserved{}, cardCharged{Amount: 50})
		e := r.event(shipmentFailed{})
		must(t, r.handle(e))
		want := []string{
			"dispatch refund", "save COMPENSATING [release]",
			"dispatch release", "save FAILED []", "mark",
		}
		if got := r.log.take(); !slices.Equal(got, want) {
			t.Errorf("operations %v, want %v", got, want)
		}
		if rec := r.record(); rec.Status != tarodomain.SagaFailed || len(rec.Compensations) != 0 || rec.Version != 5 {
			t.Errorf("saga %+v, want FAILED with no stack at version 5", rec)
		}
	})

	t.Run("saga.compensation-resumes", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		r.runTo(itemsReserved{}, cardCharged{Amount: 50})
		e := r.event(shipmentFailed{})
		crashed := false
		r.onDispatch = func(_ context.Context, c tarodomain.AnyCommand) error {
			if doOf(c) == "release" && !crashed {
				crashed = true
				panic(errCrash)
			}
			return nil
		}
		if !crashes(func() { _ = r.handle(e) }) {
			t.Fatal("the run didn't crash")
		}
		rec := r.record()
		if rec.Status != tarodomain.SagaCompensating || !slices.Equal(rec.Compensations, []string{"release"}) || r.marked(e) {
			t.Fatalf("saga %+v after the crash, want COMPENSATING with [release], unmarked", rec)
		}
		first := r.takeSent()
		must(t, r.handle(e))
		again := r.takeSent()
		if len(first) != 2 || len(again) != 1 || doOf(again[0]) != "release" {
			t.Fatalf("sent %v then %v", first, again)
		}
		want := tarodomain.CompensationCommandID("Order", r.sagaID, 1, "release", 0, rec.StartedAt)
		if first[1].Envelope().ID != want || again[0].Envelope().ID != want {
			t.Errorf("release IDs %v and %v, want %v", first[1].Envelope().ID, again[0].Envelope().ID, want)
		}
		if rec := r.record(); rec.Status != tarodomain.SagaFailed || !r.marked(e) {
			t.Errorf("saga %s, marked %v", rec.Status, r.marked(e))
		}
	})

	t.Run("saga.empty-stack-fails", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		r.runTo()
		e := r.event(itemsUnavailable{})
		must(t, r.handle(e))
		if got := r.log.take(); !slices.Equal(got, []string{"save FAILED []", "mark"}) {
			t.Errorf("operations %v, want one save to FAILED", got)
		}
		if rec := r.record(); rec.Status != tarodomain.SagaFailed || rec.FailureReason == "" {
			t.Errorf("saga %+v, want FAILED with a reason", rec)
		}
	})

	t.Run("saga.unknown-compensation-invalid", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{unknownComp: true})
		r.runTo()
		before := r.record()
		e := r.event(itemsReserved{})
		if err := r.handle(e); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
			t.Fatalf("err %v, want INVALID_CONFIGURATION", err)
		}
		if rec := r.record(); rec.Version != before.Version || r.marked(e) || len(r.sentDo()) != 0 {
			t.Error("the failed handling wrote or sent something")
		}
	})

	t.Run("saga.factory-gets-state-at-pop", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		// The refund is registered at a charge of 50; the charge then grows.
		r.runTo(itemsReserved{}, cardCharged{Amount: 50}, chargeAdjusted{Delta: 7})
		must(t, r.handle(r.event(shipmentFailed{})))
		sent := r.takeSent()
		if len(sent) != 2 || sent[0].Payload().(orderCmd).Amount != 57 {
			t.Errorf("sent %v, want a refund of 57 first", sent)
		}
	})
}

func TestSagaLateSteps(t *testing.T) {
	t.Run("saga.late-step-held", func(t *testing.T) {
		for _, late := range []tarodomain.Event{cardCharged{Amount: 50}, orderShipped{}} {
			t.Run(late.EventName(), func(t *testing.T) {
				r := newSagaRig[orderState](t, orderSaga{})
				r.seed(tarodomain.SagaCompensating, "reserve", []string{"release"}, orderState{Amount: 50})
				e := r.event(late)
				must(t, r.handle(e))
				want := []string{"release"}
				if late.EventName() == "CardCharged" {
					// Its refund is registered on top, and undone first.
					want = []string{"refund", "release"}
				}
				if got := r.sentDo(); !slices.Equal(got, want) {
					t.Errorf("sent %v, want only %v", got, want)
				}
				if rec := r.record(); rec.Status != tarodomain.SagaFailed || !r.marked(e) {
					t.Errorf("saga %s, marked %v: want FAILED and marked", rec.Status, r.marked(e))
				}
			})
		}
	})

	t.Run("saga.late-step-undone", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		before := r.seed(tarodomain.SagaFailed, "reserve", nil, orderState{Amount: 50})
		charged := r.event(cardCharged{Amount: 50})
		must(t, r.handle(charged))
		sent := r.takeSent()
		want := tarodomain.LateStepCommandID("Order", r.sagaID, "refund", 0, before.StartedAt)
		if len(sent) != 1 || doOf(sent[0]) != "refund" || sent[0].Envelope().ID != want {
			t.Errorf("sent %v, want only the refund with ID %v", sent, want)
		}
		shipped := r.event(orderShipped{})
		must(t, r.handle(shipped))
		if got := r.sentDo(); len(got) != 0 {
			t.Errorf("a late completion sent %v", got)
		}
		rec := r.record()
		if rec.Status != tarodomain.SagaFailed || rec.Version != before.Version || !slices.Equal(rec.State, before.State) {
			t.Errorf("saga %+v, want it as it was", rec)
		}
		if !r.marked(charged) || !r.marked(shipped) {
			t.Error("a late step isn't marked")
		}
	})
}

func TestSagaInsideAUnitOfWork(t *testing.T) {
	t.Run("saga.strong-saves-before-dispatch", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		start := r.event(orderPlaced{Amount: 50})
		// What the dispatch sees in the unit: the saga saved, the event marked.
		var seen tarodomain.SagaRecord
		var marked bool
		r.onDispatch = func(ctx context.Context, c tarodomain.AnyCommand) error {
			if doOf(c) == "reserve" {
				var err error
				if seen, _, err = r.sagas.Load(ctx, "Order", r.sagaID); err != nil {
					return err
				}
				marked, err = r.processed.Exists(ctx, "Order", r.sagaID.String(), start.Envelope().ID)
				return err
			}
			return nil
		}
		must(t, r.inUnit(start))
		if seen.Version != 1 || !marked {
			t.Errorf("the dispatch saw version %d, marked %v: want the save and the mark first", seen.Version, marked)
		}
		if got := r.log.take(); !slices.Equal(got, []string{"save RUNNING []", "mark", "dispatch reserve"}) {
			t.Errorf("operations %v", got)
		}

		r.onDispatch = nil
		for _, p := range []tarodomain.Event{itemsReserved{}, cardCharged{Amount: 50}, shipmentFailed{}} {
			must(t, r.inUnit(r.event(p)))
		}
		got := r.log.take()
		want := []string{"save COMPENSATING [release]", "dispatch refund", "save FAILED []", "mark", "dispatch release"}
		if len(got) < len(want) || !slices.Equal(got[len(got)-len(want):], want) {
			t.Errorf("compensation operations %v, want each save before its dispatch: %v", got, want)
		}
	})

	t.Run("saga.strong-early-fails-command", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		r.runTo()
		e := r.event(cardCharged{Amount: 50})
		// Past the window: inside a unit of work it is still the error.
		r.clock.Advance(time.Hour)
		attempts := 0
		err := r.checker.WithRetry(r.ctx(), func(ctx context.Context) error {
			attempts++
			return tarodomain.ExecuteInUnit(ctx, r.provider.CreateUnitOfWork(), func(ctx context.Context) error {
				return r.handler.Handle(ctx, e)
			})
		})
		if !hasCode(err, tarodomain.CodeSagaEventEarly) {
			t.Fatalf("err %v, want SAGA_EVENT_EARLY", err)
		}
		if attempts != 1 || len(r.sleeper.Delays()) != 0 {
			t.Errorf("%d attempts, %d sleeps: want one attempt", attempts, len(r.sleeper.Delays()))
		}
		if n, _ := r.deadLetters.Count(context.Background(), ""); n != 0 || r.marked(e) {
			t.Errorf("%d dead letters, marked %v", n, r.marked(e))
		}
	})
}

func TestSagaReplayP1(t *testing.T) {
	t.Run("replay.p1-two-events-one-saga", func(t *testing.T) {
		check := func(t *testing.T, r *sagaRig[collectState], e1, e2 tarodomain.DomainEvent) {
			t.Helper()
			rec := r.record()
			if got := r.state().Received; rec.Version != 3 || !slices.Equal(got, []string{"PaymentCaptured", "StockReserved"}) {
				t.Errorf("saga at version %d received %v, want both at version 3", rec.Version, got)
			}
			if !r.marked(e1) || !r.marked(e2) {
				t.Error("an event isn't marked")
			}
			if len(r.sagas.errs) != 1 {
				t.Fatalf("save errors %v, want the one conflict", r.sagas.errs)
			}
			fe, _ := tarodomain.AsError(r.sagas.errs[0])
			if fe == nil || fe.Code != tarodomain.CodeOptimisticConcurrency {
				t.Fatalf("save error %v, want OPTIMISTIC_CONCURRENCY", r.sagas.errs[0])
			}
			for k, want := range map[string]any{
				"sagaType": "ParallelSaga", "sagaId": r.sagaID.String(),
				"expectedVersion": int64(1), "actualVersion": int64(2),
			} {
				if fe.Context[k] != want {
					t.Errorf("conflict context %s = %v, want %v", k, fe.Context[k], want)
				}
			}
		}

		t.Run("eventual", func(t *testing.T) {
			r := newSagaRig[collectState](t, parallelSaga{})
			r.seed(tarodomain.SagaRunning, "", nil, collectState{Received: []string{}})
			e1, e2 := r.event(paymentCaptured{}), r.event(stockReserved{})
			// Run A handles E1 between run B's load and its save.
			r.sagas.afterLoad = func() { must(t, r.handle(e1)) }
			must(t, r.handle(e2))
			check(t, r, e1, e2)
			if got := len(r.sleeper.Delays()); got != 1 {
				t.Errorf("%d sleeps, want B's one retry", got)
			}
		})

		t.Run("strong", func(t *testing.T) {
			r := newSagaRig[collectState](t, parallelSaga{})
			seeded := r.seed(tarodomain.SagaRunning, "", nil, collectState{Received: []string{}})
			e1, e2 := r.event(paymentCaptured{}), r.event(stockReserved{})
			// Run A commits; run B's unit of work loaded the saga before.
			must(t, r.handle(e1))
			r.sagas.stale = &seeded
			attempts := 0
			must(t, r.checker.WithRetry(r.ctx(), func(ctx context.Context) error {
				attempts++
				return tarodomain.ExecuteInUnit(ctx, r.provider.CreateUnitOfWork(), func(ctx context.Context) error {
					return r.handler.Handle(ctx, e2)
				})
			}))
			check(t, r, e1, e2)
			if attempts != 2 {
				t.Errorf("%d attempts, want the outermost retry to run B again", attempts)
			}
		})
	})
}

// TransferSaga, end to end on the bank.

// transferEvents returns the stored events of the saga, in order.
func (b *bank) transferEvents(t *testing.T, sagaID tarodomain.UUID) []tarodomain.DomainEvent {
	t.Helper()
	all, err := b.events.LoadAll(context.Background(), tarodomain.UUID{}, 0)
	must(t, err)
	var out []tarodomain.DomainEvent
	for _, e := range all {
		if e.Envelope().CorrelationID == sagaID {
			out = append(out, e)
		}
	}
	return out
}

// names returns the names of the dispatched commands.
func names(sent []sagaDispatch) []string {
	var out []string
	for _, d := range sent {
		out = append(out, d.command.Name())
	}
	return out
}

func TestTransferSaga(t *testing.T) {
	t.Run("happy path", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			alice, bob := b.fund(t, ctx, 100), b.fund(t, ctx, 20)
			c, _, err := b.transfer(ctx, p, transferMoney{From: alice, To: bob, Amount: 40})
			must(t, err)
			id := c.Envelope().CorrelationID
			rec, found := b.saga(t, id)
			if !found || rec.Status != tarodomain.SagaCompleted || rec.CurrentStep != "confirm" || rec.Version != 4 {
				t.Errorf("saga %+v, want COMPLETED at confirm, version 4", rec)
			}
			if a, _ := b.balance(t, alice); a != 60 {
				t.Errorf("alice has %d, want 60", a)
			}
			if bb, _ := b.balance(t, bob); bb != 60 {
				t.Errorf("bob has %d, want 60", bb)
			}
			if got := b.sagaMarks(t, id); got != 4 {
				t.Errorf("%d marks, want 4", got)
			}
			sent := b.transfers.sent()
			if got := names(sent); !slices.Equal(got, []string{"Withdraw", "Deposit", "ConfirmTransfer"}) {
				t.Errorf("sent %v", got)
			}
		})
	})

	t.Run("envelope.saga-command-envelope", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			alice, bob := b.fund(t, ctx, 100), b.fund(t, ctx, 20)
			c, r, err := b.transfer(ctx, p, transferMoney{From: alice, To: bob, Amount: 40})
			must(t, err)
			id := c.Envelope().CorrelationID
			withdraw := b.transfers.sent()[0].command.Envelope()
			if withdraw.CorrelationID != id || withdraw.CausationID != r.Events[0].EventID {
				t.Errorf("command envelope %+v, want correlation %v and cause %v", withdraw, id, r.Events[0].EventID)
			}
			// The command's event carries the saga on.
			events := b.transferEvents(t, id)
			if len(events) < 2 || events[1].Name() != "MoneyWithdrawn" || events[1].Envelope().CausationID != withdraw.ID {
				t.Errorf("events %v: the withdrawal isn't caused by the saga's command", events)
			}
		})
	})

	t.Run("a rejected first step", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			alice, bob := b.fund(t, ctx, 10), b.fund(t, ctx, 20)
			c, _, err := b.transfer(ctx, p, transferMoney{From: alice, To: bob, Amount: 40})
			must(t, err)
			rec, _ := b.saga(t, c.Envelope().CorrelationID)
			if rec.Status != tarodomain.SagaFailed || rec.FailureReason != "insufficient funds" || rec.Version != 2 {
				t.Errorf("saga %+v, want FAILED for insufficient funds at version 2", rec)
			}
			if got := names(b.transfers.sent()); !slices.Equal(got, []string{"Withdraw"}) {
				t.Errorf("sent %v, want only the withdrawal", got)
			}
			if a, _ := b.balance(t, alice); a != 10 {
				t.Errorf("alice has %d", a)
			}
		})
	})

	t.Run("one-step compensation", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			alice, carol := b.fund(t, ctx, 100), b.fund(t, ctx, 0)
			_, err := b.dispatcher.Dispatch(ctx, command(ctx, closeAccount{AccountID: carol}))
			must(t, err)
			c, _, err := b.transfer(ctx, p, transferMoney{From: alice, To: carol, Amount: 40})
			must(t, err)
			id := c.Envelope().CorrelationID
			rec, _ := b.saga(t, id)
			if rec.Status != tarodomain.SagaFailed || rec.FailureReason != "credit rejected" || len(rec.Compensations) != 0 {
				t.Errorf("saga %+v, want FAILED, credit rejected, no stack", rec)
			}
			sent := b.transfers.sent()
			if got := names(sent); !slices.Equal(got, []string{"Withdraw", "Deposit", "AdjustBalance"}) {
				t.Fatalf("sent %v", got)
			}
			if got, want := sent[2].command.Envelope().ID, tarodomain.CompensationCommandID(transferSagaType, id, 1, "refundDebit", 0, rec.StartedAt); got != want {
				t.Errorf("refund ID %v, want %v", got, want)
			}
			if a, _ := b.balance(t, alice); a != 100 {
				t.Errorf("alice has %d, want 100", a)
			}
			if cc, _ := b.balance(t, carol); cc != 0 {
				t.Errorf("carol has %d, want 0", cc)
			}
		})
	})

	t.Run("two-step compensation in reverse order", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			alice, bob := b.fund(t, ctx, 100), b.fund(t, ctx, 20)
			c, _, err := b.transfer(ctx, p, transferMoney{From: alice, To: bob, Amount: 40, Flagged: true})
			must(t, err)
			id := c.Envelope().CorrelationID
			rec, _ := b.saga(t, id)
			if rec.Status != tarodomain.SagaFailed || rec.FailureReason != "transfer rejected" || rec.Version != 5 {
				t.Errorf("saga %+v, want FAILED, transfer rejected, at version 5", rec)
			}
			sent := b.transfers.sent()
			if got := names(sent); len(got) != 5 {
				t.Fatalf("sent %v", got)
			}
			undo := []tarodomain.AnyCommand{sent[3].command, sent[4].command}
			want := []struct {
				account tarodomain.AggregateID
				amount  int64
				id      tarodomain.UUID
			}{
				{bob, -40, tarodomain.CompensationCommandID(transferSagaType, id, 2, "reverseCredit", 0, rec.StartedAt)},
				{alice, 40, tarodomain.CompensationCommandID(transferSagaType, id, 1, "refundDebit", 0, rec.StartedAt)},
			}
			for i, w := range want {
				got, ok := undo[i].Payload().(adjustBalance)
				if !ok || got.AccountID != w.account || got.Amount != w.amount || undo[i].Envelope().ID != w.id {
					t.Errorf("compensation %d: %+v %v, want %+v", i, undo[i].Payload(), undo[i].Envelope().ID, w)
				}
			}
			if a, _ := b.balance(t, alice); a != 100 {
				t.Errorf("alice has %d, want 100", a)
			}
			if bb, _ := b.balance(t, bob); bb != 20 {
				t.Errorf("bob has %d, want 20", bb)
			}
		})
	})

	t.Run("a redelivered event is skipped", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			alice, bob := b.fund(t, ctx, 100), b.fund(t, ctx, 20)
			c, _, err := b.transfer(ctx, p, transferMoney{From: alice, To: bob, Amount: 40})
			must(t, err)
			id := c.Envelope().CorrelationID
			before, _ := b.saga(t, id)
			sent := len(b.transfers.sent())
			for _, e := range b.transferEvents(t, id) {
				must(t, b.transfers.queue.Handle(ctx, e))
			}
			if after, _ := b.saga(t, id); after.Version != before.Version {
				t.Errorf("saga moved from version %d to %d", before.Version, after.Version)
			}
			if got := len(b.transfers.sent()); got != sent {
				t.Errorf("%d more commands sent", got-sent)
			}
			if a, _ := b.balance(t, alice); a != 60 {
				t.Errorf("alice has %d, want 60", a)
			}
		})
	})

	t.Run("replay.p2-crash-after-dispatch", func(t *testing.T) {
		modes(t, func(t *testing.T, b *bank, p *tarodomain.CommandPipeline) {
			ctx := b.ctx(t)
			alice, bob := b.fund(t, ctx, 100), b.fund(t, ctx, 20)
			c := command(ctx, transferMoney{TransferID: tarodomain.NewAggregateID(), From: alice, To: bob, Amount: 40})
			id := c.Envelope().CorrelationID
			b.transfers.crashAfter = "Withdraw"
			if p == b.eventual {
				_, err := p.Dispatch(ctx, c)
				must(t, err)
				if !crashes(func() { _ = b.deliver(ctx) }) {
					t.Fatal("run 1 didn't crash")
				}
				if got := b.stream(t, alice); !slices.Contains(got, "MoneyWithdrawn") {
					t.Fatalf("stream %v: the withdrawal didn't commit before the crash", got)
				}
				must(t, b.deliver(ctx))
			} else {
				// Nested in the command's unit of work, the crash rolls
				// everything back, and the client sends the command again.
				if !crashes(func() { _, _ = p.Dispatch(ctx, c) }) {
					t.Fatal("run 1 didn't crash")
				}
				if got := b.stream(t, alice); slices.Contains(got, "MoneyWithdrawn") {
					t.Fatalf("stream %v: the withdrawal outlived the crash", got)
				}
				_, err := p.Dispatch(ctx, c)
				must(t, err)
			}
			if _, found := b.saga(t, id); !found {
				t.Fatal("no saga")
			}
			if rec, _ := b.saga(t, id); rec.Status != tarodomain.SagaCompleted {
				t.Errorf("saga %s, want COMPLETED", rec.Status)
			}
			var withdrawals []sagaDispatch
			for _, d := range b.transfers.sent() {
				if d.command.Name() == "Withdraw" {
					withdrawals = append(withdrawals, d)
				}
			}
			if len(withdrawals) != 2 {
				t.Fatalf("withdrawals %+v, want two", withdrawals)
			}
			// Redelivered, the event's command keeps its ID and is a
			// duplicate. In strong mode the rollback took the event too, so
			// the rerun raised a new one, whose command is new.
			same := withdrawals[0].command.Envelope().ID == withdrawals[1].command.Envelope().ID
			if p == b.eventual && (!same || withdrawals[1].status != tarodomain.CommandDuplicate) {
				t.Errorf("resent withdrawal: same ID %v, status %s; want a duplicate", same, withdrawals[1].status)
			}
			n := 0
			for _, name := range b.stream(t, alice) {
				if name == "MoneyWithdrawn" {
					n++
				}
			}
			if a, _ := b.balance(t, alice); n != 1 || a != 60 {
				t.Errorf("%d withdrawals, alice has %d: want the money moved once", n, a)
			}
			if bb, _ := b.balance(t, bob); bb != 60 {
				t.Errorf("bob has %d, want 60", bb)
			}
		})
	})

	t.Run("saga.conflict-reloads", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		alice, bob := b.fund(t, ctx, 100), b.fund(t, ctx, 20)
		// Another run saves the saga after this run's deposit is sent and
		// before its save.
		rival := false
		b.transfers.afterDispatch = func(_ context.Context, c tarodomain.AnyCommand) {
			if c.Name() != "Deposit" || rival {
				return
			}
			rival = true
			rec, _ := b.saga(t, c.Envelope().CorrelationID)
			must(t, b.sagas.Save(context.Background(), rec.SaveInput()))
		}
		c, _, err := b.transfer(ctx, b.eventual, transferMoney{From: alice, To: bob, Amount: 40})
		must(t, err)
		rec, _ := b.saga(t, c.Envelope().CorrelationID)
		if rec.Status != tarodomain.SagaCompleted || rec.Version != 5 {
			t.Errorf("saga %s at version %d, want COMPLETED at 5 (4 and the rival's)", rec.Status, rec.Version)
		}
		var deposits []sagaDispatch
		for _, d := range b.transfers.sent() {
			if d.command.Name() == "Deposit" {
				deposits = append(deposits, d)
			}
		}
		if len(deposits) != 2 || deposits[0].command.Envelope().ID != deposits[1].command.Envelope().ID ||
			deposits[1].status != tarodomain.CommandDuplicate {
			t.Errorf("deposits %+v, want the same command resent as a duplicate", deposits)
		}
		if bb, _ := b.balance(t, bob); bb != 60 {
			t.Errorf("bob has %d, want 60", bb)
		}
		if got := len(b.sleeper.Delays()); got != 1 {
			t.Errorf("%d sleeps, want one retry", got)
		}
	})

	t.Run("a strong-mode rollback undoes the whole saga", func(t *testing.T) {
		b := newBank(t)
		ctx := b.ctx(t)
		alice, bob := b.fund(t, ctx, 100), b.fund(t, ctx, 20)
		b.failProjection = "TransferConfirmed"
		c, _, err := b.transfer(ctx, b.strong, transferMoney{From: alice, To: bob, Amount: 40})
		if !hasCode(err, "READ_MODEL_DOWN") {
			t.Fatalf("err %v, want the projection's", err)
		}
		id := c.Envelope().CorrelationID
		if _, found := b.saga(t, id); found {
			t.Error("the saga stayed")
		}
		if got := b.sagaMarks(t, id); got != 0 {
			t.Errorf("%d saga marks stayed", got)
		}
		if got := b.transferEvents(t, id); len(got) != 0 {
			t.Errorf("events %v stayed", got)
		}
		if a, _ := b.balance(t, alice); a != 100 {
			t.Errorf("alice has %d, want 100", a)
		}
		if bb, _ := b.balance(t, bob); bb != 20 {
			t.Errorf("bob has %d, want 20", bb)
		}
		if b.runsOf("ConfirmTransfer") != 1 {
			t.Error("the saga didn't reach the last step")
		}
	})
}
