package tarodomain_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
	"github.com/Taro-Teknologi-Indonesia/tarodomain-go/local"
)

// The bank fixture: a small domain and a harness that wires it to the local
// provider, both pipelines and a dispatcher, with a fault to inject at each
// place the pipeline tests need one.

// account is the fixture's event-sourced aggregate.
type account struct {
	tarodomain.AggregateRoot
	id      tarodomain.AggregateID
	opened  bool
	closed  bool
	balance int64
}

func newAccount(id tarodomain.AggregateID) *account { return &account{id: id} }

func (a *account) AggregateType() string               { return "Account" }
func (a *account) AggregateID() tarodomain.AggregateID { return a.id }
func (a *account) Apply(e tarodomain.Event) error {
	switch e := e.(type) {
	case accountOpened:
		a.opened = true
	case moneyDeposited:
		a.balance += e.Amount
	case statementRequested, withdrawalRejected, depositRejected:
	case moneyWithdrawn:
		a.balance -= e.Amount
	case bankAccountClosed:
		a.closed = true
	case balanceAdjusted:
		a.balance += e.Amount
	default:
		return tarodomain.MissingEventHandler(e)
	}
	return nil
}

type accountOpened struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
	// Bonus, when positive, starts the opening-bonus saga.
	Bonus int64 `json:"bonus,omitempty"`
}

func (accountOpened) EventName() string { return "AccountOpened" }

type moneyDeposited struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
	Amount    int64                  `json:"amount"`
}

func (moneyDeposited) EventName() string { return "MoneyDeposited" }

type statementRequested struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
}

func (statementRequested) EventName() string { return "StatementRequested" }

type openAccount struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
	Bonus     int64                  `json:"bonus,omitempty"`
}

func (openAccount) CommandName() string { return "OpenAccount" }

type depositMoney struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
	Amount    int64                  `json:"amount"`
}

func (depositMoney) CommandName() string { return "Deposit" }

// requestStatement is routed to the eventual pipeline by its override.
type requestStatement struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
}

func (requestStatement) CommandName() string { return "RequestStatement" }

type moneyWithdrawn struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
	Amount    int64                  `json:"amount"`
}

func (moneyWithdrawn) EventName() string { return "MoneyWithdrawn" }

// withdrawalRejected is a withdrawal over the balance: the command succeeds
// and records the refusal, so a saga can react to it.
type withdrawalRejected struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
	Amount    int64                  `json:"amount"`
}

func (withdrawalRejected) EventName() string { return "WithdrawalRejected" }

type bankAccountClosed struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
}

func (bankAccountClosed) EventName() string { return "AccountClosed" }

// depositRejected is a deposit to a closed account.
type depositRejected struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
	Amount    int64                  `json:"amount"`
}

func (depositRejected) EventName() string { return "DepositRejected" }

// balanceAdjusted is a correction, positive or negative: what compensations
// use, so their events are none a saga routes.
type balanceAdjusted struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
	Amount    int64                  `json:"amount"`
}

func (balanceAdjusted) EventName() string { return "BalanceAdjusted" }

type withdrawMoney struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
	Amount    int64                  `json:"amount"`
}

func (withdrawMoney) CommandName() string { return "Withdraw" }

type closeAccount struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
}

func (closeAccount) CommandName() string { return "CloseAccount" }

type adjustBalance struct {
	AccountID tarodomain.AggregateID `json:"accountId"`
	Amount    int64                  `json:"amount"`
}

func (adjustBalance) CommandName() string { return "AdjustBalance" }

// unknownCommand has no handler.
type unknownCommand struct{}

func (unknownCommand) CommandName() string { return "Unknown" }

// halfRandom makes the backoff's jitter zero.
type halfRandom struct{}

func (halfRandom) Float64() float64 { return 0.5 }

// bankTimeout bounds every test; a pipeline that deadlocks on the local
// database's turn fails instead of hanging.
const bankTimeout = 10 * time.Second

// bank is the harness. Its fault fields are read under mu, so a test sets
// them before it dispatches.
type bank struct {
	provider    *local.Provider
	events      *tarodomain.EventStore
	idempotency *markFaults
	sagas       tarodomain.SagaStoreAdapter
	projected   tarodomain.ProcessedEventStore
	strongBus   *tarodomain.InMemoryEventBus
	eventualBus *flakyBus
	sleeper     *tarodomain.RecordingSleeper
	strong      *tarodomain.CommandPipeline
	eventual    *tarodomain.CommandPipeline
	dispatcher  *tarodomain.CommandDispatcher

	mu sync.Mutex
	// runs counts handler runs by command name.
	runs map[string]int
	// rivals is how many Deposit attempts lose to a rival save of the same
	// account, made inside the attempt between its load and its save.
	rivals int
	// failProjection, when set, makes the projection fail on that event
	// name after it has written its mark.
	failProjection string
	// conflictProjection is how many times the projection answers
	// AccountOpened with a conflict after it has written its mark.
	conflictProjection int

	// transfers is the TransferSaga's part of the harness.
	transfers transferHarness
}

func newBank(t *testing.T) *bank {
	t.Helper()
	b := &bank{
		provider:    local.NewProvider(),
		strongBus:   tarodomain.NewInMemoryEventBus("strong"),
		eventualBus: &flakyBus{},
		sleeper:     &tarodomain.RecordingSleeper{},
		runs:        map[string]int{},
	}
	p := b.provider

	registry := tarodomain.NewEventRegistry()
	must(t, tarodomain.RegisterEvent[accountOpened](registry))
	must(t, tarodomain.RegisterEvent[moneyDeposited](registry))
	must(t, tarodomain.RegisterEvent[statementRequested](registry))
	for _, register := range []func(*tarodomain.EventRegistry) error{
		tarodomain.RegisterEvent[moneyWithdrawn], tarodomain.RegisterEvent[withdrawalRejected],
		tarodomain.RegisterEvent[bankAccountClosed], tarodomain.RegisterEvent[depositRejected],
		tarodomain.RegisterEvent[balanceAdjusted],
	} {
		must(t, register(registry))
	}
	adapter, err := p.CreateEventStoreAdapter()
	must(t, err)
	b.events = tarodomain.NewEventStore(adapter, registry)
	marks, err := p.CreateCommandIdempotencyStore()
	must(t, err)
	b.idempotency = &markFaults{CommandIdempotencyStore: marks, hide: map[tarodomain.UUID]int{}}
	b.sagas, err = p.CreateSagaStoreAdapter()
	must(t, err)
	b.projected, err = p.CreateProcessedEventStore()
	must(t, err)

	repos := tarodomain.NewRepositoryRegistry()
	must(t, tarodomain.RegisterRepository(repos, func(bus tarodomain.EventBus) tarodomain.Repository[*account] {
		return tarodomain.NewEventSourcedRepository(b.events, bus, newAccount)
	}))

	commands := tarodomain.NewCommandRegistry()
	must(t, tarodomain.RegisterCommand(commands, func(c tarodomain.CommandContext) tarodomain.CommandHandler[openAccount] {
		return tarodomain.CommandHandlerFunc[openAccount](func(ctx context.Context, m tarodomain.CommandMessage[openAccount]) error {
			return b.openAccount(ctx, c, m.Command)
		})
	}))
	must(t, tarodomain.RegisterCommand(commands, func(c tarodomain.CommandContext) tarodomain.CommandHandler[depositMoney] {
		return tarodomain.CommandHandlerFunc[depositMoney](func(ctx context.Context, m tarodomain.CommandMessage[depositMoney]) error {
			return b.deposit(ctx, c, m.Command)
		})
	}))
	must(t, tarodomain.RegisterCommand(commands, func(c tarodomain.CommandContext) tarodomain.CommandHandler[requestStatement] {
		return tarodomain.CommandHandlerFunc[requestStatement](func(ctx context.Context, m tarodomain.CommandMessage[requestStatement]) error {
			b.ran("RequestStatement")
			return b.change(ctx, c, m.Command.AccountID, statementRequested{AccountID: m.Command.AccountID})
		})
	}, tarodomain.CommandConsistency(tarodomain.ConsistencyEventual)))
	must(t, tarodomain.RegisterCommand(commands, func(c tarodomain.CommandContext) tarodomain.CommandHandler[withdrawMoney] {
		return tarodomain.CommandHandlerFunc[withdrawMoney](func(ctx context.Context, m tarodomain.CommandMessage[withdrawMoney]) error {
			return b.withdraw(ctx, c, m.Command)
		})
	}))
	must(t, tarodomain.RegisterCommand(commands, func(c tarodomain.CommandContext) tarodomain.CommandHandler[closeAccount] {
		return tarodomain.CommandHandlerFunc[closeAccount](func(ctx context.Context, m tarodomain.CommandMessage[closeAccount]) error {
			b.ran("CloseAccount")
			return b.change(ctx, c, m.Command.AccountID, bankAccountClosed(m.Command))
		})
	}))
	must(t, tarodomain.RegisterCommand(commands, func(c tarodomain.CommandContext) tarodomain.CommandHandler[adjustBalance] {
		return tarodomain.CommandHandlerFunc[adjustBalance](func(ctx context.Context, m tarodomain.CommandMessage[adjustBalance]) error {
			b.ran("AdjustBalance")
			return b.change(ctx, c, m.Command.AccountID, balanceAdjusted(m.Command))
		})
	}))
	b.registerTransfers(t, registry, repos, commands)

	checker := tarodomain.NewConcurrencyChecker(b.sleeper, tarodomain.ConcurrencyRandom(halfRandom{}))
	pipeline := func(mode tarodomain.ConsistencyMode, bus tarodomain.EventBus) *tarodomain.CommandPipeline {
		pl, err := tarodomain.NewCommandPipeline(tarodomain.PipelineConfig{
			Consistency:  mode,
			Bus:          bus,
			Commands:     commands,
			Repositories: repos,
			Idempotency:  b.idempotency,
			NewUnit:      p.CreateUnitOfWork,
			Checker:      checker,
			OnPublishError: func(context.Context, error) {
				// The flaky bus counts its failures itself.
			},
		})
		must(t, err)
		return pl
	}
	b.strong = pipeline(tarodomain.ConsistencyStrong, b.strongBus)
	b.eventual = pipeline(tarodomain.ConsistencyEventual, b.eventualBus)
	b.dispatcher, err = tarodomain.NewCommandDispatcher(tarodomain.ConsistencyStrong, b.strong, b.eventual)
	must(t, err)

	// The saga first, so a projection failure on the same event comes after
	// the saga's nested command.
	must(t, b.strongBus.Subscribe(handlerFunc{"OpeningBonus", b.openingBonus}))
	b.wireTransfers(t, checker)
	must(t, b.strongBus.Subscribe(handlerFunc{"Projection", b.project}))
	return b
}

// ctx returns a context that ends with the test or after bankTimeout.
func (b *bank) ctx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bankTimeout)
	t.Cleanup(cancel)
	return ctx
}

func (b *bank) ran(command string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.runs[command]++
}

// runsOf returns how many times the command's handler ran.
func (b *bank) runsOf(command string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.runs[command]
}

func (b *bank) openAccount(ctx context.Context, c tarodomain.CommandContext, cmd openAccount) error {
	b.ran("OpenAccount")
	repo, err := tarodomain.RepositoryFor[*account](c)
	if err != nil {
		return err
	}
	if _, found, err := repo.LoadOrNil(ctx, cmd.AccountID); err != nil {
		return err
	} else if found {
		return tarodomain.NewError(tarodomain.CodeAggregateAlreadyExists, "account exists")
	}
	a := newAccount(cmd.AccountID)
	if err := tarodomain.Raise(ctx, a, accountOpened(cmd)); err != nil {
		return err
	}
	return repo.Save(ctx, a)
}

func (b *bank) deposit(ctx context.Context, c tarodomain.CommandContext, cmd depositMoney) error {
	b.ran("Deposit")
	if cmd.Amount <= 0 {
		return tarodomain.NewDomainError("INVALID_AMOUNT", "a deposit must be positive")
	}
	repo, err := tarodomain.RepositoryFor[*account](c)
	if err != nil {
		return err
	}
	a, err := repo.Load(ctx, cmd.AccountID)
	if err != nil {
		return err
	}
	b.mu.Lock()
	rival := b.rivals > 0
	if rival {
		b.rivals--
	}
	b.mu.Unlock()
	if rival {
		// Another writer saves the account after this attempt loaded it.
		if err := b.change(ctx, c, cmd.AccountID, moneyDeposited{AccountID: cmd.AccountID, Amount: 1000}); err != nil {
			return err
		}
	}
	var e tarodomain.Event = moneyDeposited(cmd)
	if a.closed {
		e = depositRejected(cmd)
	}
	if err := tarodomain.Raise(ctx, a, e); err != nil {
		return err
	}
	return repo.Save(ctx, a)
}

// withdraw takes money out, or records a rejection when the balance is
// short.
func (b *bank) withdraw(ctx context.Context, c tarodomain.CommandContext, cmd withdrawMoney) error {
	b.ran("Withdraw")
	if cmd.Amount <= 0 {
		return tarodomain.NewDomainError("INVALID_AMOUNT", "a withdrawal must be positive")
	}
	repo, err := tarodomain.RepositoryFor[*account](c)
	if err != nil {
		return err
	}
	a, err := repo.Load(ctx, cmd.AccountID)
	if err != nil {
		return err
	}
	var e tarodomain.Event = moneyWithdrawn(cmd)
	if a.balance < cmd.Amount {
		e = withdrawalRejected(cmd)
	}
	if err := tarodomain.Raise(ctx, a, e); err != nil {
		return err
	}
	return repo.Save(ctx, a)
}

// change loads the account, raises the event on it and saves it.
func (b *bank) change(ctx context.Context, c tarodomain.CommandContext, id tarodomain.AggregateID, e tarodomain.Event) error {
	repo, err := tarodomain.RepositoryFor[*account](c)
	if err != nil {
		return err
	}
	a, err := repo.Load(ctx, id)
	if err != nil {
		return err
	}
	if err := tarodomain.Raise(ctx, a, e); err != nil {
		return err
	}
	return repo.Save(ctx, a)
}

// project is the strong read model. Its write is a processed-event mark in
// the provider's database, so it commits or rolls back with the command.
func (b *bank) project(ctx context.Context, e tarodomain.DomainEvent) error {
	if err := b.projected.MarkProcessed(ctx, "Projection", "", e.Envelope().ID); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failProjection == e.Name() {
		return tarodomain.NewInfrastructureError("READ_MODEL_DOWN", "the read model is down")
	}
	if e.Name() == "AccountOpened" && b.conflictProjection > 0 {
		b.conflictProjection--
		return tarodomain.NewError(tarodomain.CodeOptimisticConcurrency, "the read model row moved")
	}
	return nil
}

// projectedCount returns how many events the projection has committed.
func (b *bank) projectedCount(t *testing.T) int {
	t.Helper()
	n, err := b.projected.Count(context.Background(), "Projection", "")
	must(t, err)
	return n
}

const bonusSaga = "OpeningBonus"

// bonusCommandID is the ID of the deposit the saga dispatches for the
// account: derived from the account, so every attempt dispatches the same
// command.
func bonusCommandID(id tarodomain.AggregateID) tarodomain.UUID {
	return tarodomain.DerivedUUIDv7("bonus:"+id.String(), 0, testEpoch.UnixMilli())
}

// openingBonus is a two-step strong saga, written by hand: an account
// opened with a bonus saves the saga at version 1 and dispatches the bonus
// deposit; that deposit's event finds the saga, which must be the version
// the same unit of work saved, and completes it at version 2 (P18).
func (b *bank) openingBonus(ctx context.Context, e tarodomain.DomainEvent) error {
	ectx := tarodomain.WithExecutionContext(ctx, tarodomain.ExecutionContext{}.ForEvent(e.Envelope()))
	if opened, ok := tarodomain.EventAs[accountOpened](e); ok {
		if opened.Event.Bonus <= 0 {
			return nil
		}
		id := opened.Event.AccountID
		err := b.sagas.Save(ectx, tarodomain.SagaSaveInput{
			SagaID: id.UUID(), SagaType: bonusSaga, CorrelationID: e.Envelope().CorrelationID,
			State: json.RawMessage(`{}`), Status: tarodomain.SagaRunning, CurrentStep: "bonus-requested",
		})
		if err != nil {
			return err
		}
		cmd := tarodomain.NewCommandMessage(ectx, depositMoney{AccountID: id, Amount: opened.Event.Bonus}).
			WithID(bonusCommandID(id))
		_, err = b.dispatcher.Dispatch(ectx, tarodomain.Erase(cmd))
		return err
	}
	if deposited, ok := tarodomain.EventAs[moneyDeposited](e); ok {
		id := deposited.Event.AccountID
		saga, found, err := b.sagas.Load(ectx, bonusSaga, id.UUID())
		if err != nil || !found || saga.Status.IsTerminal() {
			return err
		}
		in := saga.SaveInput()
		in.Status, in.CurrentStep = tarodomain.SagaCompleted, "bonus-paid"
		return b.sagas.Save(ectx, in)
	}
	return nil
}

// balance replays the account's stream: 0 and false when it has none.
func (b *bank) balance(t *testing.T, id tarodomain.AggregateID) (int64, bool) {
	t.Helper()
	repo := tarodomain.NewEventSourcedRepository(b.events, b.strongBus, newAccount)
	a, found, err := repo.LoadOrNil(context.Background(), id)
	must(t, err)
	if !found {
		return 0, false
	}
	return a.balance, true
}

// stream returns the names of the events in the account's stream.
func (b *bank) stream(t *testing.T, id tarodomain.AggregateID) []string {
	t.Helper()
	events, err := b.events.LoadStream(context.Background(), tarodomain.StreamForAggregate("Account", id), 0, 0)
	must(t, err)
	var names []string
	for _, e := range events {
		names = append(names, e.Name())
	}
	return names
}

// marked reports whether the command ID has a mark.
func (b *bank) marked(t *testing.T, id tarodomain.UUID) bool {
	t.Helper()
	ok, err := b.idempotency.Exists(context.Background(), id)
	must(t, err)
	return ok
}

// open dispatches OpenAccount for a new account and returns its ID.
func (b *bank) open(t *testing.T, ctx context.Context) tarodomain.AggregateID {
	t.Helper()
	id := tarodomain.NewAggregateID()
	if _, err := b.dispatcher.Dispatch(ctx, command(ctx, openAccount{AccountID: id})); err != nil {
		t.Fatal(err)
	}
	return id
}

// command wraps c in a message with a new ID.
func command[C tarodomain.Command](ctx context.Context, c C) tarodomain.AnyCommand {
	return tarodomain.Erase(tarodomain.NewCommandMessage(ctx, c))
}

// handlerFunc is an event handler made of a function.
type handlerFunc struct {
	name string
	fn   func(context.Context, tarodomain.DomainEvent) error
}

func (h handlerFunc) Name() string { return h.name }
func (h handlerFunc) Handle(ctx context.Context, e tarodomain.DomainEvent) error {
	return h.fn(ctx, e)
}

// errCrash is a run dying: a panic nothing in the framework catches.
var errCrash = errors.New("the run crashed")

// flakyBus is the eventual bus: it records what it sends and whether a
// unit of work was active when it sent it, and fails or crashes on demand.
type flakyBus struct {
	mu        sync.Mutex
	fail      bool
	crash     bool
	failures  int
	inUnit    int
	published []tarodomain.DomainEvent
}

func (b *flakyBus) Name() string { return "eventual" }

func (b *flakyBus) PublishAll(ctx context.Context, events []tarodomain.DomainEvent) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.crash {
		b.crash = false
		panic(errCrash)
	}
	if _, ok := tarodomain.ActiveUnit(ctx); ok {
		b.inUnit++
	}
	if b.fail {
		b.failures++
		return tarodomain.NewInfrastructureError("QUEUE_DOWN", "the queue is down")
	}
	b.published = append(b.published, events...)
	return nil
}

func (b *flakyBus) set(fail, crash bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.fail, b.crash = fail, crash
}

// sent returns the IDs of the events sent, and how many were sent while a
// unit of work was active.
func (b *flakyBus) sent() ([]tarodomain.UUID, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return ids(b.published), b.inUnit
}

// markFaults wraps the command idempotency store. A hidden command's next
// check finds no mark, as a run that checked before another run's commit
// would; a mark can fail or crash.
type markFaults struct {
	tarodomain.CommandIdempotencyStore
	mu        sync.Mutex
	hide      map[tarodomain.UUID]int
	failMark  bool
	crashMark bool
}

func (m *markFaults) hideNextCheck(id tarodomain.UUID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hide[id]++
}

func (m *markFaults) GetResult(ctx context.Context, id tarodomain.UUID) (json.RawMessage, bool, error) {
	m.mu.Lock()
	hidden := m.hide[id] > 0
	if hidden {
		m.hide[id]--
	}
	m.mu.Unlock()
	if hidden {
		return nil, false, nil
	}
	return m.CommandIdempotencyStore.GetResult(ctx, id)
}

func (m *markFaults) MarkProcessed(ctx context.Context, id tarodomain.UUID, commandType, handlerName string, result json.RawMessage) error {
	m.mu.Lock()
	fail, crash := m.failMark, m.crashMark
	m.crashMark = false
	m.mu.Unlock()
	if crash {
		panic(errCrash)
	}
	if fail {
		return tarodomain.NewInfrastructureError("MARK_FAILED", "the mark was not written")
	}
	return m.CommandIdempotencyStore.MarkProcessed(ctx, id, commandType, handlerName, result)
}

// crashes runs f and reports whether it crashed with errCrash. Any other
// panic goes on.
func crashes(f func()) (crashed bool) {
	defer func() {
		if r := recover(); r != nil {
			if r != errCrash {
				panic(r)
			}
			crashed = true
		}
	}()
	f()
	return false
}

// sameAnswer fails unless the two results name the same command and events.
func sameAnswer(t *testing.T, got, want tarodomain.CommandDispatchResult) {
	t.Helper()
	if got.CommandID != want.CommandID || !slices.Equal(got.Events, want.Events) {
		t.Fatalf("answer %+v, want the command and events of %+v", got, want)
	}
}
