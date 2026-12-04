package tarodomain_test

import (
	"context"
	"sync"
	"testing"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
)

// The transfer fixture: the MoneyTransfer aggregate and TransferSaga, which
// moves money between two of the bank's accounts in three steps, and the
// bank harness's part that runs the saga in both consistency modes.
//
//	debit    Withdraw from the source       compensated by refundDebit
//	credit   Deposit to the target          compensated by reverseCredit
//	confirm  ConfirmTransfer on the transfer
//
// A short balance rejects the debit, a closed target rejects the credit,
// and a flagged transfer is rejected at confirm; each starts compensation.
// Compensations adjust balances, whose BalanceAdjusted events the saga
// doesn't route.

// moneyTransfer is the fixture's second aggregate.
type moneyTransfer struct {
	tarodomain.AggregateRoot
	id        tarodomain.AggregateID
	requested bool
	flagged   bool
}

func newMoneyTransfer(id tarodomain.AggregateID) *moneyTransfer { return &moneyTransfer{id: id} }

func (m *moneyTransfer) AggregateType() string               { return "MoneyTransfer" }
func (m *moneyTransfer) AggregateID() tarodomain.AggregateID { return m.id }
func (m *moneyTransfer) Apply(e tarodomain.Event) error {
	switch e := e.(type) {
	case transferRequested:
		m.requested, m.flagged = true, e.Flagged
	case transferConfirmed, transferRejected:
	default:
		return tarodomain.MissingEventHandler(e)
	}
	return nil
}

type transferRequested struct {
	TransferID tarodomain.AggregateID `json:"transferId"`
	From       tarodomain.AggregateID `json:"from"`
	To         tarodomain.AggregateID `json:"to"`
	Amount     int64                  `json:"amount"`
	// Flagged makes ConfirmTransfer reject the transfer.
	Flagged bool `json:"flagged,omitempty"`
}

func (transferRequested) EventName() string { return "TransferRequested" }

type transferConfirmed struct {
	TransferID tarodomain.AggregateID `json:"transferId"`
}

func (transferConfirmed) EventName() string { return "TransferConfirmed" }

type transferRejected struct {
	TransferID tarodomain.AggregateID `json:"transferId"`
}

func (transferRejected) EventName() string { return "TransferRejected" }

type transferMoney struct {
	TransferID tarodomain.AggregateID `json:"transferId"`
	From       tarodomain.AggregateID `json:"from"`
	To         tarodomain.AggregateID `json:"to"`
	Amount     int64                  `json:"amount"`
	Flagged    bool                   `json:"flagged,omitempty"`
}

func (transferMoney) CommandName() string { return "TransferMoney" }

type confirmTransfer struct {
	TransferID tarodomain.AggregateID `json:"transferId"`
}

func (confirmTransfer) CommandName() string { return "ConfirmTransfer" }

const transferSagaType = "TransferSaga"

type transferState struct {
	TransferID tarodomain.AggregateID `json:"transferId"`
	From       tarodomain.AggregateID `json:"from"`
	To         tarodomain.AggregateID `json:"to"`
	Amount     int64                  `json:"amount"`
}

type transferSaga struct{}

func (transferSaga) SagaType() string { return transferSagaType }

func (transferSaga) Routes(r *tarodomain.SagaRoutes[transferState]) {
	type (
		ctx      = tarodomain.SagaCtx[transferState]
		commands = []tarodomain.Command
	)
	r.Steps("debit", "credit", "confirm")
	tarodomain.StartsWhen(r, func(c *ctx, e tarodomain.Recorded[transferRequested]) (commands, error) {
		c.State = transferState{TransferID: e.Event.TransferID, From: e.Event.From, To: e.Event.To, Amount: e.Event.Amount}
		return commands{withdrawMoney{AccountID: e.Event.From, Amount: e.Event.Amount}}, nil
	})
	tarodomain.ContinueWhen(r, "debit", func(c *ctx, _ tarodomain.Recorded[moneyWithdrawn]) (commands, error) {
		c.RegisterCompensation("refundDebit")
		return commands{depositMoney{AccountID: c.State.To, Amount: c.State.Amount}}, nil
	})
	tarodomain.CompensateWhen(r, "debit", func(c *ctx, _ tarodomain.Recorded[withdrawalRejected]) (commands, error) {
		c.SetFailureReason("insufficient funds")
		return nil, nil
	})
	tarodomain.ContinueWhen(r, "credit", func(c *ctx, _ tarodomain.Recorded[moneyDeposited]) (commands, error) {
		c.RegisterCompensation("reverseCredit")
		return commands{confirmTransfer{TransferID: c.State.TransferID}}, nil
	})
	tarodomain.CompensateWhen(r, "credit", func(c *ctx, _ tarodomain.Recorded[depositRejected]) (commands, error) {
		c.SetFailureReason("credit rejected")
		return nil, nil
	})
	tarodomain.CompletedWhen(r, "confirm", func(*ctx, tarodomain.Recorded[transferConfirmed]) (commands, error) {
		return nil, nil
	})
	tarodomain.CompensateWhen(r, "confirm", func(c *ctx, _ tarodomain.Recorded[transferRejected]) (commands, error) {
		c.SetFailureReason("transfer rejected")
		return nil, nil
	})
	tarodomain.DefineCompensation(r, "refundDebit", func(s transferState) commands {
		return commands{adjustBalance{AccountID: s.From, Amount: s.Amount}}
	})
	tarodomain.DefineCompensation(r, "reverseCredit", func(s transferState) commands {
		return commands{adjustBalance{AccountID: s.To, Amount: -s.Amount}}
	})
}

// sagaDispatch is one command the saga sent, and the pipeline's answer.
type sagaDispatch struct {
	command tarodomain.AnyCommand
	status  tarodomain.CommandStatus
}

// transferHarness is the bank's TransferSaga: one handler subscribed to the
// strong bus, and one that deliver feeds with the eventual bus's events, as
// a queue consumer would. Both dispatch through a wrapper that records each
// answer and can crash or run a hook after a command commits.
type transferHarness struct {
	saga        *tarodomain.SagaDefinition[transferState]
	deadLetters tarodomain.DeadLetterStore
	// eventualDispatcher sends commands to the eventual pipeline by default.
	eventualDispatcher *tarodomain.CommandDispatcher
	strong             *tarodomain.SagaEventHandler[transferState]
	queue              *tarodomain.SagaEventHandler[transferState]
	// delivered counts the eventual bus's events the queue handler has
	// finished.
	delivered int

	mu         sync.Mutex
	dispatched []sagaDispatch
	// crashAfter, when set, crashes the saga's next dispatch of the command
	// of that name after the command has committed (or, nested in a unit of
	// work, run).
	crashAfter string
	// afterDispatch, when set, runs after each of the saga's dispatches.
	afterDispatch func(ctx context.Context, c tarodomain.AnyCommand)
}

func (b *bank) registerTransfers(t *testing.T, registry *tarodomain.EventRegistry, repos *tarodomain.RepositoryRegistry, commands *tarodomain.CommandRegistry) {
	t.Helper()
	must(t, tarodomain.RegisterEvent[transferRequested](registry))
	must(t, tarodomain.RegisterEvent[transferConfirmed](registry))
	must(t, tarodomain.RegisterEvent[transferRejected](registry))
	must(t, tarodomain.RegisterRepository(repos, func(bus tarodomain.EventBus) tarodomain.Repository[*moneyTransfer] {
		return tarodomain.NewEventSourcedRepository(b.events, bus, newMoneyTransfer)
	}))
	must(t, tarodomain.RegisterCommand(commands, func(c tarodomain.CommandContext) tarodomain.CommandHandler[transferMoney] {
		return tarodomain.CommandHandlerFunc[transferMoney](func(ctx context.Context, m tarodomain.CommandMessage[transferMoney]) error {
			b.ran("TransferMoney")
			repo, err := tarodomain.RepositoryFor[*moneyTransfer](c)
			if err != nil {
				return err
			}
			tr := newMoneyTransfer(m.Command.TransferID)
			if err := tarodomain.Raise(ctx, tr, transferRequested(m.Command)); err != nil {
				return err
			}
			return repo.Save(ctx, tr)
		})
	}))
	must(t, tarodomain.RegisterCommand(commands, func(c tarodomain.CommandContext) tarodomain.CommandHandler[confirmTransfer] {
		return tarodomain.CommandHandlerFunc[confirmTransfer](func(ctx context.Context, m tarodomain.CommandMessage[confirmTransfer]) error {
			b.ran("ConfirmTransfer")
			repo, err := tarodomain.RepositoryFor[*moneyTransfer](c)
			if err != nil {
				return err
			}
			tr, err := repo.Load(ctx, m.Command.TransferID)
			if err != nil {
				return err
			}
			var e tarodomain.Event = transferConfirmed(m.Command)
			if tr.flagged {
				e = transferRejected(m.Command)
			}
			if err := tarodomain.Raise(ctx, tr, e); err != nil {
				return err
			}
			return repo.Save(ctx, tr)
		})
	}))
}

func (b *bank) wireTransfers(t *testing.T, checker *tarodomain.ConcurrencyChecker) {
	t.Helper()
	tr := &b.transfers
	var err error
	tr.saga, err = tarodomain.NewSagaDefinition[transferState](transferSaga{})
	must(t, err)
	tr.deadLetters, err = b.provider.CreateDeadLetterStore()
	must(t, err)
	tr.eventualDispatcher, err = tarodomain.NewCommandDispatcher(tarodomain.ConsistencyEventual, b.strong, b.eventual)
	must(t, err)
	handler := func(d *tarodomain.CommandDispatcher) *tarodomain.SagaEventHandler[transferState] {
		h, err := tarodomain.NewSagaEventHandler(tr.saga, tarodomain.SagaEventHandlerConfig{
			Sagas: b.sagas, Processed: b.projected, DeadLetters: tr.deadLetters,
			Dispatch: tr.dispatchThrough(d), NewUnit: b.provider.CreateUnitOfWork, Checker: checker,
		})
		must(t, err)
		return h
	}
	tr.strong = handler(b.dispatcher)
	tr.queue = handler(tr.eventualDispatcher)
	must(t, b.strongBus.Subscribe(tr.strong))
}

func (tr *transferHarness) dispatchThrough(d *tarodomain.CommandDispatcher) tarodomain.SagaCommandDispatch {
	return func(ctx context.Context, c tarodomain.AnyCommand) error {
		r, err := d.Dispatch(ctx, c)
		if err != nil {
			return err
		}
		tr.mu.Lock()
		tr.dispatched = append(tr.dispatched, sagaDispatch{command: c, status: r.Status})
		crash := tr.crashAfter != "" && tr.crashAfter == c.Name()
		if crash {
			tr.crashAfter = ""
		}
		hook := tr.afterDispatch
		tr.mu.Unlock()
		if hook != nil {
			hook(ctx, c)
		}
		if crash {
			panic(errCrash)
		}
		return nil
	}
}

// sent returns what the saga dispatched, in order.
func (tr *transferHarness) sent() []sagaDispatch {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return append([]sagaDispatch(nil), tr.dispatched...)
}

// deliver hands the eventual bus's events, oldest first, to the queue
// handler until none is left. It stops at the first error and returns it;
// that event, like one whose handling crashed, is delivered again next time.
func (b *bank) deliver(ctx context.Context) error {
	tr := &b.transfers
	for {
		b.eventualBus.mu.Lock()
		if tr.delivered >= len(b.eventualBus.published) {
			b.eventualBus.mu.Unlock()
			return nil
		}
		e := b.eventualBus.published[tr.delivered]
		b.eventualBus.mu.Unlock()
		if err := tr.queue.Handle(ctx, e); err != nil {
			return err
		}
		tr.delivered++
	}
}

// fund opens an account with balance in it and returns its ID.
func (b *bank) fund(t *testing.T, ctx context.Context, balance int64) tarodomain.AggregateID {
	t.Helper()
	id := b.open(t, ctx)
	if balance > 0 {
		_, err := b.dispatcher.Dispatch(ctx, command(ctx, depositMoney{AccountID: id, Amount: balance}))
		must(t, err)
	}
	return id
}

// transfer sends TransferMoney through p and, on the eventual pipeline,
// delivers the events that follow. It returns the command, whose
// correlation ID is the saga's ID, and the first error.
func (b *bank) transfer(ctx context.Context, p *tarodomain.CommandPipeline, cmd transferMoney) (tarodomain.AnyCommand, tarodomain.CommandDispatchResult, error) {
	if cmd.TransferID.IsZero() {
		cmd.TransferID = tarodomain.NewAggregateID()
	}
	c := command(ctx, cmd)
	r, err := p.Dispatch(ctx, c)
	if err == nil && p == b.eventual {
		err = b.deliver(ctx)
	}
	return c, r, err
}

// saga returns the stored TransferSaga with the ID.
func (b *bank) saga(t *testing.T, id tarodomain.UUID) (tarodomain.SagaRecord, bool) {
	t.Helper()
	rec, found, err := b.sagas.Load(context.Background(), transferSagaType, id)
	must(t, err)
	return rec, found
}

// sagaMarks returns how many events the saga has marked.
func (b *bank) sagaMarks(t *testing.T, id tarodomain.UUID) int {
	t.Helper()
	n, err := b.projected.Count(context.Background(), transferSagaType, id.String())
	must(t, err)
	return n
}
