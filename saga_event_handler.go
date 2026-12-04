package tarodomain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
)

// SagaCommandDispatch sends one command a saga returned. A command already
// processed (a duplicate, §14.1) is a success. The rebuilder passes one that
// discards every command, so a replayed saga has no side effects.
type SagaCommandDispatch func(ctx context.Context, command AnyCommand) error

// DispatchSagaCommandsThrough returns a SagaCommandDispatch that runs each
// command through the dispatcher. A duplicate answer is a success.
func DispatchSagaCommandsThrough(d *CommandDispatcher) SagaCommandDispatch {
	return func(ctx context.Context, command AnyCommand) error {
		_, err := d.Dispatch(ctx, command)
		return err
	}
}

// DiscardSagaCommands is a SagaCommandDispatch that sends nothing.
func DiscardSagaCommands(context.Context, AnyCommand) error { return nil }

// SagaEventHandlerConfig is what a SagaEventHandler is built from.
type SagaEventHandlerConfig struct {
	// Sagas stores the saga records (§9.1).
	Sagas SagaStoreAdapter
	// Processed holds the processed-event marks. A saga's are kept under
	// its type as handler name and its ID as instance (§14.2).
	Processed ProcessedEventStore
	// DeadLetters receives early events whose window has passed (P19).
	DeadLetters DeadLetterStore
	// Dispatch sends the commands the saga returns.
	Dispatch SagaCommandDispatch
	// NewUnit returns a new, inactive unit of work, such as a provider's
	// CreateUnitOfWork, for the write that finishes an event outside an
	// active unit (P10). A nil function, or one that returns nil, makes the
	// save and the mark two writes; a versioned save still keeps a second
	// run of the event from applying it twice, except across a crash
	// between them.
	NewUnit func() UnitOfWork
	// Checker reloads and handles the event again after a version conflict
	// (§13.3, P1). Inside an active unit it runs once and the conflict goes
	// up (P16).
	Checker *ConcurrencyChecker
}

// SagaEventHandler runs a saga type as an EventHandler (§13.3). Its name is
// the saga type. It is safe for concurrent use; the store's versioned save
// decides between two runs on one saga.
//
// For each event it checks the mark, loads the saga named by the event's
// correlation ID (§13.4), starts one for a StartsWhen event, checks that the
// event isn't early (P9), handles it, and then dispatches the commands and
// finishes the event with one write: the versioned save and the mark (P10).
// Outside a unit of work it dispatches first, so a failed dispatch saves
// nothing; inside one it saves first (P18). A conflict reloads the saga and
// runs again (P1). A compensation pops, dispatches and saves one stack entry
// at a time, and only the last save carries the mark (P7).
//
// More rules:
//
//   - An event for a completed or failed saga that the saga doesn't handle,
//     or handles only to refuse (SAGA_ALREADY_COMPLETED), is marked and
//     skipped. A late step of a failed saga dispatches its undo commands and
//     is marked; the saga is not saved (P14).
//   - An event an active saga has no route for is skipped without a write,
//     so it doesn't push back the saga's timeout.
//   - Only a RUNNING saga has early events. Once compensating or failed, an
//     event of a later step is a late step (P13, P14).
//   - An early event outside a unit of work is the retryable
//     SAGA_EVENT_EARLY until the saga type's early event window has passed
//     since its OccurredAt; then it is dead-lettered and acknowledged,
//     unmarked (P19). Inside a unit of work it is always the error.
//   - An event for a saga already being handled in the same call chain
//     (carried by the ctx) waits in a mailbox and is handled once that saga
//     has finished its event. If that handling fails, the waiting events
//     are dropped: the failure reaches the publisher, and catch-up delivers
//     them again.
//   - A SagaTimeout (§19.2) has no mark and isn't retried on a conflict.
//     For a RUNNING saga the handler first claims it: a save as
//     COMPENSATING, expecting the event's SagaVersion, that dispatches
//     nothing. Only then does it compensate (P12). A COMPENSATING saga
//     resumes popping its stack (P20). A saga at another version is a
//     conflict, an ended one SAGA_ALREADY_COMPLETED; both go to the
//     scheduler.
type SagaEventHandler[S any] struct {
	def         *SagaDefinition[S]
	sagas       SagaStoreAdapter
	processed   ProcessedEventStore
	deadLetters DeadLetterStore
	dispatch    SagaCommandDispatch
	newUnit     func() UnitOfWork
	checker     *ConcurrencyChecker
}

// NewSagaEventHandler returns the handler of the saga type. A nil
// definition, or a missing store, dispatch or checker, is
// INVALID_CONFIGURATION.
func NewSagaEventHandler[S any](def *SagaDefinition[S], cfg SagaEventHandlerConfig) (*SagaEventHandler[S], error) {
	if def == nil {
		return nil, NewError(CodeInvalidConfiguration, "saga event handler needs a saga definition")
	}
	missing := func(what string) error {
		return NewError(CodeInvalidConfiguration, "saga event handler for "+def.sagaType+" needs "+what).
			WithContext("sagaType", def.sagaType)
	}
	switch {
	case cfg.Sagas == nil:
		return nil, missing("a saga store")
	case cfg.Processed == nil:
		return nil, missing("a processed event store")
	case cfg.DeadLetters == nil:
		return nil, missing("a dead letter store")
	case cfg.Dispatch == nil:
		return nil, missing("a command dispatch")
	case cfg.Checker == nil:
		return nil, missing("a concurrency checker")
	}
	return &SagaEventHandler[S]{
		def: def, sagas: cfg.Sagas, processed: cfg.Processed, deadLetters: cfg.DeadLetters,
		dispatch: cfg.Dispatch, newUnit: cfg.NewUnit, checker: cfg.Checker,
	}, nil
}

// Name returns the saga type.
func (h *SagaEventHandler[S]) Name() string { return h.def.sagaType }

// Definition returns the saga type's definition.
func (h *SagaEventHandler[S]) Definition() *SagaDefinition[S] { return h.def }

// Handle handles one event for the saga named by its correlation ID. An
// event with no correlation ID belongs to no saga and is skipped.
func (h *SagaEventHandler[S]) Handle(ctx context.Context, event DomainEvent) error {
	sagaID := event.Envelope().CorrelationID
	if sagaID.IsZero() {
		return nil
	}
	mb, ok := ctx.Value(sagaMailboxKey{}).(*sagaMailbox)
	if !ok {
		mb = &sagaMailbox{busy: map[sagaKey][]DomainEvent{}}
		ctx = context.WithValue(ctx, sagaMailboxKey{}, mb)
	}
	key := sagaKey{sagaType: h.def.sagaType, sagaID: sagaID}
	if mb.waitIfBusy(key, event) {
		return nil
	}
	err := h.handleEvent(ctx, event)
	for err == nil {
		next, ok := mb.next(key)
		if !ok {
			return nil
		}
		err = h.handleEvent(ctx, next)
	}
	mb.release(key)
	return err
}

// errSagaEventRepeat ends an attempt whose event another run has marked.
var errSagaEventRepeat = errors.New("tarodomain: saga event already processed")

func (h *SagaEventHandler[S]) handleEvent(ctx context.Context, event DomainEvent) error {
	if event.Name() == SagaTimeoutEventName {
		_, inUnit := ActiveUnit(ctx)
		return h.timeout(ctx, event, inUnit)
	}
	err := h.checker.WithRetry(ctx, func(ctx context.Context) error {
		_, inUnit := ActiveUnit(ctx)
		return h.attempt(ctx, event, inUnit)
	})
	if errors.Is(err, errSagaEventRepeat) {
		return nil
	}
	return err
}

// attempt runs steps 1–7 of §13.3 once, on the saga as now stored.
func (h *SagaEventHandler[S]) attempt(ctx context.Context, event DomainEvent, inUnit bool) error {
	env := event.Envelope()
	sagaID, name := env.CorrelationID, event.Name()

	marked, err := h.processed.Exists(ctx, h.def.sagaType, sagaID.String(), env.ID)
	if err != nil || marked {
		return err
	}

	rec, found, err := h.sagas.Load(ctx, h.def.sagaType, sagaID)
	if err != nil {
		return err
	}
	var saga *SagaInstance[S]
	if found {
		if saga, err = h.def.Restore(rec); err != nil {
			return err
		}
	} else {
		if !h.def.Starts(name) {
			return nil
		}
		saga = h.def.New()
	}
	ended := saga.status == SagaStateCompleted || saga.status == SagaStateFailed

	if len(h.def.routes[name]) == 0 {
		if ended {
			return h.markOnly(ctx, event, nil, inUnit)
		}
		return nil
	}

	if saga.status == SagaStateRunning {
		if step, ok := h.def.StepOf(name); ok {
			n, c := slices.Index(h.def.steps, step), slices.Index(h.def.steps, saga.currentStep)
			if n > c+1 {
				return h.early(ctx, event, saga, step, inUnit)
			}
		}
	}

	cmds, err := saga.Handle(event)
	if err != nil {
		if ended && errors.Is(err, ErrCode(CodeSagaAlreadyCompleted)) {
			return h.markOnly(ctx, event, nil, inUnit)
		}
		return err
	}
	if ended {
		// A late step of a failed saga (P14): undo it, leave the saga.
		return h.markOnly(ctx, event, cmds, inUnit)
	}

	if saga.status != SagaStateCompensating {
		return h.step(ctx, cmds, inUnit, func(ctx context.Context) error {
			return h.finish(ctx, saga, env.ID, true)
		})
	}
	return h.compensate(ctx, saga, cmds, env, inUnit, true)
}

// compensate pops a COMPENSATING saga's stack (P7): one stack entry per
// save. The handler's own commands go with the first entry; the save that
// ends the saga FAILED finishes the event, and with mark carries its mark.
func (h *SagaEventHandler[S]) compensate(ctx context.Context, saga *SagaInstance[S], cmds []AnyCommand, env EventEnvelope, inUnit, mark bool) error {
	for saga.status == SagaStateCompensating {
		entry, err := saga.PopCompensation(env)
		if err != nil {
			return err
		}
		batch := slices.Concat(cmds, entry)
		cmds = nil
		last := saga.status != SagaStateCompensating
		if err := h.step(ctx, batch, inUnit, func(ctx context.Context) error {
			return h.finish(ctx, saga, env.ID, mark && last)
		}); err != nil {
			return err
		}
	}
	return nil
}

// ReplayCompensationStuck replays a SAGA_COMPENSATION_STUCK dead letter of
// this saga type (§21.2, P20): it runs the compensation steps still on the
// saga's stack, newest first, each dispatched and its pop saved with a
// versioned save, outside a unit of work in that order and inside one the
// other way round (P18). The saga stays FAILED. The commands keep the IDs of
// their stack entries (P8), so a step dispatched before it got stuck is a
// duplicate. When the stack is empty the entry is deleted. On an error the
// entry stays, and the steps that ran are off the stack.
//
// An entry of another type or code is INVALID_CONFIGURATION; a missing saga
// SAGA_NOT_STARTED; one that isn't FAILED INVALID_SAGA_TRANSITION.
func (h *SagaEventHandler[S]) ReplayCompensationStuck(ctx context.Context, entry DeadLetterEntry) error {
	if entry.HandlerName != h.Name() || entry.ErrorCode != string(CodeSagaCompensationStuck) {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("dead letter %d is a %s of %s, not a %s of %s", entry.ID, entry.ErrorCode, entry.HandlerName,
				CodeSagaCompensationStuck, h.Name())).
			WithContext("sagaType", h.Name()).WithContext("deadLetterId", entry.ID)
	}
	var stuck SagaCompensationStuck
	if err := json.Unmarshal(entry.EventData, &stuck); err != nil {
		return NewError(CodeSerializationError, "invalid SAGA_COMPENSATION_STUCK payload").
			WithContext("deadLetterId", entry.ID).WithCause(err)
	}
	rec, found, err := h.sagas.Load(ctx, h.def.sagaType, stuck.SagaID)
	if err != nil {
		return err
	}
	if !found {
		return NewError(CodeSagaNotStarted, "saga "+h.def.sagaType+" "+stuck.SagaID.String()+" doesn't exist").
			WithContext("sagaType", h.def.sagaType).WithContext("sagaId", stuck.SagaID.String())
	}
	saga, err := h.def.Restore(rec)
	if err != nil {
		return err
	}
	_, inUnit := ActiveUnit(ctx)
	cause := EventEnvelope{ID: entry.EventID, CorrelationID: stuck.SagaID, OccurredAt: Now(ctx)}
	for len(saga.Compensations()) > 0 {
		cmds, err := saga.popStuck(cause)
		if err != nil {
			return err
		}
		if err := h.step(ctx, cmds, inUnit, func(ctx context.Context) error {
			return h.finish(ctx, saga, UUID{}, false)
		}); err != nil {
			return err
		}
	}
	if saga.status != SagaStateFailed {
		return NewError(CodeInvalidSagaTransition, "saga "+h.def.sagaType+" "+stuck.SagaID.String()+" isn't failed").
			WithContext("sagaType", h.def.sagaType).WithContext("sagaId", stuck.SagaID.String()).
			WithContext("state", string(saga.status))
	}
	return h.deadLetters.Delete(ctx, entry.ID)
}

// timeout handles a SagaTimeout (§13.3, §19.1). The saga must still be at
// the version the scheduler's query read. Nothing is retried here: a
// conflict means the saga moved on, and goes to the scheduler.
//
// A RUNNING saga runs its CompensateWhen route for SagaTimeout, then is
// claimed, saved COMPENSATING at that version, before any dispatch, so a
// late event that races it conflicts and finds it compensating (P12).
//
// A COMPENSATING saga resumes (P20): the stack pops on, one entry per save,
// with no claim and without the route. Running the route again would send
// its commands again under new IDs, since each run's SagaTimeout has its
// own; the entries' commands keep theirs (P8). There is no claim because a
// compensating saga can't complete, and a claim would move UpdatedAt on, so
// a saga that keeps failing would never pass its compensation window.
func (h *SagaEventHandler[S]) timeout(ctx context.Context, event DomainEvent, inUnit bool) error {
	rec, ok := EventAs[SagaTimeout](event)
	if !ok {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("event %s has payload type %T, not tarodomain.SagaTimeout", event.Name(), event.Payload())).
			WithContext("sagaType", h.def.sagaType).WithContext("eventId", event.Envelope().ID.String())
	}
	t := rec.Event
	stored, found, err := h.sagas.Load(ctx, h.def.sagaType, t.SagaID)
	if err != nil {
		return err
	}
	if !found {
		return NewError(CodeSagaNotStarted, "saga "+h.def.sagaType+" "+t.SagaID.String()+" doesn't exist").
			WithContext("sagaType", h.def.sagaType).WithContext("sagaId", t.SagaID.String())
	}
	if stored.Version != t.SagaVersion {
		return SagaVersionConflict(h.def.sagaType, t.SagaID, t.SagaVersion, stored.Version)
	}
	saga, err := h.def.Restore(stored)
	if err != nil {
		return err
	}
	switch saga.status {
	case SagaStateCompensating:
		return h.compensate(ctx, saga, nil, event.Envelope(), inUnit, false)
	case SagaStateCompleted, SagaStateFailed:
		return NewError(CodeSagaAlreadyCompleted, "saga "+h.def.sagaType+" "+t.SagaID.String()+" has ended").
			WithContext("sagaType", h.def.sagaType).WithContext("sagaId", t.SagaID.String())
	}
	if _, ok := h.def.routes[SagaTimeoutEventName][HandlerCompensateWhen]; !ok {
		return NewError(CodeInvalidConfiguration, "saga "+h.def.sagaType+" has no CompensateWhen route for SagaTimeout").
			WithContext("sagaType", h.def.sagaType)
	}
	cmds, err := saga.Handle(event)
	if err != nil {
		return err
	}
	if saga.status != SagaStateCompensating {
		return NewError(CodeInvalidSagaTransition, "a SagaTimeout left saga "+h.def.sagaType+" "+string(saga.status)).
			WithContext("sagaType", h.def.sagaType).WithContext("sagaId", t.SagaID.String()).
			WithContext("state", string(saga.status))
	}
	if err := h.finish(ctx, saga, UUID{}, false); err != nil {
		return err
	}
	return h.compensate(ctx, saga, cmds, event.Envelope(), inUnit, false)
}

// step dispatches cmds and runs write: dispatch first outside a unit of
// work, write first inside one (§13.3, P18).
func (h *SagaEventHandler[S]) step(ctx context.Context, cmds []AnyCommand, inUnit bool, write func(context.Context) error) error {
	if inUnit {
		if err := write(ctx); err != nil {
			return err
		}
		return h.dispatchAll(ctx, cmds)
	}
	if err := h.dispatchAll(ctx, cmds); err != nil {
		return err
	}
	return write(ctx)
}

func (h *SagaEventHandler[S]) dispatchAll(ctx context.Context, cmds []AnyCommand) error {
	for _, c := range cmds {
		if err := h.dispatch(ctx, c); err != nil {
			return err
		}
	}
	return nil
}

// finish saves the saga, versioned, and with mark also marks the event, in
// one write (P10). A mark another run already wrote makes the attempt a
// repeat, and nothing is saved.
func (h *SagaEventHandler[S]) finish(ctx context.Context, saga *SagaInstance[S], eventID UUID, mark bool) error {
	in, err := saga.ToSaveInput()
	if err != nil {
		return err
	}
	instance := saga.sagaID.String()
	err = h.oneWrite(ctx, func(ctx context.Context) error {
		if mark {
			if err := h.checkUnmarked(ctx, instance, eventID); err != nil {
				return err
			}
		}
		if err := h.sagas.Save(ctx, in); err != nil {
			return err
		}
		if mark {
			return h.processed.MarkProcessed(ctx, h.def.sagaType, instance, eventID)
		}
		return nil
	})
	if err != nil {
		return err
	}
	saga.MarkSaved(Now(ctx))
	return nil
}

// markOnly dispatches cmds and marks the event, leaving the saga as stored.
func (h *SagaEventHandler[S]) markOnly(ctx context.Context, event DomainEvent, cmds []AnyCommand, inUnit bool) error {
	env := event.Envelope()
	instance := env.CorrelationID.String()
	return h.step(ctx, cmds, inUnit, func(ctx context.Context) error {
		return h.oneWrite(ctx, func(ctx context.Context) error {
			if err := h.checkUnmarked(ctx, instance, env.ID); err != nil {
				return err
			}
			return h.processed.MarkProcessed(ctx, h.def.sagaType, instance, env.ID)
		})
	})
}

// checkUnmarked is the mark's key check, read inside the write: the mark is
// a plain insert there (§13.3). Two runs that both pass it also both save
// the saga at the version they loaded, so the second save conflicts and its
// retry finds the mark.
func (h *SagaEventHandler[S]) checkUnmarked(ctx context.Context, instance string, eventID UUID) error {
	marked, err := h.processed.Exists(ctx, h.def.sagaType, instance, eventID)
	if err != nil {
		return err
	}
	if marked {
		return errSagaEventRepeat
	}
	return nil
}

// oneWrite runs work in the active unit of work, else in a new one, else
// directly.
func (h *SagaEventHandler[S]) oneWrite(ctx context.Context, work func(context.Context) error) error {
	if _, ok := ActiveUnit(ctx); ok {
		return work(ctx)
	}
	if h.newUnit != nil {
		if u := h.newUnit(); u != nil {
			return ExecuteInUnit(ctx, u, work)
		}
	}
	return work(ctx)
}

// early handles an event whose step is more than one past the saga's
// current step (P9, P19).
func (h *SagaEventHandler[S]) early(ctx context.Context, event DomainEvent, saga *SagaInstance[S], step string, inUnit bool) error {
	env := event.Envelope()
	e := NewError(CodeSagaEventEarly,
		fmt.Sprintf("event %s reports on step %q of saga %s, which is at step %q", event.Name(), step, h.def.sagaType, saga.currentStep)).
		WithContext("sagaType", h.def.sagaType).WithContext("sagaId", saga.sagaID.String()).
		WithContext("eventStep", step).WithContext("currentStep", saga.currentStep).
		WithContext("eventId", env.ID.String())
	if inUnit || Now(ctx).Sub(env.OccurredAt) < h.def.earlyWindow {
		return e
	}
	ser, err := event.Serialize()
	if err != nil {
		return err
	}
	_, err = h.deadLetters.Write(ctx, DeadLetterInput{
		HandlerName: h.def.sagaType, EventID: env.ID, EventType: event.Name(), EventData: ser.Data,
		CorrelationID: env.CorrelationID, ErrorCode: string(CodeSagaEventEarly), ErrorMessage: e.Message,
		Attempts: 1,
	})
	return err
}

type sagaMailboxKey struct{}

type sagaKey struct {
	sagaType string
	sagaID   UUID
}

// sagaMailbox holds, per saga being handled in one call chain, the events
// that reached it meanwhile (design table: per-saga mailbox).
type sagaMailbox struct {
	mu   sync.Mutex
	busy map[sagaKey][]DomainEvent
}

// waitIfBusy queues the event and reports true if the saga is being
// handled; otherwise it marks the saga busy and reports false.
func (m *sagaMailbox) waitIfBusy(k sagaKey, e DomainEvent) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if q, ok := m.busy[k]; ok {
		m.busy[k] = append(q, e)
		return true
	}
	m.busy[k] = nil
	return false
}

// next takes the oldest waiting event, or, with none, releases the saga.
func (m *sagaMailbox) next(k sagaKey) (DomainEvent, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q := m.busy[k]
	if len(q) == 0 {
		delete(m.busy, k)
		return DomainEvent{}, false
	}
	m.busy[k] = q[1:]
	return q[0], true
}

// release frees the saga and drops its waiting events.
func (m *sagaMailbox) release(k sagaKey) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.busy, k)
}
