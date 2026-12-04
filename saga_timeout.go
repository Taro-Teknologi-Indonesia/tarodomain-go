package tarodomain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"
)

// SagaTimeoutFailureReason is the failure reason of a RUNNING saga with no
// SagaTimeout route that the timeout scheduler fails (§19.1).
const SagaTimeoutFailureReason = "timeout"

// SagaCompensationStuckReason is the failure reason of a saga the timeout
// scheduler gives up on (§19.1, P20): its compensation didn't finish within
// the compensation window, or failed with a non-retryable error. The steps
// it didn't undo stay in SagaRecord.Compensations.
const SagaCompensationStuckReason = "compensation-stuck"

// DefaultCompensationWindow is the shortest default compensation window
// (P20). A saga type that sets none gets the longer of this and twice its
// timeout.
const DefaultCompensationWindow = 24 * time.Hour

// DefaultSagaTimeoutBatchSize is how many timed-out sagas one scheduler run
// examines, unless SagaTimeoutBatchSize sets another number.
const DefaultSagaTimeoutBatchSize = 100

// SagaTimeout is the event a saga timeout delivers (§19.2). It is made by
// the SagaTimeoutScheduler and handed straight to the saga's
// SagaEventHandler: it is never stored, so it needn't be registered. A saga
// handles it with a CompensateWhen route whose step is "".
type SagaTimeout struct {
	SagaType string `json:"sagaType"`
	SagaID   UUID   `json:"sagaId"`
	// LastStep is the saga's current step when it timed out, or "".
	LastStep string `json:"lastStep,omitempty"`
	// SagaVersion is the version the scheduler's query read. The handler
	// claims the saga with it as the expected version (P12).
	SagaVersion int64 `json:"sagaVersion"`
}

// EventName returns SagaTimeoutEventName.
func (SagaTimeout) EventName() string { return SagaTimeoutEventName }

// SagaTimeoutEventID is the ID of the SagaTimeout for a saga last updated
// at updatedAt (design table): DerivedUUIDv7 of
// "<sagaType>/<sagaId>/timeout/<updatedAt in Unix ms>" with index 0, at
// updatedAt. Until the saga is written again, every run makes the same
// event, so a run that is retried dispatches the same command IDs.
func SagaTimeoutEventID(sagaType string, sagaID UUID, updatedAt time.Time) UUID {
	ms := updatedAt.UnixMilli()
	return DerivedUUIDv7(sagaType+"/"+sagaID.String()+"/timeout/"+strconv.FormatInt(ms, 10), 0, ms)
}

// NewSagaTimeoutEvent returns the SagaTimeout of a stored saga (§19.2): its
// type, ID, current step and version, with the saga ID as correlation ID, an
// ID from SagaTimeoutEventID, and the saga's UpdatedAt as OccurredAt. It has
// no cause.
func NewSagaTimeoutEvent(rec SagaRecord) (DomainEvent, error) {
	at := NormalizeTime(rec.UpdatedAt)
	return NewDomainEvent(EventEnvelope{
		ID:            SagaTimeoutEventID(rec.SagaType, rec.SagaID, at),
		CorrelationID: rec.SagaID,
		OccurredAt:    at,
	}, SagaTimeout{SagaType: rec.SagaType, SagaID: rec.SagaID, LastStep: rec.CurrentStep, SagaVersion: rec.Version})
}

// SagaCompensationStuck is the payload of a SAGA_COMPENSATION_STUCK dead
// letter (§19.1, P20): the saga given up on and the compensation steps still
// on its stack, oldest first. The saga keeps them too, in
// SagaRecord.Compensations, and SagaEventHandler.ReplayCompensationStuck
// runs them.
type SagaCompensationStuck struct {
	SagaType string   `json:"sagaType"`
	SagaID   UUID     `json:"sagaId"`
	Steps    []string `json:"steps"`
}

// TimeoutRun is what one SagaTimeoutScheduler run did.
type TimeoutRun struct {
	// Examined counts the timed-out sagas the query returned and the run
	// reached.
	Examined int
	// Handled counts the sagas whose SagaTimeout the handler handled.
	Handled int
	// Failed counts the sagas the run failed: a RUNNING saga with no
	// SagaTimeout route, and the sagas it gave up on (Stuck).
	Failed int
	// Stuck counts the sagas the run gave up on, failed with
	// SagaCompensationStuckReason and dead-lettered (P20). They are also
	// in Failed.
	Stuck int
	// RetryLater counts the sagas left as they were after a retryable
	// error. The next run finds them again if they are still timed out.
	RetryLater int
	// Dropped counts the sagas that had moved on since the query: a version
	// conflict, or a saga that had ended (P11, P12).
	Dropped int
}

// SagaTimeoutErrorHook receives each error a run leaves a saga with: rec is
// the saga as the query read it.
type SagaTimeoutErrorHook func(ctx context.Context, rec SagaRecord, err error)

// SagaTimeoutOption configures a SagaTimeoutScheduler.
type SagaTimeoutOption func(*sagaTimeoutConfig)

type sagaTimeoutConfig struct {
	batchSize int
	onError   SagaTimeoutErrorHook
}

// SagaTimeoutBatchSize sets how many timed-out sagas one run examines (the
// query's maxCount, §19.1). A value below 1 keeps the default,
// DefaultSagaTimeoutBatchSize.
func SagaTimeoutBatchSize(n int) SagaTimeoutOption {
	return func(c *sagaTimeoutConfig) {
		if n > 0 {
			c.batchSize = n
		}
	}
}

// OnSagaTimeoutError sets the hook that receives the errors a run logs. The
// default logs a warning with slog. A nil hook ignores them.
func OnSagaTimeoutError(hook SagaTimeoutErrorHook) SagaTimeoutOption {
	return func(c *sagaTimeoutConfig) { c.onError = hook }
}

// SagaTimeoutScheduler times out the sagas of one type (§19): those still
// RUNNING or COMPENSATING whose last write is older than the timeout. Each
// saga type has its own scheduler and timeout (§19.3). It is safe for
// concurrent use, and two runs that overlap are safe too: every write is
// versioned, so the run that writes second drops the saga.
type SagaTimeoutScheduler[S any] struct {
	handler   *SagaEventHandler[S]
	timeout   time.Duration
	window    time.Duration
	batchSize int
	onError   SagaTimeoutErrorHook
}

// NewSagaTimeoutScheduler returns the scheduler of the handler's saga type.
// A nil handler, a timeout that isn't positive, or a compensation window no
// longer than the timeout is INVALID_CONFIGURATION (§13.1, §29.1): the
// scheduler would give up on every compensating saga it found. So is a
// handler with no NewUnit: giving up writes the fail and the dead letter in
// one unit of work (§19.1, P20).
func NewSagaTimeoutScheduler[S any](handler *SagaEventHandler[S], timeout time.Duration, opts ...SagaTimeoutOption) (*SagaTimeoutScheduler[S], error) {
	if handler == nil {
		return nil, NewError(CodeInvalidConfiguration, "saga timeout scheduler needs a saga event handler")
	}
	if handler.newUnit == nil {
		return nil, NewError(CodeInvalidConfiguration,
			"saga timeout scheduler for "+handler.Name()+" needs a saga event handler with units of work (NewUnit)").
			WithContext("sagaType", handler.Name())
	}
	if timeout <= 0 {
		return nil, NewError(CodeInvalidConfiguration, "saga "+handler.Name()+" needs a positive timeout").
			WithContext("sagaType", handler.Name()).WithContext("timeout", timeout.String())
	}
	cfg := sagaTimeoutConfig{batchSize: DefaultSagaTimeoutBatchSize, onError: logSagaTimeoutError}
	for _, o := range opts {
		o(&cfg)
	}
	window := handler.def.compWindow
	if window == 0 {
		window = max(DefaultCompensationWindow, 2*timeout)
	}
	if window <= timeout {
		return nil, NewError(CodeInvalidConfiguration,
			fmt.Sprintf("saga %s has a compensation window of %s, no longer than its timeout of %s", handler.Name(), window, timeout)).
			WithContext("sagaType", handler.Name()).WithContext("timeout", timeout.String()).
			WithContext("compensationWindow", window.String())
	}
	return &SagaTimeoutScheduler[S]{
		handler: handler, timeout: timeout, window: window, batchSize: cfg.batchSize, onError: cfg.onError,
	}, nil
}

func logSagaTimeoutError(ctx context.Context, rec SagaRecord, err error) {
	slog.WarnContext(ctx, "saga timeout left the saga as it was",
		slog.String("sagaType", rec.SagaType), slog.String("sagaId", rec.SagaID.String()), slog.Any("error", err))
}

// SagaType returns the saga type the scheduler times out.
func (s *SagaTimeoutScheduler[S]) SagaType() string { return s.handler.Name() }

// Timeout returns how long a saga may go without a write.
func (s *SagaTimeoutScheduler[S]) Timeout() time.Duration { return s.timeout }

// CompensationWindow returns how long after its last write a COMPENSATING
// saga is still resumed: the saga type's, or the longer of
// DefaultCompensationWindow and twice the timeout (P20).
func (s *SagaTimeoutScheduler[S]) CompensationWindow() time.Duration { return s.window }

// Run times out the sagas last written before Now(ctx) minus the timeout,
// oldest first, at most the batch size of them (§19.1). Each keeps the
// version the query read:
//
//   - A RUNNING saga with a CompensateWhen route for SagaTimeout gets a
//     SagaTimeout (NewSagaTimeoutEvent) through its SagaEventHandler, which
//     claims it COMPENSATING at that version before it dispatches anything,
//     then compensates (P12).
//   - A RUNNING saga without one is failed with SagaTimeoutFailureReason, a
//     versioned write (P11). Its stack stays in its compensations, unrun.
//   - A COMPENSATING saga last written at least the compensation window
//     ago is given up on (below), without calling the handler (P20). Any
//     other gets a SagaTimeout, whether or not the route exists, and the
//     handler resumes its stack from the version the query read, with no
//     claim and without the route, so it is saved only when an entry pops.
//   - When the handling fails, the error goes to the error hook. A version
//     conflict or an ended saga drops the saga: it moved on. Any other
//     retryable error leaves it for the next run, which makes the same
//     event and command IDs. A non-retryable one gives up on it.
//
// Giving up reloads the saga, and if it is still active fails it with
// SagaCompensationStuckReason at the reloaded version, keeping the steps it
// didn't undo in its compensations, and writes a SAGA_COMPENSATION_STUCK
// dead letter: the saga type as handler, the SagaTimeout's ID (the one sent,
// or a new one when the handler wasn't called), the error, and a
// SagaCompensationStuck payload. The fail and the dead letter are one new
// unit of work, so a conflict or a failed write leaves neither. With no unit
// to be had, the run writes nothing and reports INVALID_CONFIGURATION.
//
// Run must not be called inside an active unit of work: that is
// INVALID_CONFIGURATION. Each saga's handling and give-up stand on their
// own, and the run goes on after one fails, so a shared unit would commit a
// pop saved before its dispatch failed (P18), and the compensation would be
// lost.
//
// The returned error is for a run that couldn't go on: it was called in a
// unit of work, the query failed, or the ctx was cancelled. The result
// counts what the run did until then.
func (s *SagaTimeoutScheduler[S]) Run(ctx context.Context) (TimeoutRun, error) {
	var run TimeoutRun
	if _, ok := ActiveUnit(ctx); ok {
		return run, NewError(CodeInvalidConfiguration,
			"saga timeout scheduler for "+s.handler.Name()+" runs outside any unit of work; each saga gets its own").
			WithContext("sagaType", s.handler.Name())
	}
	h := s.handler
	now := Now(ctx)
	recs, err := h.sagas.LoadTimedOut(ctx, now.Add(-s.timeout), SagaQuery{SagaType: h.def.sagaType, Limit: s.batchSize})
	if err != nil {
		return run, err
	}
	_, routed := h.def.routes[SagaTimeoutEventName][HandlerCompensateWhen]
	for _, rec := range recs {
		if err := ctx.Err(); err != nil {
			return run, err
		}
		if rec.SagaType != h.def.sagaType || !rec.Status.IsActive() {
			continue
		}
		run.Examined++
		switch {
		case rec.Status == SagaCompensating && now.Sub(rec.UpdatedAt) >= s.window:
			err = s.giveUp(ctx, &run, rec, SagaTimeoutEventID(rec.SagaType, rec.SagaID, rec.UpdatedAt),
				NewError(CodeSagaCompensationStuck,
					fmt.Sprintf("saga %s %s has been compensating for longer than its compensation window, %s",
						rec.SagaType, rec.SagaID, s.window)))
		case rec.Status == SagaRunning && !routed:
			err = s.fail(ctx, &run, rec)
		default:
			err = s.handle(ctx, &run, rec)
		}
		if err != nil {
			return run, err
		}
	}
	return run, nil
}

// handle delivers the saga's SagaTimeout and counts the outcome. It returns
// only a cancellation.
func (s *SagaTimeoutScheduler[S]) handle(ctx context.Context, run *TimeoutRun, rec SagaRecord) error {
	event, err := NewSagaTimeoutEvent(rec)
	if err == nil {
		err = s.handler.Handle(ctx, event)
	}
	switch {
	case err == nil:
		run.Handled++
		return nil
	case isCancellation(err):
		return err
	}
	s.report(ctx, rec, err)
	switch {
	case movedOn(err):
		run.Dropped++
		return nil
	case ShouldRetry(err):
		run.RetryLater++
		return nil
	}
	return s.giveUp(ctx, run, rec, event.Envelope().ID, err)
}

// giveUp fails a saga whose compensation is stuck and dead-letters it under
// the SagaTimeout eventID (P20), after cause. It returns only a
// cancellation.
func (s *SagaTimeoutScheduler[S]) giveUp(ctx context.Context, run *TimeoutRun, rec SagaRecord, eventID UUID, cause error) error {
	h := s.handler
	err := s.inUnit(ctx, func(ctx context.Context) error {
		cur, found, err := h.sagas.Load(ctx, rec.SagaType, rec.SagaID)
		if err != nil {
			return err
		}
		if !found || !cur.Status.IsActive() {
			return errSagaMovedOn
		}
		if err := h.sagas.Fail(ctx, cur.SagaType, cur.SagaID, SagaCompensationStuckReason, cur.Version); err != nil {
			return err
		}
		data, err := json.Marshal(SagaCompensationStuck{SagaType: cur.SagaType, SagaID: cur.SagaID, Steps: cur.Compensations})
		if err != nil {
			return err
		}
		_, err = h.deadLetters.Write(ctx, DeadLetterInput{
			HandlerName: h.Name(), EventID: eventID, EventType: SagaTimeoutEventName, EventData: data,
			CorrelationID: cur.SagaID, ErrorCode: string(CodeSagaCompensationStuck), ErrorMessage: cause.Error(),
			Attempts: 1,
		})
		return err
	})
	switch {
	case err == nil:
		run.Failed++
		run.Stuck++
		return nil
	case isCancellation(err):
		return err
	case errors.Is(err, errSagaMovedOn):
		run.Dropped++
		return nil
	}
	s.report(ctx, rec, err)
	if movedOn(err) {
		run.Dropped++
	} else {
		run.RetryLater++
	}
	return nil
}

// inUnit runs work in a new unit of work from the handler. Unlike
// SagaEventHandler.oneWrite it never runs work without one.
func (s *SagaTimeoutScheduler[S]) inUnit(ctx context.Context, work func(context.Context) error) error {
	if s.handler.newUnit != nil {
		if u := s.handler.newUnit(); u != nil {
			return ExecuteInUnit(ctx, u, work)
		}
	}
	return NewError(CodeInvalidConfiguration,
		"saga "+s.handler.Name()+" can't give up on a saga without a unit of work for the fail and the dead letter").
		WithContext("sagaType", s.handler.Name())
}

// errSagaMovedOn ends a give-up whose reload found the saga ended.
var errSagaMovedOn = errors.New("tarodomain: saga ended before the timeout gave up on it")

// fail ends a RUNNING saga with no SagaTimeout route FAILED at the version
// the query read (P11), and counts the outcome. It returns only a
// cancellation.
func (s *SagaTimeoutScheduler[S]) fail(ctx context.Context, run *TimeoutRun, rec SagaRecord) error {
	err := s.handler.sagas.Fail(ctx, rec.SagaType, rec.SagaID, SagaTimeoutFailureReason, rec.Version)
	switch {
	case err == nil:
		run.Failed++
		return nil
	case isCancellation(err):
		return err
	}
	s.report(ctx, rec, err)
	if movedOn(err) {
		run.Dropped++
	} else {
		run.RetryLater++
	}
	return nil
}

func (s *SagaTimeoutScheduler[S]) report(ctx context.Context, rec SagaRecord, err error) {
	if s.onError != nil {
		s.onError(ctx, rec, err)
	}
}

// movedOn reports whether err says the saga changed after the query: a
// version conflict, or a saga that has ended.
func movedOn(err error) bool {
	return errors.Is(err, ErrCode(CodeOptimisticConcurrency)) || errors.Is(err, ErrCode(CodeSagaAlreadyCompleted))
}
