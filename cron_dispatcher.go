package tarodomain

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// DefaultCatchUpBatchSize is how many events one CatchUp reads by default.
const DefaultCatchUpBatchSize = 100

// CatchUpResult is what one CatchUp pass over a subscription did.
type CatchUpResult struct {
	// Processed counts the events the handler took.
	Processed int
	// DeadLettered counts the events quarantined and stepped past: unreadable
	// ones, non-retryable failures, and retryable ones past CatchUpMaxAttempts.
	DeadLettered int
	// HasMore is true when events remain after the pass: the batch was full
	// and another event follows it, or the pass stopped at a failure.
	HasMore bool
	// Failed is true when a retryable error stopped the pass at FailedEventID;
	// the next run starts there again.
	Failed bool
	// FailedEventID is the event the pass stopped at, when Failed.
	FailedEventID UUID
	// Err is the handler's error, when Failed.
	Err error
}

// CronOption configures a CronDispatcher.
type CronOption func(*cronOptions)

type cronOptions struct {
	newUnit     func() UnitOfWork
	maxAttempts int
	batchSize   int
}

// CatchUpUnitsOfWork runs each event's handler and the cursor's move in one
// unit of work from newUnit, so they commit together; a dead letter and the
// move past it do too. Without it they are separate writes, and a crash
// between them delivers the event again.
func CatchUpUnitsOfWork(newUnit func() UnitOfWork) CronOption {
	return func(o *cronOptions) { o.newUnit = newUnit }
}

// CatchUpMaxAttempts dead-letters an event once a retryable error has failed
// it n times, and moves past it (design table). By default, or with n of 0 or
// less, a retryable error is retried on every run, forever (§18.3).
func CatchUpMaxAttempts(n int) CronOption {
	return func(o *cronOptions) { o.maxAttempts = n }
}

// CatchUpBatchSize sets how many events one CatchUp reads; the default is
// DefaultCatchUpBatchSize. A size of 0 or less keeps the default.
func CatchUpBatchSize(n int) CronOption {
	return func(o *cronOptions) {
		if n > 0 {
			o.batchSize = n
		}
	}
}

// CronDispatcher is pull-based catch-up (§18.3): for each subscription it
// reads the events after the cursor, hands them to the subscription's
// handler one at a time, and moves the cursor past each.
//
// Events are read raw and deserialized one at a time, so an event that can't
// be read is dead-lettered and stepped past instead of blocking the batch. A
// retryable error stops the subscription at that event until the next run and
// counts an attempt; a non-retryable one is dead-lettered and stepped past. A
// cancelled ctx stops the run without counting an attempt.
//
// A CronDispatcher is safe for concurrent use, but two CatchUp calls on the
// same subscription at once may deliver an event twice: run one at a time per
// subscription (the worker's leases do), and keep handlers idempotent.
type CronDispatcher struct {
	subs        *SubscriptionManager
	registry    *EventRegistry
	deadLetters DeadLetterStore
	opts        cronOptions

	mu       sync.Mutex
	handlers map[string]EventHandler
}

// NewCronDispatcher catches up the subscriptions of subs, reading events with
// registry and quarantining failed ones in deadLetters. A nil argument is
// INVALID_CONFIGURATION.
func NewCronDispatcher(subs *SubscriptionManager, registry *EventRegistry, deadLetters DeadLetterStore, opts ...CronOption) (*CronDispatcher, error) {
	switch {
	case subs == nil:
		return nil, NewError(CodeInvalidConfiguration, "cron dispatcher: the subscription manager is nil")
	case registry == nil:
		return nil, NewError(CodeInvalidConfiguration, "cron dispatcher: the event registry is nil")
	case deadLetters == nil:
		return nil, NewError(CodeInvalidConfiguration, "cron dispatcher: the dead-letter store is nil")
	}
	o := cronOptions{batchSize: DefaultCatchUpBatchSize}
	for _, opt := range opts {
		opt(&o)
	}
	return &CronDispatcher{subs: subs, registry: registry, deadLetters: deadLetters, opts: o,
		handlers: map[string]EventHandler{}}, nil
}

// Register subscribes handler, under its name, to streamID: StreamAll (or
// ""), a category, or an aggregate stream. A nil handler, a handler without a
// name, a second handler of the same name, or a name the manager already has
// on another stream is INVALID_CONFIGURATION.
func (d *CronDispatcher) Register(handler EventHandler, streamID string) error {
	if handler == nil {
		return NewError(CodeInvalidConfiguration, "cron dispatcher: the handler is nil")
	}
	name := handler.Name()
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, dup := d.handlers[name]; dup {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("cron dispatcher: a handler named %q is already registered", name)).
			WithContext("subscription", name)
	}
	if err := d.subs.Register(name, streamID); err != nil {
		return err
	}
	d.handlers[name] = handler
	return nil
}

// Subscriptions returns the registered handlers' names in name order.
func (d *CronDispatcher) Subscriptions() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	names := make([]string, 0, len(d.handlers))
	for name := range d.handlers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Manager returns the subscription manager.
func (d *CronDispatcher) Manager() *SubscriptionManager { return d.subs }

// RunAll runs one CatchUp pass per subscription, in name order, and returns
// each one's result. A subscription whose pass fails with an error doesn't
// stop the others; the errors are joined. A cancelled ctx stops the run.
func (d *CronDispatcher) RunAll(ctx context.Context) (map[string]CatchUpResult, error) {
	results := map[string]CatchUpResult{}
	var errs []error
	for _, name := range d.Subscriptions() {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		r, err := d.CatchUp(ctx, name)
		results[name] = r
		if err != nil {
			errs = append(errs, err)
		}
	}
	return results, errors.Join(errs...)
}

// CatchUp runs one pass over the named subscription: it reads up to the batch
// size of events after the cursor and handles them in append order. The
// subscription is created at the start of its stream if the store doesn't
// have it.
//
// A handler's retryable error is reported in the result (Failed), not
// returned. The returned error is for a pass that couldn't go on: an
// unregistered name (INVALID_CONFIGURATION), a failed read, cursor move,
// attempt count or dead-letter write (the cursor stays at the event), or the
// ctx's error once it is cancelled.
func (d *CronDispatcher) CatchUp(ctx context.Context, name string) (CatchUpResult, error) {
	d.mu.Lock()
	handler, ok := d.handlers[name]
	d.mu.Unlock()
	if !ok {
		return CatchUpResult{}, NewError(CodeInvalidConfiguration,
			fmt.Sprintf("cron dispatcher: no handler is registered for subscription %q", name)).
			WithContext("subscription", name)
	}
	if err := ctx.Err(); err != nil {
		return CatchUpResult{}, err
	}
	sub, _, err := d.subs.ensure(ctx, name)
	if err != nil {
		return CatchUpResult{}, err
	}
	batch, err := loadAfter(ctx, d.subs.events, sub.StreamID, sub.LastSeen, d.opts.batchSize+1)
	if err != nil {
		return CatchUpResult{}, err
	}
	var res CatchUpResult
	if len(batch) > d.opts.batchSize {
		batch, res.HasMore = batch[:d.opts.batchSize], true
	}
	for _, se := range batch {
		if err := ctx.Err(); err != nil {
			res.HasMore = true
			return res, err
		}
		// Attempts so far on this event, for its dead letter.
		prior := 0
		if sub.FailedEventID == se.EventID {
			prior = sub.FailedAttempts
		}
		event, err := d.registry.Deserialize(se)
		if err != nil {
			// Unreadable whatever its category: no run would read it.
			if err := d.deadLetter(ctx, name, se, err, prior+1); err != nil {
				res.HasMore = true
				return res, err
			}
			res.DeadLettered++
			continue
		}
		err = d.inUnit(ctx, func(ctx context.Context) error {
			if err := handler.Handle(ctx, event); err != nil {
				return handlerFailure{err}
			}
			return d.subs.events.AckSubscription(ctx, name, se.EventID)
		})
		var hf handlerFailure
		switch {
		case err == nil:
			res.Processed++
			continue
		case !errors.As(err, &hf):
			res.HasMore = true
			return res, err // the cursor move failed
		case isCancellation(hf.err):
			res.HasMore = true
			return res, hf.err
		case !ShouldRetry(hf.err):
			if err := d.deadLetter(ctx, name, se, hf.err, prior+1); err != nil {
				res.HasMore = true
				return res, err
			}
			res.DeadLettered++
			continue
		}
		attempts, err := d.subs.events.RecordFailedAttempt(ctx, name, se.EventID)
		if err != nil {
			res.HasMore = true
			return res, err
		}
		if d.opts.maxAttempts > 0 && attempts >= d.opts.maxAttempts {
			if err := d.deadLetter(ctx, name, se, hf.err, attempts); err != nil {
				res.HasMore = true
				return res, err
			}
			res.DeadLettered++
			continue
		}
		res.HasMore, res.Failed, res.FailedEventID, res.Err = true, true, se.EventID, hf.err
		return res, nil
	}
	return res, nil
}

// handlerFailure marks an error as the handler's, apart from the cursor
// move's, when both run in one unit of work.
type handlerFailure struct{ err error }

func (f handlerFailure) Error() string { return f.err.Error() }
func (f handlerFailure) Unwrap() error { return f.err }

// deadLetter quarantines the event for the subscription and moves the cursor
// past it, in one unit of work when units are configured.
func (d *CronDispatcher) deadLetter(ctx context.Context, name string, se SerializedEvent, cause error, attempts int) error {
	in := DeadLetterInput{
		HandlerName: name, EventID: se.EventID, EventType: se.EventType, EventData: se.Data,
		CorrelationID: se.CorrelationID, ErrorMessage: cause.Error(), Attempts: attempts,
	}
	if code, ok := CodeOf(cause); ok {
		in.ErrorCode = string(code)
	}
	return d.inUnit(ctx, func(ctx context.Context) error {
		if _, err := d.deadLetters.Write(ctx, in); err != nil {
			return err
		}
		return d.subs.events.AckSubscription(ctx, name, se.EventID)
	})
}

// inUnit runs work in a fresh unit of work when units are configured, and
// directly otherwise.
func (d *CronDispatcher) inUnit(ctx context.Context, work func(ctx context.Context) error) error {
	if d.opts.newUnit == nil {
		return work(ctx)
	}
	return ExecuteInUnit(ctx, d.opts.newUnit(), work)
}

// isCancellation reports whether err is a cancelled or expired context, which
// is never retried nor dead-lettered (design table).
func isCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
