package tarodomain

import (
	"context"
	"encoding/json"
	"fmt"
)

// DeadLetterWriter runs an event handler's operation under a RetryPolicy and
// quarantines the event in a DeadLetterStore when the operation fails for
// good (§21.2). It is safe for concurrent use if its store is.
type DeadLetterWriter struct {
	store  DeadLetterStore
	policy *RetryPolicy
}

// NewDeadLetterWriter writes to store and retries with policy; a nil policy
// is NewRetryPolicy(). A nil store is INVALID_CONFIGURATION.
func NewDeadLetterWriter(store DeadLetterStore, policy *RetryPolicy) (*DeadLetterWriter, error) {
	if store == nil {
		return nil, NewError(CodeInvalidConfiguration, "dead-letter writer: the dead-letter store is nil")
	}
	if policy == nil {
		policy = NewRetryPolicy()
	}
	return &DeadLetterWriter{store: store, policy: policy}, nil
}

// Policy returns the writer's retry policy.
func (w *DeadLetterWriter) Policy() *RetryPolicy { return w.policy }

// ExecuteWithRetry runs op for event on behalf of the named handler, under
// the writer's retry policy. On success it returns nil.
//
// When op fails with a non-retryable error, or a retryable one after the last
// retry, the event is written to the dead-letter store with the handler's
// name, the error and the attempt count, and op's error comes back
// unchanged: the event is quarantined, so the caller acks it.
//
// Two failures come back without a dead letter, and the caller must not ack:
//   - a cancelled or expired ctx, or an op that fails with one, returns that
//     error (cancellation is never dead-lettered, design table);
//   - a failed dead-letter write returns a DEAD_LETTER error whose cause is
//     the write's error, with op's error in its context as originalError
//     (and originalErrorCode when it has a code), so the event is delivered
//     again.
//
// An empty handler name is INVALID_CONFIGURATION, and op doesn't run.
func (w *DeadLetterWriter) ExecuteWithRetry(ctx context.Context, handlerName string, event DomainEvent,
	op func(ctx context.Context) error) error {
	if handlerName == "" {
		return NewError(CodeInvalidConfiguration, "dead-letter writer: the handler name is empty")
	}
	attempts, err := w.policy.Run(ctx, op)
	if err == nil || isCancellation(err) {
		return err
	}
	env := event.Envelope()
	in := DeadLetterInput{
		HandlerName:   handlerName,
		EventID:       env.ID,
		EventType:     event.Name(),
		CorrelationID: env.CorrelationID,
		ErrorMessage:  err.Error(),
		Attempts:      attempts,
	}
	if event.Payload() != nil {
		// Replay reloads the event by ID (§21.2), so data that can't be
		// encoded doesn't stop the entry.
		if data, merr := json.Marshal(event.Payload()); merr == nil {
			in.EventData = data
		}
	}
	code, hasCode := CodeOf(err)
	if hasCode {
		in.ErrorCode = string(code)
	}
	if _, werr := w.store.Write(ctx, in); werr != nil {
		de := NewError(CodeDeadLetter,
			fmt.Sprintf("cannot dead-letter event %s for handler %s", env.ID, handlerName)).
			WithContext("handlerName", handlerName).
			WithContext("eventId", env.ID.String()).
			WithContext("originalError", err.Error())
		if hasCode {
			de = de.WithContext("originalErrorCode", string(code))
		}
		return de.WithCause(werr)
	}
	return err
}
