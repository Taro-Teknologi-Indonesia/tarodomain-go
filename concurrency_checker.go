package tarodomain

import (
	"context"
	"errors"
	"time"
)

// DefaultConcurrencyRetries is how many times WithRetry runs an operation
// again after an optimistic concurrency conflict, unless told otherwise
// (§11.5).
const DefaultConcurrencyRetries = 3

// DefaultConcurrencyBackoff returns the default delays between conflict
// retries: 10 ms, 20 ms, 40 ms and so on, ±10% jitter, never more than 1 s
// (§16.2).
func DefaultConcurrencyBackoff() Backoff {
	return Backoff{
		Initial:    10 * time.Millisecond,
		Multiplier: 2,
		Max:        time.Second,
		Jitter:     0.1,
	}
}

// ConcurrencyRetryHook is told about each retry before its wait: retry counts
// from 1, delay is the wait about to start, and err is the conflict that
// caused it.
type ConcurrencyRetryHook func(ctx context.Context, retry int, delay time.Duration, err error)

// ConcurrencyOption configures a ConcurrencyChecker.
type ConcurrencyOption func(*ConcurrencyChecker)

// ConcurrencyRetries sets how many retries follow the first run. Zero runs the
// operation once; a negative number counts as zero.
func ConcurrencyRetries(n int) ConcurrencyOption {
	return func(c *ConcurrencyChecker) {
		if n < 0 {
			n = 0
		}
		c.retries = n
	}
}

// ConcurrencyBackoff sets the delays between retries.
func ConcurrencyBackoff(b Backoff) ConcurrencyOption {
	return func(c *ConcurrencyChecker) { c.backoff = b }
}

// ConcurrencyRandom sets the source of the jitter, so tests can fix it. Nil
// uses math/rand/v2.
func ConcurrencyRandom(r RandomSource) ConcurrencyOption {
	return func(c *ConcurrencyChecker) { c.random = r }
}

// OnConcurrencyRetry sets a hook that is called before each retry's wait.
func OnConcurrencyRetry(hook ConcurrencyRetryHook) ConcurrencyOption {
	return func(c *ConcurrencyChecker) { c.onRetry = hook }
}

// ConcurrencyChecker checks expected stream versions and retries operations
// that lose an optimistic concurrency race (§11.5, §16). It is safe for
// concurrent use once made.
type ConcurrencyChecker struct {
	sleeper Sleeper
	retries int
	backoff Backoff
	random  RandomSource
	onRetry ConcurrencyRetryHook
}

// NewConcurrencyChecker returns a checker that waits with sleeper between
// retries. The sleeper is required, so tests pass a RecordingSleeper and
// servers a TimerSleeper; NewConcurrencyChecker panics if it is nil. Without
// options it retries DefaultConcurrencyRetries times with
// DefaultConcurrencyBackoff.
func NewConcurrencyChecker(sleeper Sleeper, opts ...ConcurrencyOption) *ConcurrencyChecker {
	if sleeper == nil {
		panic("tarodomain: NewConcurrencyChecker needs a Sleeper")
	}
	c := &ConcurrencyChecker{
		sleeper: sleeper,
		retries: DefaultConcurrencyRetries,
		backoff: DefaultConcurrencyBackoff(),
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Check returns an OPTIMISTIC_CONCURRENCY error naming the stream when actual
// isn't expected, and nil when they match.
func (c *ConcurrencyChecker) Check(expected, actual int64, streamID string) error {
	if expected == actual {
		return nil
	}
	return OptimisticConcurrency(streamID, expected, actual)
}

// ComputeDelay returns the wait before retry number attempt, counting from 0.
func (c *ConcurrencyChecker) ComputeDelay(attempt int) time.Duration {
	return c.backoff.Delay(attempt, c.random)
}

// WithRetry runs op, and runs it again after a wait each time it fails with
// OPTIMISTIC_CONCURRENCY, up to the checker's number of retries. Any other
// error, or success, ends the loop at once. When the retries run out the last
// conflict comes back unchanged. If ctx ends, during a wait or before an
// attempt, its error comes back.
//
// Inside an active unit of work, WithRetry runs op once and returns its error
// unchanged (P16): only the outermost WithRetry, which began the unit inside
// op, rolls the whole attempt back and runs it again.
func (c *ConcurrencyChecker) WithRetry(ctx context.Context, op func(ctx context.Context) error) error {
	if _, ok := ActiveUnit(ctx); ok {
		return op(ctx)
	}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := op(ctx)
		if err == nil || !IsConcurrencyConflict(err) || attempt >= c.retries {
			return err
		}
		delay := c.ComputeDelay(attempt)
		if c.onRetry != nil {
			c.onRetry(ctx, attempt+1, delay, err)
		}
		if serr := c.sleeper.Sleep(ctx, delay); serr != nil {
			return serr
		}
	}
}

// IsConcurrencyConflict reports whether err is, or wraps, an
// OPTIMISTIC_CONCURRENCY error, the only error WithRetry retries. A
// cancellation is never a conflict, even if it wraps one.
func IsConcurrencyConflict(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return errors.Is(err, ErrCode(CodeOptimisticConcurrency))
}
