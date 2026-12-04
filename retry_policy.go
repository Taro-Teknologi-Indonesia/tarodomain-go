package tarodomain

import (
	"context"
	"time"
)

// DefaultRetries is how many times a RetryPolicy runs an operation again
// after a retryable failure, unless told otherwise (§21.3).
const DefaultRetries = 3

// DefaultRetryBackoff returns the default delays between retries: 100 ms,
// 200 ms, 400 ms and so on, ±10% jitter, never more than 10 s (§21.3).
func DefaultRetryBackoff() Backoff {
	return Backoff{
		Initial:    100 * time.Millisecond,
		Multiplier: 2,
		Max:        10 * time.Second,
		Jitter:     0.1,
	}
}

// RetryHook is told about each retry before its wait: retry counts from 1,
// delay is the wait about to start, and err is the failure that caused it.
type RetryHook func(ctx context.Context, retry int, delay time.Duration, err error)

// RetryOption configures a RetryPolicy.
type RetryOption func(*RetryPolicy)

// RetryLimit sets how many retries follow the first run. Zero runs the
// operation once; a negative number counts as zero.
func RetryLimit(n int) RetryOption {
	return func(p *RetryPolicy) {
		if n < 0 {
			n = 0
		}
		p.retries = n
	}
}

// RetryBackoff sets the delays between retries.
func RetryBackoff(b Backoff) RetryOption {
	return func(p *RetryPolicy) { p.backoff = b }
}

// RetryRandom sets the source of the jitter, so tests can fix it. Nil uses
// math/rand/v2.
func RetryRandom(r RandomSource) RetryOption {
	return func(p *RetryPolicy) { p.random = r }
}

// RetrySleeper sets what waits between retries; the default is TimerSleeper.
// Nil keeps the default.
func RetrySleeper(s Sleeper) RetryOption {
	return func(p *RetryPolicy) {
		if s != nil {
			p.sleeper = s
		}
	}
}

// OnRetry sets a hook that is called before each retry's wait.
func OnRetry(hook RetryHook) RetryOption {
	return func(p *RetryPolicy) { p.onRetry = hook }
}

// RetryPolicy runs an operation again after a wait while it fails with a
// retryable error (§21.3): any error ShouldRetry accepts, so a domain or
// configuration error, or a cancellation, ends the loop at once. It is safe
// for concurrent use once made.
type RetryPolicy struct {
	retries int
	backoff Backoff
	random  RandomSource
	sleeper Sleeper
	onRetry RetryHook
}

// NewRetryPolicy returns a policy that, without options, retries
// DefaultRetries times with DefaultRetryBackoff and waits with a
// TimerSleeper.
func NewRetryPolicy(opts ...RetryOption) *RetryPolicy {
	p := &RetryPolicy{
		retries: DefaultRetries,
		backoff: DefaultRetryBackoff(),
		sleeper: TimerSleeper{},
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// Retries returns how many retries follow the first run.
func (p *RetryPolicy) Retries() int { return p.retries }

// ShouldRetry reports whether an operation that has run attempt times (counting
// from 1) and last failed with err should run again: err is retryable
// (ShouldRetry) and the policy has a retry left.
func (p *RetryPolicy) ShouldRetry(err error, attempt int) bool {
	return attempt <= p.retries && ShouldRetry(err)
}

// ComputeDelay returns the wait before retry number retry, counting from 0.
func (p *RetryPolicy) ComputeDelay(retry int) time.Duration {
	return p.backoff.Delay(retry, p.random)
}

// Run runs op, and runs it again after a wait each time it fails with a
// retryable error, up to the policy's number of retries. It returns how many
// times op ran and op's last error, which comes back unchanged when the
// retries run out. If ctx ends, before an attempt or during a wait, its error
// comes back instead.
//
// Inside an active unit of work, Run runs op once and returns its error
// unchanged (P16): retrying in place would discard writes the operation
// shares with the rest of the unit, so only the code that began the unit may
// roll it back and run it again.
func (p *RetryPolicy) Run(ctx context.Context, op func(ctx context.Context) error) (int, error) {
	_, inUnit := ActiveUnit(ctx)
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return attempt - 1, err
		}
		err := op(ctx)
		if err == nil || inUnit || !p.ShouldRetry(err, attempt) {
			return attempt, err
		}
		delay := p.ComputeDelay(attempt - 1)
		if p.onRetry != nil {
			p.onRetry(ctx, attempt, delay, err)
		}
		if serr := p.sleeper.Sleep(ctx, delay); serr != nil {
			return attempt, serr
		}
	}
}
