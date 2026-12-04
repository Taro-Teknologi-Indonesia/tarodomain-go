package tarodomain

import (
	"context"
	"errors"
	"time"
)

// Defaults of a BackpressureController (§18.4).
const (
	// DefaultBackpressureMaxDuration is a run's time budget, sized for a
	// Cloudflare Worker's scheduled event.
	DefaultBackpressureMaxDuration = 25 * time.Second
	// DefaultBackpressureMaxEvents is a run's event budget.
	DefaultBackpressureMaxEvents = 10_000
	// DefaultBackpressureMaxPasses is how many batches one subscription may
	// run in one run.
	DefaultBackpressureMaxPasses = 100
)

// StopReason says why a BackpressureController run ended.
type StopReason string

// The reasons a run ends.
const (
	// StopCompleted: every subscription left the rotation caught up or
	// failed.
	StopCompleted StopReason = "completed"
	// StopTimeBudget: the run used its time budget.
	StopTimeBudget StopReason = "time_budget"
	// StopEventBudget: the run handled its event budget.
	StopEventBudget StopReason = "event_budget"
	// StopPassLimit: every subscription left the rotation, and at least one
	// of them left at its pass limit with events still to read.
	StopPassLimit StopReason = "pass_limit"
	// StopCancelled: the ctx was cancelled or its deadline passed.
	StopCancelled StopReason = "cancelled"
)

// SubscriptionRun is what one run did for one subscription.
type SubscriptionRun struct {
	// Name is the subscription's.
	Name string
	// Passes counts the batches it ran.
	Passes int
	// Processed and DeadLettered add up its batches' counts.
	Processed    int
	DeadLettered int
	// HasMore is true when events remain after the run: its last batch left
	// more, it stopped at a failure, or the run ended before its first batch.
	HasMore bool
	// Failed is true when a retryable handler error stopped it at
	// FailedEventID (CatchUpResult.Failed); Err is that error. Err is also
	// set, with Failed false, when its pass couldn't go on (CatchUp's
	// returned error).
	Failed        bool
	FailedEventID UUID
	Err           error
}

// BackpressureResult is what one BackpressureController run did.
type BackpressureResult struct {
	// Reason is why the run ended.
	Reason StopReason
	// Processed and DeadLettered add up every batch's counts; Events is their
	// sum, the count the event budget is measured in.
	Processed    int
	DeadLettered int
	Events       int
	// Elapsed is the run's time, read from the ctx's clock.
	Elapsed time.Duration
	// Subscriptions has one line per subscription, in name order.
	Subscriptions []SubscriptionRun
}

// CaughtUp reports whether no subscription has events left after the run.
func (r BackpressureResult) CaughtUp() bool {
	for _, s := range r.Subscriptions {
		if s.HasMore {
			return false
		}
	}
	return true
}

// BackpressureProgress is reported after each batch of a run.
type BackpressureProgress struct {
	// Subscription is the batch's subscription and Batch its result; Pass
	// counts that subscription's batches so far, this one included.
	Subscription string
	Batch        CatchUpResult
	Pass         int
	// Events counts the events handled or dead-lettered so far in the run.
	Events int
	// Elapsed is the run's time so far, and Rate its events per second (0
	// before any time has passed).
	Elapsed time.Duration
	Rate    float64
	// Remaining counts the events still after the subscription's cursor, up
	// to the limit given to BackpressureCountRemaining; RemainingAtLeast is
	// true when the count stopped at the limit. Both stay zero without that
	// option.
	Remaining        int
	RemainingAtLeast bool
	// Active lists the subscriptions still in the rotation, in name order.
	Active []string
}

// BackpressureProgressHook is told about each batch of a run.
type BackpressureProgressHook func(ctx context.Context, p BackpressureProgress)

// BackpressureOption configures a BackpressureController.
type BackpressureOption func(*BackpressureController)

// BackpressureMaxDuration sets a run's time budget; the default is
// DefaultBackpressureMaxDuration. Zero or less keeps the default.
func BackpressureMaxDuration(d time.Duration) BackpressureOption {
	return func(c *BackpressureController) {
		if d > 0 {
			c.maxDuration = d
		}
	}
}

// BackpressureMaxEvents sets a run's event budget; the default is
// DefaultBackpressureMaxEvents. Zero or less keeps the default.
func BackpressureMaxEvents(n int) BackpressureOption {
	return func(c *BackpressureController) {
		if n > 0 {
			c.maxEvents = n
		}
	}
}

// BackpressureMaxPasses sets how many batches one subscription may run in one
// run; the default is DefaultBackpressureMaxPasses. Zero or less keeps the
// default.
func BackpressureMaxPasses(n int) BackpressureOption {
	return func(c *BackpressureController) {
		if n > 0 {
			c.maxPasses = n
		}
	}
}

// BackpressureThrottle sets the wait after a batch that leaves more events,
// before the next batch. The default, zero, doesn't wait.
func BackpressureThrottle(d time.Duration) BackpressureOption {
	return func(c *BackpressureController) {
		if d < 0 {
			d = 0
		}
		c.throttle = d
	}
}

// BackpressureSleeper sets what waits out the throttle; the default is
// TimerSleeper. Nil keeps the default.
func BackpressureSleeper(s Sleeper) BackpressureOption {
	return func(c *BackpressureController) {
		if s != nil {
			c.sleeper = s
		}
	}
}

// BackpressureCountRemaining makes each progress report count the events
// still after the batch's subscription, reading at most limit+1 of them. It
// costs one read per batch, so it is off by default; zero or less turns it
// off.
func BackpressureCountRemaining(limit int) BackpressureOption {
	return func(c *BackpressureController) { c.countLimit = max(limit, 0) }
}

// OnBackpressureProgress sets a hook that is told about each batch.
func OnBackpressureProgress(hook BackpressureProgressHook) BackpressureOption {
	return func(c *BackpressureController) { c.onProgress = hook }
}

// BackpressureController bounds a catch-up run (§18.4). It runs one batch
// (CronDispatcher.CatchUp) from each subscription in turn, in name order,
// until every subscription has left the rotation or a budget is used up.
//
// A subscription leaves the rotation when a batch leaves nothing more, when
// it fails (a retryable stop, or an error from CatchUp), or when it reaches
// the pass limit. The next run picks it up again from its cursor.
//
// The budgets are checked between batches, so a run can go past them by one
// batch: by up to the dispatcher's batch size in events, and by one batch's
// time. Time is read from the ctx's clock (Now), so tests can drive it with a
// ManualClock.
//
// A BackpressureController keeps no state between runs and is safe for
// concurrent use, with the caveat of CronDispatcher: two runs at once over the
// same subscriptions may deliver events twice.
type BackpressureController struct {
	dispatcher  *CronDispatcher
	maxDuration time.Duration
	maxEvents   int
	maxPasses   int
	throttle    time.Duration
	sleeper     Sleeper
	countLimit  int
	onProgress  BackpressureProgressHook
}

// NewBackpressureController bounds runs of dispatcher. A nil dispatcher is
// INVALID_CONFIGURATION.
func NewBackpressureController(dispatcher *CronDispatcher, opts ...BackpressureOption) (*BackpressureController, error) {
	if dispatcher == nil {
		return nil, NewError(CodeInvalidConfiguration, "backpressure controller: the cron dispatcher is nil")
	}
	c := &BackpressureController{
		dispatcher:  dispatcher,
		maxDuration: DefaultBackpressureMaxDuration,
		maxEvents:   DefaultBackpressureMaxEvents,
		maxPasses:   DefaultBackpressureMaxPasses,
		sleeper:     TimerSleeper{},
	}
	for _, opt := range opts {
		opt(c)
	}
	return c, nil
}

// Run catches up the dispatcher's subscriptions within the budgets.
//
// A subscription whose CatchUp returns an error leaves the rotation with the
// error in its line, and the others go on; the returned error joins those
// errors, and a failed count for BackpressureCountRemaining (whose report
// then has no count). A cancelled ctx ends the run at once with
// StopCancelled: the result so far comes back with the ctx's error.
func (c *BackpressureController) Run(ctx context.Context) (BackpressureResult, error) {
	start := Now(ctx)
	names := c.dispatcher.Subscriptions()
	lines := make([]SubscriptionRun, len(names))
	for i, name := range names {
		// Unknown until its first batch.
		lines[i] = SubscriptionRun{Name: name, HasMore: true}
	}
	res := BackpressureResult{Reason: StopCompleted, Subscriptions: lines}
	finish := func(reason StopReason, err error) (BackpressureResult, error) {
		res.Reason = reason
		res.Elapsed = Now(ctx).Sub(start)
		return res, err
	}

	active := make([]int, len(names)) // indexes into lines, in name order
	for i := range active {
		active[i] = i
	}
	passLimited := false
	var errs []error
	for len(active) > 0 {
		var next []int
		for k, i := range active {
			if err := ctx.Err(); err != nil {
				return finish(StopCancelled, errors.Join(append(errs, err)...))
			}
			if res.Events >= c.maxEvents {
				return finish(StopEventBudget, errors.Join(errs...))
			}
			if Now(ctx).Sub(start) >= c.maxDuration {
				return finish(StopTimeBudget, errors.Join(errs...))
			}

			line := &lines[i]
			batch, err := c.dispatcher.CatchUp(ctx, line.Name)
			line.Passes++
			line.Processed += batch.Processed
			line.DeadLettered += batch.DeadLettered
			line.HasMore = batch.HasMore
			line.Failed, line.FailedEventID, line.Err = batch.Failed, batch.FailedEventID, batch.Err
			res.Processed += batch.Processed
			res.DeadLettered += batch.DeadLettered
			res.Events += batch.Processed + batch.DeadLettered
			if err != nil {
				if isCancellation(err) && ctx.Err() != nil {
					return finish(StopCancelled, errors.Join(append(errs, err)...))
				}
				line.Err, line.HasMore = err, true
				errs = append(errs, err)
			}

			stays := err == nil && !batch.Failed && batch.HasMore
			if stays && line.Passes >= c.maxPasses {
				stays, passLimited = false, true
			}
			if stays {
				next = append(next, i)
			}

			if c.onProgress != nil {
				p, err := c.progress(ctx, start, res.Events, line.Name, batch, line.Passes, lines, next, active[k+1:])
				if err != nil {
					// The count's read failed; the batch itself stands.
					errs = append(errs, err)
				}
				c.onProgress(ctx, p)
			}

			if stays && c.throttle > 0 && res.Events < c.maxEvents {
				if err := c.sleeper.Sleep(ctx, c.throttle); err != nil {
					return finish(StopCancelled, errors.Join(append(errs, err)...))
				}
			}
		}
		active = next
	}
	if passLimited {
		return finish(StopPassLimit, errors.Join(errs...))
	}
	return finish(StopCompleted, errors.Join(errs...))
}

// progress builds the report after one batch. kept are the subscriptions
// staying in the rotation from this round so far, and pending the ones still
// to run in it.
func (c *BackpressureController) progress(ctx context.Context, start time.Time, events int, name string,
	batch CatchUpResult, pass int, lines []SubscriptionRun, kept, pending []int) (BackpressureProgress, error) {
	elapsed := Now(ctx).Sub(start)
	p := BackpressureProgress{Subscription: name, Batch: batch, Pass: pass, Events: events, Elapsed: elapsed}
	if elapsed > 0 {
		p.Rate = float64(events) / elapsed.Seconds()
	}
	// kept precedes pending in name order: both are slices of one round.
	for _, i := range kept {
		p.Active = append(p.Active, lines[i].Name)
	}
	for _, i := range pending {
		p.Active = append(p.Active, lines[i].Name)
	}
	if c.countLimit > 0 {
		subs := c.dispatcher.Manager()
		stream, last, err := subs.cursor(ctx, name)
		if err != nil {
			return p, err
		}
		after, err := loadAfter(ctx, subs.events, stream, last, c.countLimit+1)
		if err != nil {
			return p, err
		}
		p.Remaining = len(after)
		if p.Remaining > c.countLimit {
			p.Remaining, p.RemainingAtLeast = c.countLimit, true
		}
	}
	return p, nil
}
