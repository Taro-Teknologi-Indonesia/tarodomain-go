package tarodomain_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
)

// timedOrderSaga is the order saga with a SagaTimeout route. Its handler
// sends "notify", or returns err when that is set.
type timedOrderSaga struct {
	orderSaga
	err error
}

func (timedOrderSaga) SagaType() string { return "TimedOrder" }

func (o timedOrderSaga) Routes(r *tarodomain.SagaRoutes[orderState]) {
	o.orderSaga.Routes(r)
	tarodomain.CompensateWhen(r, "", func(c *tarodomain.SagaCtx[orderState], e tarodomain.Recorded[tarodomain.SagaTimeout]) ([]tarodomain.Command, error) {
		if o.err != nil {
			return nil, o.err
		}
		c.SetFailureReason("timed out after " + e.Event.LastStep)
		return []tarodomain.Command{orderCmd{Do: "notify"}}, nil
	})
}

const sagaTimeout = time.Minute

// timeoutErrors collects what a scheduler reports.
type timeoutErrors struct {
	mu   sync.Mutex
	errs []error
}

func (e *timeoutErrors) hook(_ context.Context, _ tarodomain.SagaRecord, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.errs = append(e.errs, err)
}

func (e *timeoutErrors) take() []error {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := e.errs
	e.errs = nil
	return out
}

func newTimeoutScheduler[S any](t *testing.T, r *sagaRig[S]) (*tarodomain.SagaTimeoutScheduler[S], *timeoutErrors) {
	t.Helper()
	errs := &timeoutErrors{}
	s, err := tarodomain.NewSagaTimeoutScheduler(r.handler, sagaTimeout, tarodomain.OnSagaTimeoutError(errs.hook))
	must(t, err)
	return s, errs
}

func runTimeouts[S any](t *testing.T, r *sagaRig[S], s *tarodomain.SagaTimeoutScheduler[S], want tarodomain.TimeoutRun) {
	t.Helper()
	got, err := s.Run(r.ctx())
	must(t, err)
	if got != want {
		t.Errorf("run = %+v, want %+v", got, want)
	}
}

func TestSagaTimeoutEvent(t *testing.T) {
	sagaID := tarodomain.NewUUIDv7()
	rec := tarodomain.SagaRecord{
		SagaID: sagaID, SagaType: "TimedOrder", CorrelationID: sagaID, Status: tarodomain.SagaRunning,
		CurrentStep: "charge", Version: 3, UpdatedAt: testEpoch,
	}
	e, err := tarodomain.NewSagaTimeoutEvent(rec)
	must(t, err)
	env := e.Envelope()
	if e.Name() != tarodomain.SagaTimeoutEventName {
		t.Errorf("name %q", e.Name())
	}
	if env.CorrelationID != sagaID || !env.CausationID.IsZero() || !env.OccurredAt.Equal(testEpoch) {
		t.Errorf("envelope %+v", env)
	}
	if env.ID != tarodomain.SagaTimeoutEventID("TimedOrder", sagaID, testEpoch) || env.ID.UnixMilli() != testEpoch.UnixMilli() {
		t.Errorf("ID %s", env.ID)
	}
	p, ok := tarodomain.EventAs[tarodomain.SagaTimeout](e)
	want := tarodomain.SagaTimeout{SagaType: "TimedOrder", SagaID: sagaID, LastStep: "charge", SagaVersion: 3}
	if !ok || p.Event != want {
		t.Errorf("payload %+v", p.Event)
	}

	// The ID depends on the saga's type, ID and UpdatedAt, and nothing else.
	again, err := tarodomain.NewSagaTimeoutEvent(rec)
	must(t, err)
	if again.Envelope().ID != env.ID {
		t.Error("the same saga made another event ID")
	}
	other := func(change func(*tarodomain.SagaRecord)) tarodomain.UUID {
		r := rec
		change(&r)
		e, err := tarodomain.NewSagaTimeoutEvent(r)
		must(t, err)
		return e.Envelope().ID
	}
	for name, change := range map[string]func(*tarodomain.SagaRecord){
		"type":      func(r *tarodomain.SagaRecord) { r.SagaType = "Order" },
		"id":        func(r *tarodomain.SagaRecord) { r.SagaID = tarodomain.NewUUIDv7() },
		"updatedAt": func(r *tarodomain.SagaRecord) { r.UpdatedAt = r.UpdatedAt.Add(time.Millisecond) },
	} {
		if other(change) == env.ID {
			t.Errorf("changing the %s kept the event ID", name)
		}
	}
	if other(func(r *tarodomain.SagaRecord) { r.Version = 9; r.CurrentStep = "ship" }) != env.ID {
		t.Error("the version or step changed the event ID")
	}
}

func TestSagaTimeoutSchedulerConfig(t *testing.T) {
	r := newSagaRig[orderState](t, timedOrderSaga{})
	if _, err := tarodomain.NewSagaTimeoutScheduler[orderState](nil, time.Minute); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
		t.Errorf("nil handler: %v", err)
	}
	if _, err := tarodomain.NewSagaTimeoutScheduler(r.handler, 0); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
		t.Errorf("zero timeout: %v", err)
	}
	s, err := tarodomain.NewSagaTimeoutScheduler(r.handler, sagaTimeout)
	must(t, err)
	if s.SagaType() != "TimedOrder" || s.Timeout() != sagaTimeout {
		t.Errorf("accessors %q %s", s.SagaType(), s.Timeout())
	}
}

// timeout.claims-first: the claim saves COMPENSATING at the query's version
// and dispatches nothing; then the stack pops one entry per save. A
// SagaTimeout has no mark.
func TestSagaTimeoutClaimsFirst(t *testing.T) {
	r := newSagaRig[orderState](t, timedOrderSaga{})
	s, errs := newTimeoutScheduler(t, r)
	r.runTo(itemsReserved{}, cardCharged{Amount: 50})
	r.log.take()

	r.clock.Advance(sagaTimeout / 2)
	runTimeouts(t, r, s, tarodomain.TimeoutRun{})

	before := r.record()
	r.clock.Advance(sagaTimeout)
	runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Handled: 1})
	want := []string{
		"save COMPENSATING [release refund]",
		"dispatch notify", "dispatch refund", "save COMPENSATING [release]",
		"dispatch release", "save FAILED []",
	}
	if got := r.log.take(); !slices.Equal(got, want) {
		t.Errorf("ops\n got %q\nwant %q", got, want)
	}
	if got := r.sagas.saves[len(r.sagas.saves)-3].ExpectedVersion; got != before.Version {
		t.Errorf("claim expected version %d, want %d", got, before.Version)
	}
	rec := r.record()
	if rec.Status != tarodomain.SagaFailed || rec.FailureReason != "timed out after charge" {
		t.Errorf("saga %s %q", rec.Status, rec.FailureReason)
	}
	sent := r.takeSent()
	timeoutID := tarodomain.SagaTimeoutEventID("TimedOrder", r.sagaID, before.UpdatedAt)
	if sent[0].Envelope().ID != tarodomain.SagaCommandID("TimedOrder", timeoutID, 0, before.UpdatedAt) ||
		sent[0].Envelope().CausationID != timeoutID || sent[0].Envelope().CorrelationID != r.sagaID {
		t.Errorf("handler command envelope %+v", sent[0].Envelope())
	}
	if len(errs.take()) != 0 || r.sagas.ends != 0 {
		t.Error("a handled timeout reported an error or called Fail")
	}
}

// timeout.no-handler-versioned-fail: without a SagaTimeout route the saga is
// failed at the query's version.
func TestSagaTimeoutWithoutRoute(t *testing.T) {
	r := newSagaRig[orderState](t, orderSaga{})
	s, _ := newTimeoutScheduler(t, r)
	r.runTo(itemsReserved{})
	before := r.record()
	r.clock.Advance(2 * sagaTimeout)
	runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Failed: 1})
	rec := r.record()
	if rec.Status != tarodomain.SagaFailed || rec.FailureReason != tarodomain.SagaTimeoutFailureReason || rec.Version != before.Version+1 {
		t.Errorf("saga %s %q v%d", rec.Status, rec.FailureReason, rec.Version)
	}
	if len(r.takeSent()) != 0 {
		t.Error("a failed saga dispatched")
	}
}

// stuckLetters returns the rig's dead letters, checking each is a
// SAGA_COMPENSATION_STUCK for the saga.
func stuckLetters[S any](t *testing.T, r *sagaRig[S]) []tarodomain.DeadLetterEntry {
	t.Helper()
	got, err := r.deadLetters.List(context.Background(), r.def.SagaType(), 0)
	must(t, err)
	for _, d := range got {
		if d.ErrorCode != string(tarodomain.CodeSagaCompensationStuck) || d.CorrelationID != r.sagaID ||
			d.EventType != tarodomain.SagaTimeoutEventName {
			t.Errorf("dead letter %+v", d.DeadLetterInput)
		}
	}
	return got
}

// checkStuck checks the saga was given up on with the steps left undone.
func checkStuck[S any](t *testing.T, r *sagaRig[S], left []string) {
	t.Helper()
	rec := r.record()
	if rec.Status != tarodomain.SagaFailed || rec.FailureReason != tarodomain.SagaCompensationStuckReason ||
		!slices.Equal(rec.Compensations, left) {
		t.Errorf("saga %s %q %v, want FAILED %q %v", rec.Status, rec.FailureReason, rec.Compensations,
			tarodomain.SagaCompensationStuckReason, left)
	}
	if n := len(stuckLetters(t, r)); n != 1 {
		t.Errorf("%d dead letters, want 1", n)
	}
}

// A timed-out COMPENSATING saga resumes within its window (P20): its stack
// pops on, without a claim and without running the SagaTimeout route again.
func TestSagaTimeoutResumesCompensation(t *testing.T) {
	r := newSagaRig[orderState](t, timedOrderSaga{})
	s, _ := newTimeoutScheduler(t, r)
	r.seed(tarodomain.SagaCompensating, "charge", []string{"release", "refund"}, orderState{Amount: 50, Charged: 50})
	r.log.take()
	r.clock.Advance(2 * sagaTimeout)
	runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Handled: 1})
	want := []string{"dispatch refund", "save COMPENSATING [release]", "dispatch release", "save FAILED []"}
	if got := r.log.take(); !slices.Equal(got, want) {
		t.Errorf("ops\n got %q\nwant %q", got, want)
	}
	if len(stuckLetters(t, r)) != 0 {
		t.Error("a resumed saga was dead-lettered")
	}
}

// A retryable error leaves a compensating saga for the next run, without a
// write, so its window keeps running; past it the run gives up (P20).
func TestSagaTimeoutCompensationWindow(t *testing.T) {
	r := newSagaRig[orderState](t, timedOrderSaga{})
	s, errs := newTimeoutScheduler(t, r)
	r.seed(tarodomain.SagaCompensating, "charge", []string{"release", "refund"}, orderState{Amount: 50, Charged: 50})
	before := r.record()
	r.onDispatch = func(context.Context, tarodomain.AnyCommand) error {
		return tarodomain.NewInfrastructureError("DOWN", "the payment service is down")
	}
	r.clock.Advance(2 * sagaTimeout)
	runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, RetryLater: 1})
	if rec := r.record(); rec.Version != before.Version || !rec.UpdatedAt.Equal(before.UpdatedAt) {
		t.Errorf("a retryable error wrote the saga: v%d at %s", rec.Version, rec.UpdatedAt)
	}
	if len(errs.take()) != 1 {
		t.Error("the error isn't reported")
	}
	r.sentDo()

	r.clock.Set(before.UpdatedAt.Add(s.CompensationWindow()))
	runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Failed: 1, Stuck: 1})
	checkStuck(t, r, []string{"release", "refund"})
	if got := r.sentDo(); len(got) != 0 {
		t.Errorf("a saga past its window dispatched %v", got)
	}
}

func TestSagaTimeoutCompensationWindowSetting(t *testing.T) {
	r := newSagaRig[orderState](t, timedOrderSaga{})
	for timeout, want := range map[time.Duration]time.Duration{
		time.Minute: tarodomain.DefaultCompensationWindow, 20 * time.Hour: 40 * time.Hour,
	} {
		s, err := tarodomain.NewSagaTimeoutScheduler(r.handler, timeout)
		must(t, err)
		if s.CompensationWindow() != want {
			t.Errorf("timeout %s: window %s, want %s", timeout, s.CompensationWindow(), want)
		}
	}
	set := newSagaRig[orderState](t, windowSaga{window: time.Hour})
	s, err := tarodomain.NewSagaTimeoutScheduler(set.handler, 20*time.Hour)
	must(t, err)
	if s.CompensationWindow() != time.Hour || set.def.CompensationWindow() != time.Hour {
		t.Errorf("window %s", s.CompensationWindow())
	}
	if _, err := tarodomain.NewSagaDefinition[orderState](windowSaga{}); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
		t.Errorf("zero window: %v", err)
	}
}

// windowSaga is the timed order saga with its own compensation window.
type windowSaga struct{ window time.Duration }

func (windowSaga) SagaType() string { return "WindowOrder" }

func (w windowSaga) Routes(r *tarodomain.SagaRoutes[orderState]) {
	timedOrderSaga{}.Routes(r)
	r.CompensationWindow(w.window)
}

// Giving up reloads the saga; one that ended meanwhile is dropped.
func TestSagaTimeoutGiveUpAfterEnd(t *testing.T) {
	r := newSagaRig[orderState](t, timedOrderSaga{})
	s, _ := newTimeoutScheduler(t, r)
	r.seed(tarodomain.SagaCompensating, "charge", []string{"release"}, orderState{})
	ended := r.record()
	ended.Status = tarodomain.SagaFailed
	r.sagas.stale = &ended
	r.clock.Advance(s.CompensationWindow())
	runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Dropped: 1})
	if rec := r.record(); rec.Status != tarodomain.SagaCompensating || len(stuckLetters(t, r)) != 0 {
		t.Errorf("saga %s, or dead-lettered", rec.Status)
	}
}

// timeout.claim-conflict-dropped: a saga written after the query conflicts
// on the claim, dispatches nothing, and is dropped without a retry.
func TestSagaTimeoutClaimConflict(t *testing.T) {
	r := newSagaRig[orderState](t, timedOrderSaga{})
	s, errs := newTimeoutScheduler(t, r)
	r.runTo(itemsReserved{})
	r.clock.Advance(2 * sagaTimeout)
	r.sagas.afterLoad = func() {
		// Another run moves the saga on between the handler's load and its claim.
		must(t, r.sagas.SagaStoreAdapter.Save(context.Background(), r.record().SaveInput()))
	}
	before := r.record()
	runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Dropped: 1})
	if got := errs.take(); len(got) != 1 || !hasCode(got[0], tarodomain.CodeOptimisticConcurrency) {
		t.Errorf("reported %v", got)
	}
	if rec := r.record(); rec.Status != tarodomain.SagaRunning || rec.Version != before.Version+1 {
		t.Errorf("saga %s v%d", rec.Status, rec.Version)
	}
	if got := r.sentDo(); len(got) != 0 || len(r.sleeper.Delays()) != 0 {
		t.Errorf("dispatched %v or retried", got)
	}
}

// timeout.throw-leaves-saga: a retryable handler error leaves the saga for
// the next run, which makes the same event; a non-retryable one fails it.
func TestSagaTimeoutHandlerErrors(t *testing.T) {
	t.Run("retryable", func(t *testing.T) {
		r := newSagaRig[orderState](t, timedOrderSaga{err: tarodomain.NewInfrastructureError("DOWN", "the handler is down")})
		s, errs := newTimeoutScheduler(t, r)
		r.runTo(itemsReserved{})
		before := r.record()
		r.clock.Advance(2 * sagaTimeout)
		runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, RetryLater: 1})
		runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, RetryLater: 1})
		if len(errs.take()) != 2 {
			t.Error("each run reports the error")
		}
		if rec := r.record(); rec.Status != tarodomain.SagaRunning || rec.Version != before.Version {
			t.Errorf("saga %s v%d", rec.Status, rec.Version)
		}
	})
	t.Run("non-retryable", func(t *testing.T) {
		r := newSagaRig[orderState](t, timedOrderSaga{err: tarodomain.NewDomainError("NOPE", "refused")})
		s, errs := newTimeoutScheduler(t, r)
		r.runTo(itemsReserved{})
		r.clock.Advance(2 * sagaTimeout)
		runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Failed: 1, Stuck: 1})
		if len(errs.take()) != 1 {
			t.Error("the error isn't reported")
		}
		checkStuck(t, r, []string{"release"})
		if got := r.sentDo(); len(got) != 0 {
			t.Errorf("dispatched %v", got)
		}
	})
	t.Run("non-retryable after the claim", func(t *testing.T) {
		r := newSagaRig[orderState](t, timedOrderSaga{})
		s, errs := newTimeoutScheduler(t, r)
		r.runTo(itemsReserved{}, cardCharged{Amount: 50})
		r.onDispatch = func(_ context.Context, c tarodomain.AnyCommand) error {
			if doOf(c) == "refund" {
				return tarodomain.NewDomainError("REFUND_REFUSED", "refused")
			}
			return nil
		}
		r.clock.Advance(2 * sagaTimeout)
		// The claim moved the version on; giving up reloads it.
		runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Failed: 1, Stuck: 1})
		if got := errs.take(); len(got) != 1 || !hasCode(got[0], "REFUND_REFUSED") {
			t.Errorf("reported %v", got)
		}
		checkStuck(t, r, []string{"release", "refund"})
		if got := r.sentDo(); !slices.Equal(got, []string{"notify", "refund"}) {
			t.Errorf("dispatched %v", got)
		}
	})
}

// A cancelled ctx stops the run before it touches a saga.
func TestSagaTimeoutCancelled(t *testing.T) {
	r := newSagaRig[orderState](t, timedOrderSaga{})
	s, _ := newTimeoutScheduler(t, r)
	r.runTo(itemsReserved{})
	r.clock.Advance(2 * sagaTimeout)
	ctx, cancel := context.WithCancel(r.ctx())
	cancel()
	if _, err := s.Run(ctx); err == nil {
		t.Error("a cancelled run returned no error")
	}
	if rec := r.record(); rec.Status != tarodomain.SagaRunning {
		t.Errorf("saga %s", rec.Status)
	}
}
