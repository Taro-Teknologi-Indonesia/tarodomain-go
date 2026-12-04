package tarodomain_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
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
	if marked, err := r.processed.ProcessedEventStore.Exists(context.Background(), "TimedOrder", r.sagaID.String(), timeoutID); err != nil || marked {
		t.Errorf("the SagaTimeout was marked (%v)", err)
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

// checkStuck checks the saga was given up on (P20): FAILED with reason
// compensation-stuck, the steps left undone kept on its stack, and one
// SAGA_COMPENSATION_STUCK dead letter under the SagaTimeout eventID that
// names them and carries the error with code. It returns the dead letter.
func checkStuck[S any](t *testing.T, r *sagaRig[S], left []string, eventID tarodomain.UUID, code tarodomain.ErrorCode) tarodomain.DeadLetterEntry {
	t.Helper()
	rec := r.record()
	if rec.Status != tarodomain.SagaFailed || rec.FailureReason != tarodomain.SagaCompensationStuckReason ||
		!slices.Equal(rec.Compensations, left) {
		t.Errorf("saga %s %q %v, want FAILED %q %v", rec.Status, rec.FailureReason, rec.Compensations,
			tarodomain.SagaCompensationStuckReason, left)
	}
	letters := deadLetters(t, r)
	if len(letters) != 1 {
		t.Fatalf("%d dead letters, want 1", len(letters))
	}
	d := letters[0]
	var stuck tarodomain.SagaCompensationStuck
	must(t, json.Unmarshal(d.EventData, &stuck))
	if d.HandlerName != r.def.SagaType() || d.EventType != tarodomain.SagaTimeoutEventName || d.EventID != eventID ||
		d.CorrelationID != r.sagaID || d.ErrorCode != string(tarodomain.CodeSagaCompensationStuck) ||
		!strings.Contains(d.ErrorMessage, string(code)) {
		t.Errorf("dead letter %+v", d.DeadLetterInput)
	}
	if stuck.SagaType != r.def.SagaType() || stuck.SagaID != r.sagaID || !slices.Equal(stuck.Steps, left) {
		t.Errorf("payload %+v", stuck)
	}
	return d
}

func deadLetters[S any](t *testing.T, r *sagaRig[S]) []tarodomain.DeadLetterEntry {
	t.Helper()
	got, err := r.deadLetters.List(context.Background(), r.def.SagaType(), 0)
	must(t, err)
	return got
}

// timeoutID is the ID of the SagaTimeout a run makes for the saga as rec.
func timeoutID[S any](r *sagaRig[S], rec tarodomain.SagaRecord) tarodomain.UUID {
	return tarodomain.SagaTimeoutEventID(r.def.SagaType(), r.sagaID, rec.UpdatedAt)
}

// refuse makes the dispatch of the named command fail with a non-retryable
// error.
func refuse[S any](r *sagaRig[S], do string) {
	r.onDispatch = func(_ context.Context, c tarodomain.AnyCommand) error {
		if doOf(c) == do {
			return tarodomain.NewDomainError("REFUSED", do+" refused")
		}
		return nil
	}
}

func TestSagaTimeoutCompensating(t *testing.T) {
	// Within its window, a timed-out COMPENSATING saga gets a SagaTimeout and
	// its stack pops on, without a claim and without the SagaTimeout route
	// running again (design table).
	t.Run("timeout.resumes-compensating", func(t *testing.T) {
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
		if len(deadLetters(t, r)) != 0 {
			t.Error("a resumed saga was dead-lettered")
		}
	})

	// A resume whose first dispatch fails saves nothing, so the saga's
	// version and UpdatedAt stay as the query read them and its window keeps
	// running.
	t.Run("timeout.resume-saves-only-on-pop", func(t *testing.T) {
		r := newSagaRig[orderState](t, timedOrderSaga{})
		s, errs := newTimeoutScheduler(t, r)
		before := r.seed(tarodomain.SagaCompensating, "charge", []string{"release", "refund"}, orderState{Amount: 50, Charged: 50})
		r.onDispatch = func(context.Context, tarodomain.AnyCommand) error {
			return tarodomain.NewInfrastructureError("DOWN", "the payment service is down")
		}
		r.clock.Advance(2 * sagaTimeout)
		r.log.take()
		runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, RetryLater: 1})
		if rec := r.record(); rec.Version != before.Version || !rec.UpdatedAt.Equal(before.UpdatedAt) {
			t.Errorf("a failed resume wrote the saga: v%d at %s", rec.Version, rec.UpdatedAt)
		}
		if got := r.log.take(); !slices.Equal(got, []string{"dispatch refund"}) {
			t.Errorf("ops %q", got)
		}
		if len(errs.take()) != 1 {
			t.Error("the error isn't reported")
		}
	})

	// Past the window the run gives up without calling the handler.
	t.Run("timeout.gives-up-past-window", func(t *testing.T) {
		r := newSagaRig[orderState](t, timedOrderSaga{})
		s, _ := newTimeoutScheduler(t, r)
		before := r.seed(tarodomain.SagaCompensating, "charge", []string{"release", "refund"}, orderState{Amount: 50, Charged: 50})
		r.clock.Set(before.UpdatedAt.Add(s.CompensationWindow()))
		runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Failed: 1, Stuck: 1})
		checkStuck(t, r, []string{"release", "refund"}, timeoutID(r, before), tarodomain.CodeSagaCompensationStuck)
		if got := r.sentDo(); len(got) != 0 {
			t.Errorf("a saga past its window dispatched %v", got)
		}
	})

	// A non-retryable error gives up at once, before the claim or after it.
	// After it, the reloaded version is the claim's, not the query's.
	t.Run("timeout.gives-up-on-fatal-error", func(t *testing.T) {
		t.Run("from the route", func(t *testing.T) {
			r := newSagaRig[orderState](t, timedOrderSaga{err: tarodomain.NewDomainError("NOPE", "refused")})
			s, errs := newTimeoutScheduler(t, r)
			r.runTo(itemsReserved{})
			before := r.record()
			r.clock.Advance(2 * sagaTimeout)
			runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Failed: 1, Stuck: 1})
			if len(errs.take()) != 1 {
				t.Error("the error isn't reported")
			}
			checkStuck(t, r, []string{"release"}, timeoutID(r, before), "NOPE")
			if got := r.sentDo(); len(got) != 0 {
				t.Errorf("dispatched %v", got)
			}
		})
		t.Run("after the claim", func(t *testing.T) {
			r := newSagaRig[orderState](t, timedOrderSaga{})
			s, errs := newTimeoutScheduler(t, r)
			r.runTo(itemsReserved{}, cardCharged{Amount: 50})
			before := r.record()
			refuse(r, "refund")
			r.clock.Advance(2 * sagaTimeout)
			runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Failed: 1, Stuck: 1})
			if got := errs.take(); len(got) != 1 || !hasCode(got[0], "REFUSED") {
				t.Errorf("reported %v", got)
			}
			checkStuck(t, r, []string{"release", "refund"}, timeoutID(r, before), "REFUSED")
			if got := r.sentDo(); !slices.Equal(got, []string{"notify", "refund"}) {
				t.Errorf("dispatched %v", got)
			}
		})
	})

	// Giving up reloads the saga: one that has ended, and one whose versioned
	// fail conflicts, are left as they are, with no dead letter.
	t.Run("timeout.give-up-leaves-moved-saga", func(t *testing.T) {
		for name, change := range map[string]func(*tarodomain.SagaRecord){
			"ended":    func(rec *tarodomain.SagaRecord) { rec.Status = tarodomain.SagaFailed },
			"conflict": func(rec *tarodomain.SagaRecord) { rec.Version++ },
		} {
			t.Run(name, func(t *testing.T) {
				r := newSagaRig[orderState](t, timedOrderSaga{})
				s, _ := newTimeoutScheduler(t, r)
				before := r.seed(tarodomain.SagaCompensating, "charge", []string{"release"}, orderState{})
				reloaded := before
				change(&reloaded)
				r.sagas.stale = &reloaded
				r.clock.Advance(s.CompensationWindow())
				got, err := s.Run(r.ctx())
				must(t, err)
				if got.Stuck != 0 || got.Failed != 0 {
					t.Errorf("run %+v", got)
				}
				if rec := r.record(); rec.Status != tarodomain.SagaCompensating || rec.Version != before.Version {
					t.Errorf("saga %s v%d", rec.Status, rec.Version)
				}
				if n := len(deadLetters(t, r)); n != 0 {
					t.Errorf("%d dead letters", n)
				}
			})
		}
	})

	// A saga type with no SagaTimeout route resumes a compensating saga
	// like any other; "timeout" is for a RUNNING saga only (§19.1).
	t.Run("timeout.compensating-without-handler-resumed", func(t *testing.T) {
		r := newSagaRig[orderState](t, orderSaga{})
		s, _ := newTimeoutScheduler(t, r)
		r.seed(tarodomain.SagaCompensating, "charge", []string{"release"}, orderState{})
		r.clock.Advance(2 * sagaTimeout)
		runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Handled: 1})
		if got := r.sentDo(); !slices.Equal(got, []string{"release"}) {
			t.Errorf("dispatched %v", got)
		}
		if rec := r.record(); rec.Status != tarodomain.SagaFailed || rec.FailureReason == tarodomain.SagaTimeoutFailureReason ||
			len(rec.Compensations) != 0 {
			t.Errorf("saga %s %q %v", rec.Status, rec.FailureReason, rec.Compensations)
		}
	})
}

// Replaying a SAGA_COMPENSATION_STUCK dead letter runs the steps left,
// newest first, a versioned pop each; the saga stays FAILED. The entry is
// deleted on success and stays on failure, with the steps that ran popped.
func TestSagaReplayCompensationStuck(t *testing.T) {
	// dead-letters.replay-compensation-stuck is named by Step 8.8's test of
	// Replay(id), which also records the failed replay's new error.
	t.Run("runs the steps left", func(t *testing.T) {
		r := newSagaRig[orderState](t, timedOrderSaga{})
		s, _ := newTimeoutScheduler(t, r)
		r.runTo(itemsReserved{}, cardCharged{Amount: 50})
		refuse(r, "refund")
		r.clock.Advance(2 * sagaTimeout)
		runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, Failed: 1, Stuck: 1})
		refundID := r.takeSent()[1].Envelope().ID
		entry := deadLetters(t, r)[0]

		// The refund goes through now, the release doesn't.
		refuse(r, "release")
		r.log.take()
		if err := r.handler.ReplayCompensationStuck(r.ctx(), entry); !hasCode(err, "REFUSED") {
			t.Fatalf("replay: %v", err)
		}
		sent := r.takeSent()
		if len(sent) != 2 || doOf(sent[0]) != "refund" || sent[0].Envelope().ID != refundID {
			t.Errorf("the refund wasn't resent under its ID: %v", sent)
		}
		if rec := r.record(); rec.Status != tarodomain.SagaFailed || !slices.Equal(rec.Compensations, []string{"release"}) {
			t.Errorf("saga %s %v", rec.Status, rec.Compensations)
		}
		if len(deadLetters(t, r)) != 1 {
			t.Error("a failed replay deleted the entry")
		}

		r.onDispatch = nil
		must(t, r.handler.ReplayCompensationStuck(r.ctx(), entry))
		if got := r.sentDo(); !slices.Equal(got, []string{"release"}) {
			t.Errorf("dispatched %v", got)
		}
		rec := r.record()
		if rec.Status != tarodomain.SagaFailed || len(rec.Compensations) != 0 ||
			rec.FailureReason != tarodomain.SagaCompensationStuckReason {
			t.Errorf("saga %s %v %q", rec.Status, rec.Compensations, rec.FailureReason)
		}
		if len(deadLetters(t, r)) != 0 {
			t.Error("a replayed entry wasn't deleted")
		}
		want := []string{"dispatch refund", "save FAILED [release]", "dispatch release", "dispatch release", "save FAILED []"}
		if got := r.log.take(); !slices.Equal(got, want) {
			t.Errorf("ops\n got %q\nwant %q", got, want)
		}
	})
	t.Run("other entry", func(t *testing.T) {
		r := newSagaRig[orderState](t, timedOrderSaga{})
		other := tarodomain.DeadLetterEntry{DeadLetterInput: tarodomain.DeadLetterInput{
			HandlerName: r.def.SagaType(), ErrorCode: string(tarodomain.CodeSagaEventEarly),
		}}
		if err := r.handler.ReplayCompensationStuck(r.ctx(), other); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
			t.Errorf("got %v", err)
		}
	})
}

// The compensation window: the saga type's, else the longer of 24 hours and
// twice the timeout; one no longer than the timeout is refused. The build's
// check of saga.compensation-window comes with Step 9.2.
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
	s, err := tarodomain.NewSagaTimeoutScheduler(set.handler, 30*time.Minute)
	must(t, err)
	if s.CompensationWindow() != time.Hour || set.def.CompensationWindow() != time.Hour {
		t.Errorf("window %s", s.CompensationWindow())
	}
	if _, err := tarodomain.NewSagaTimeoutScheduler(set.handler, time.Hour); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
		t.Errorf("a window as long as the timeout: %v", err)
	}
	if _, err := tarodomain.NewSagaDefinition[orderState](windowSaga{}); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
		t.Errorf("zero window: %v", err)
	}
	noUnits := handlerWith(t, r, func(c *tarodomain.SagaEventHandlerConfig) { c.NewUnit = nil })
	if _, err := tarodomain.NewSagaTimeoutScheduler(noUnits, sagaTimeout); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
		t.Errorf("a handler without units of work: %v", err)
	}
}

// handlerWith returns a handler of the rig's saga on the rig's stores, with
// change applied to its config.
func handlerWith[S any](t *testing.T, r *sagaRig[S], change func(*tarodomain.SagaEventHandlerConfig)) *tarodomain.SagaEventHandler[S] {
	t.Helper()
	cfg := tarodomain.SagaEventHandlerConfig{
		Sagas: r.sagas, Processed: r.processed, DeadLetters: r.deadLetters,
		Dispatch: r.dispatch, NewUnit: r.provider.CreateUnitOfWork, Checker: r.checker,
	}
	change(&cfg)
	h, err := tarodomain.NewSagaEventHandler(r.def, cfg)
	must(t, err)
	return h
}

// failingLetters is a dead letter store whose writes fail.
type failingLetters struct{ tarodomain.DeadLetterStore }

func (failingLetters) Write(context.Context, tarodomain.DeadLetterInput) (int64, error) {
	return 0, tarodomain.NewInfrastructureError("DOWN", "the dead letter store is down")
}

// Giving up is one unit of work: a dead letter write that fails rolls the
// fail back, and with no unit to be had nothing is written.
func TestSagaTimeoutGiveUpIsOneWrite(t *testing.T) {
	for name, change := range map[string]func(*tarodomain.SagaEventHandlerConfig){
		"dead letter fails": func(c *tarodomain.SagaEventHandlerConfig) {
			c.DeadLetters = failingLetters{c.DeadLetters}
		},
		"no unit": func(c *tarodomain.SagaEventHandlerConfig) {
			c.NewUnit = func() tarodomain.UnitOfWork { return nil }
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSagaRig[orderState](t, timedOrderSaga{})
			errs := &timeoutErrors{}
			s, err := tarodomain.NewSagaTimeoutScheduler(handlerWith(t, r, change), sagaTimeout,
				tarodomain.OnSagaTimeoutError(errs.hook))
			must(t, err)
			before := r.seed(tarodomain.SagaCompensating, "charge", []string{"release"}, orderState{})
			r.clock.Advance(s.CompensationWindow())
			runTimeouts(t, r, s, tarodomain.TimeoutRun{Examined: 1, RetryLater: 1})
			if rec := r.record(); rec.Status != tarodomain.SagaCompensating || rec.Version != before.Version {
				t.Errorf("saga %s v%d", rec.Status, rec.Version)
			}
			if n := len(deadLetters(t, r)); n != 0 {
				t.Errorf("%d dead letters", n)
			}
			if got := errs.take(); len(got) != 1 {
				t.Errorf("reported %v", got)
			}
		})
	}
}

// windowSaga is the timed order saga with its own compensation window.
type windowSaga struct{ window time.Duration }

func (windowSaga) SagaType() string { return "WindowOrder" }

func (w windowSaga) Routes(r *tarodomain.SagaRoutes[orderState]) {
	timedOrderSaga{}.Routes(r)
	r.CompensationWindow(w.window)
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
// the next run, which makes the same event.
func TestSagaTimeoutRetryableError(t *testing.T) {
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
}

// A ctx cancelled during a handling stops the run there: the dispatch's
// cancellation is returned, not counted, and the saga is left as it was.
func TestSagaTimeoutCancelled(t *testing.T) {
	r := newSagaRig[orderState](t, timedOrderSaga{})
	s, errs := newTimeoutScheduler(t, r)
	before := r.seed(tarodomain.SagaCompensating, "charge", []string{"release"}, orderState{})
	r.clock.Advance(2 * sagaTimeout)
	ctx, cancel := context.WithCancel(r.ctx())
	defer cancel()
	r.onDispatch = func(ctx context.Context, _ tarodomain.AnyCommand) error {
		cancel()
		return ctx.Err()
	}
	got, err := s.Run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("run error %v", err)
	}
	if got != (tarodomain.TimeoutRun{Examined: 1}) {
		t.Errorf("run %+v", got)
	}
	if rec := r.record(); rec.Status != tarodomain.SagaCompensating || rec.Version != before.Version {
		t.Errorf("saga %s v%d", rec.Status, rec.Version)
	}
	if len(errs.take()) != 0 || len(deadLetters(t, r)) != 0 {
		t.Error("a cancellation was reported or dead-lettered")
	}
}

// Run refuses an active unit of work: a pop saved before its failed
// dispatch would commit with the caller's unit (P18).
func TestSagaTimeoutRefusesAnActiveUnit(t *testing.T) {
	r := newSagaRig[orderState](t, timedOrderSaga{})
	s, _ := newTimeoutScheduler(t, r)
	before := r.seed(tarodomain.SagaCompensating, "charge", []string{"release", "refund"}, orderState{})
	r.clock.Advance(2 * sagaTimeout)
	err := tarodomain.ExecuteInUnit(r.ctx(), r.provider.CreateUnitOfWork(), func(ctx context.Context) error {
		_, err := s.Run(ctx)
		return err
	})
	if !hasCode(err, tarodomain.CodeInvalidConfiguration) {
		t.Errorf("got %v", err)
	}
	if rec := r.record(); rec.Version != before.Version || len(r.takeSent()) != 0 {
		t.Errorf("the run wrote or dispatched: v%d", rec.Version)
	}
}
