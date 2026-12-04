package tarodomain

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"
)

// A transfer saga in miniature: withdraw, then deposit.

type pmTransferStarted struct{ Amount int }

func (pmTransferStarted) EventName() string { return "PMTransferStarted" }

type pmWithdrawn struct{}

func (pmWithdrawn) EventName() string { return "PMWithdrawn" }

type pmDeposited struct{ Ref string }

func (pmDeposited) EventName() string { return "PMDeposited" }

type pmDepositFailed struct{}

func (pmDepositFailed) EventName() string { return "PMDepositFailed" }

type pmUnrelated struct{}

func (pmUnrelated) EventName() string { return "PMUnrelated" }

type pmCmd struct {
	Kind   string
	Amount int
	Ref    string
}

func (pmCmd) CommandName() string { return "PMCmd" }

type pmState struct {
	Amount int
	Steps  []string
	Ref    string
}

type pmSaga struct {
	// failDeposit makes the PMDeposited handler fail after changing state.
	failDeposit bool
	// unknownComp makes the PMWithdrawn handler register a name with no factory.
	unknownComp bool
}

func (pmSaga) SagaType() string { return "PMTransfer" }

func (p pmSaga) Routes(r *SagaRoutes[pmState]) {
	r.Steps("withdraw", "deposit")
	StartsWhen(r, func(c *SagaCtx[pmState], e Recorded[pmTransferStarted]) ([]Command, error) {
		c.State.Amount = e.Event.Amount
		return []Command{pmCmd{Kind: "withdraw", Amount: e.Event.Amount}}, nil
	})
	ContinueWhen(r, "withdraw", func(c *SagaCtx[pmState], _ Recorded[pmWithdrawn]) ([]Command, error) {
		c.State.Steps = append(c.State.Steps, "withdraw")
		if p.unknownComp {
			c.RegisterCompensation("nope")
		}
		c.RegisterCompensation("refund")
		return []Command{pmCmd{Kind: "deposit", Amount: c.State.Amount}}, nil
	})
	CompletedWhen(r, "deposit", func(c *SagaCtx[pmState], e Recorded[pmDeposited]) ([]Command, error) {
		c.State.Ref = e.Event.Ref
		c.RegisterCompensation("reverse")
		if p.failDeposit {
			return nil, errors.New("boom")
		}
		return []Command{pmCmd{Kind: "notify"}}, nil
	})
	CompensateWhen(r, "deposit", func(c *SagaCtx[pmState], _ Recorded[pmDepositFailed]) ([]Command, error) {
		c.SetFailureReason("deposit failed")
		return nil, nil
	})
	DefineCompensation(r, "refund", func(s pmState) []Command {
		return []Command{pmCmd{Kind: "refund", Amount: s.Amount}}
	})
	DefineCompensation(r, "reverse", func(s pmState) []Command {
		return []Command{pmCmd{Kind: "reverse", Amount: s.Amount, Ref: s.Ref}, pmCmd{Kind: "audit"}}
	})
}

var (
	pmEpoch  = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pmSagaID = mustUUID("0190a5b2-7c3e-7000-8000-0000000000aa")
)

func mustUUID(s string) UUID {
	u, err := ParseUUID(s)
	if err != nil {
		panic(err)
	}
	return u
}

func pmEvent(t *testing.T, payload Event, n int) DomainEvent {
	t.Helper()
	d, err := NewDomainEvent(EventEnvelope{
		ID: DerivedUUIDv7("pm-event", n, pmEpoch.UnixMilli()), CorrelationID: pmSagaID,
		Metadata: MustMetadata(map[string]any{"n": n}), OccurredAt: pmEpoch.Add(time.Duration(n) * time.Second),
	}, payload)
	pmMust(t, err)
	return d
}

func pmDef(t *testing.T, p ProcessManager[pmState]) *SagaDefinition[pmState] {
	t.Helper()
	d, err := NewSagaDefinition[pmState](p)
	pmMust(t, err)
	return d
}

// pmSaved saves the instance into a record, as a store would, and restores it.
func pmSaved(t *testing.T, s *SagaInstance[pmState], prev SagaRecord) (*SagaInstance[pmState], SagaRecord) {
	t.Helper()
	in, err := s.ToSaveInput()
	pmMust(t, err)
	rec, err := prev.Saved(in, pmEpoch)
	pmMust(t, err)
	out, err := s.def.Restore(rec)
	pmMust(t, err)
	return out, rec
}

func pmHandle(t *testing.T, s *SagaInstance[pmState], e DomainEvent) []AnyCommand {
	t.Helper()
	cmds, err := s.Handle(e)
	pmMust(t, err)
	return cmds
}

func pmKinds(cmds []AnyCommand) []string {
	var out []string
	for _, c := range cmds {
		out = append(out, c.Payload().(pmCmd).Kind)
	}
	return out
}

func TestSagaCommandIDVectors(t *testing.T) {
	t.Run("ids.saga-command-vector", func(t *testing.T) {
		got := SagaCommandID("TransferSaga", mustUUID("0190a5b2-7c3e-7000-8000-000000000001"), 0, pmEpoch)
		if want := "019b76da-a800-7c31-920e-4dc7d8a061fd"; got.String() != want {
			t.Errorf("got %s, want %s", got, want)
		}
	})
	t.Run("ids.compensation-command-vector", func(t *testing.T) {
		got := CompensationCommandID("TransferSaga", pmSagaID, 1, "refundWithdrawal", 0, pmEpoch)
		if want := "019b76da-a800-72c5-bb95-a1ce0e8fb2dc"; got.String() != want {
			t.Errorf("got %s, want %s", got, want)
		}
	})
	t.Run("ids.late-step-command-vector", func(t *testing.T) {
		got := LateStepCommandID("TransferSaga", pmSagaID, "refundWithdrawal", 0, pmEpoch)
		if want := "019b76da-a800-76ae-bbae-7d0b71e24743"; got.String() != want {
			t.Errorf("got %s, want %s", got, want)
		}
	})
}

func TestSagaCommandEnvelope(t *testing.T) {
	t.Run("ids.saga-command-id-replaced", func(t *testing.T) {
		def := pmDef(t, pmSaga{})
		start := pmEvent(t, pmTransferStarted{Amount: 5}, 1)
		a := pmHandle(t, def.New(), start)
		b := pmHandle(t, def.New(), start)
		if len(a) != 1 || a[0].Envelope().ID != b[0].Envelope().ID {
			t.Fatalf("handling the same event twice gave different IDs: %v / %v", a, b)
		}
		env := a[0].Envelope()
		if env.ID != SagaCommandID("PMTransfer", start.Envelope().ID, 0, start.Envelope().OccurredAt) {
			t.Errorf("ID %s isn't derived from the saga type, event and index", env.ID)
		}
		if env.CorrelationID != pmSagaID || env.CausationID != start.Envelope().ID {
			t.Errorf("correlation %s / causation %s, want the saga ID and the event", env.CorrelationID, env.CausationID)
		}
		if !env.Timestamp.Equal(start.Envelope().OccurredAt) || !env.Metadata.Equal(start.Envelope().Metadata) {
			t.Errorf("timestamp %v / metadata %v should come from the event", env.Timestamp, env.Metadata)
		}
		if a[0].Name() != "PMCmd" {
			t.Errorf("name %q", a[0].Name())
		}
	})
}

func TestSagaHappyPathAndRoundTrip(t *testing.T) {
	def := pmDef(t, pmSaga{})
	s := def.New()
	if s.Status() != SagaInitial || s.Version() != 0 {
		t.Fatalf("new saga: %s v%d", s.Status(), s.Version())
	}
	if _, err := s.ToSaveInput(); !isCode(err, CodeInvalidSagaTransition) {
		t.Errorf("saving an unstarted saga: %v", err)
	}
	pmHandle(t, s, pmEvent(t, pmTransferStarted{Amount: 7}, 1))
	if s.SagaID() != pmSagaID || s.Status() != SagaStateRunning || s.CurrentStep() != "" {
		t.Fatalf("after start: %s %s %q", s.SagaID(), s.Status(), s.CurrentStep())
	}
	s, rec := pmSaved(t, s, SagaRecord{})
	if s.Version() != 1 || rec.State == nil {
		t.Fatalf("restored at v%d", s.Version())
	}

	if got := pmKinds(pmHandle(t, s, pmEvent(t, pmWithdrawn{}, 2))); !slices.Equal(got, []string{"deposit"}) {
		t.Errorf("withdrawn → %v", got)
	}
	in, err := s.ToSaveInput()
	pmMust(t, err)
	if in.ExpectedVersion != 1 || in.CurrentStep != "withdraw" || !slices.Equal(in.Compensations, []string{"refund"}) ||
		in.CorrelationID != pmSagaID || in.Status != SagaRunning {
		t.Errorf("save input %+v", in)
	}
	var st pmState
	pmMust(t, json.Unmarshal(in.State, &st))
	if st.Amount != 7 || !slices.Equal(st.Steps, []string{"withdraw"}) {
		t.Errorf("state %+v", st)
	}
	s, rec = pmSaved(t, s, rec)
	if s.Version() != 2 || s.State().Amount != 7 || !slices.Equal(s.Compensations(), []string{"refund"}) {
		t.Fatalf("round trip lost data: v%d %+v %v", s.Version(), s.State(), s.Compensations())
	}

	if got := pmKinds(pmHandle(t, s, pmEvent(t, pmDeposited{Ref: "r1"}, 3))); !slices.Equal(got, []string{"notify"}) {
		t.Errorf("deposited → %v", got)
	}
	if s.Status() != SagaStateCompleted || s.CurrentStep() != "deposit" {
		t.Errorf("after completion: %s %q", s.Status(), s.CurrentStep())
	}
	s, rec = pmSaved(t, s, rec)
	if rec.CompletedAt.IsZero() || rec.Status != SagaCompleted {
		t.Errorf("record %+v", rec)
	}
	if _, err := s.Handle(pmEvent(t, pmWithdrawn{}, 4)); !isCode(err, CodeSagaAlreadyCompleted) {
		t.Errorf("event after completion: %v", err)
	}
	if _, err := s.Handle(pmEvent(t, pmUnrelated{}, 5)); !isCode(err, CodeSagaAlreadyCompleted) {
		t.Errorf("unrouted event after completion: %v", err)
	}
}

func TestSagaStateMachineThroughHandle(t *testing.T) {
	def := pmDef(t, pmSaga{})
	if _, err := def.New().Handle(pmEvent(t, pmWithdrawn{}, 1)); !isCode(err, CodeSagaNotStarted) {
		t.Errorf("continue before start: %v", err)
	}
	if _, err := def.New().Handle(pmEvent(t, pmUnrelated{}, 1)); !isCode(err, CodeSagaNotStarted) {
		t.Errorf("unrouted event before start: %v", err)
	}
	s := def.New()
	pmHandle(t, s, pmEvent(t, pmTransferStarted{Amount: 1}, 1))
	if _, err := s.Handle(pmEvent(t, pmTransferStarted{Amount: 1}, 2)); !isCode(err, CodeSagaAlreadyStarted) {
		t.Errorf("second start: %v", err)
	}
	before, _ := s.ToSaveInput()
	if cmds, err := s.Handle(pmEvent(t, pmUnrelated{}, 3)); err != nil || cmds != nil {
		t.Errorf("an unrouted event on a running saga is ignored: %v %v", cmds, err)
	}
	after, _ := s.ToSaveInput()
	if string(before.State) != string(after.State) || before.Status != after.Status {
		t.Error("an ignored event changed the saga")
	}
}

func TestSagaHandlerErrorLeavesSagaUnchanged(t *testing.T) {
	for name, p := range map[string]pmSaga{"handler error": {failDeposit: true}, "unknown compensation": {unknownComp: true}} {
		t.Run(name, func(t *testing.T) {
			def := pmDef(t, p)
			s := def.New()
			pmHandle(t, s, pmEvent(t, pmTransferStarted{Amount: 3}, 1))
			var err error
			if p.unknownComp {
				_, err = s.Handle(pmEvent(t, pmWithdrawn{}, 2))
				if !isCode(err, CodeInvalidConfiguration) {
					t.Errorf("unknown compensation name: %v", err)
				}
			} else {
				pmHandle(t, s, pmEvent(t, pmWithdrawn{}, 2))
				_, err = s.Handle(pmEvent(t, pmDeposited{Ref: "x"}, 3))
			}
			if err == nil {
				t.Fatal("want an error")
			}
			want := []string{}
			if !p.unknownComp {
				want = []string{"refund"}
			}
			if s.Status() != SagaStateRunning || s.State().Ref != "" || !slices.Equal(s.Compensations(), want) {
				t.Errorf("saga changed: %s %+v %v", s.Status(), s.State(), s.Compensations())
			}
		})
	}
}

// runningWithStack returns a saved saga that has withdrawn, with "refund" on
// its stack, started at pmEpoch.
func runningWithStack(t *testing.T, def *SagaDefinition[pmState]) (*SagaInstance[pmState], SagaRecord) {
	t.Helper()
	s := def.New()
	pmHandle(t, s, pmEvent(t, pmTransferStarted{Amount: 9}, 1))
	s, rec := pmSaved(t, s, SagaRecord{})
	pmHandle(t, s, pmEvent(t, pmWithdrawn{}, 2))
	return pmSaved(t, s, rec)
}

func TestSagaCompensationOneEntryAtATime(t *testing.T) {
	def := pmDef(t, pmSaga{})
	_, rec := runningWithStack(t, def)
	// Put a second entry on the stack by hand, as a later step would.
	rec.Compensations = []string{"refund", "reverse"}
	rec.State = json.RawMessage(`{"Amount":9,"Ref":"r9"}`)
	s, err := def.Restore(rec)
	pmMust(t, err)

	fail := pmEvent(t, pmDepositFailed{}, 3)
	if cmds := pmHandle(t, s, fail); len(cmds) != 0 {
		t.Errorf("compensateWhen returned %v", cmds)
	}
	if s.Status() != SagaStateCompensating || s.FailureReason() != "deposit failed" || s.CurrentStep() != "deposit" {
		t.Fatalf("after failure: %s %q %q", s.Status(), s.FailureReason(), s.CurrentStep())
	}
	first, err := s.PopCompensation(fail.Envelope())
	pmMust(t, err)
	if !slices.Equal(pmKinds(first), []string{"reverse", "audit"}) || s.Status() != SagaStateCompensating {
		t.Fatalf("first pop: %v, %s", pmKinds(first), s.Status())
	}
	if first[0].Payload().(pmCmd).Ref != "r9" {
		t.Error("the factory should get the state at pop time")
	}
	for i, c := range first {
		if want := CompensationCommandID("PMTransfer", pmSagaID, 2, "reverse", i, pmEpoch); c.Envelope().ID != want {
			t.Errorf("command %d: ID %s, want %s", i, c.Envelope().ID, want)
		}
		if c.Envelope().CausationID != fail.Envelope().ID || c.Envelope().CorrelationID != pmSagaID {
			t.Errorf("command %d envelope %+v", i, c.Envelope())
		}
	}
	// Save the pop, then resume from the record: the next entry, same IDs as
	// from any other run.
	s, rec = pmSaved(t, s, rec)
	if !slices.Equal(rec.Compensations, []string{"refund"}) || rec.Status != SagaCompensating {
		t.Fatalf("after first save: %+v", rec)
	}
	second, err := s.PopCompensation(fail.Envelope())
	pmMust(t, err)
	if !slices.Equal(pmKinds(second), []string{"refund"}) ||
		second[0].Envelope().ID != CompensationCommandID("PMTransfer", pmSagaID, 1, "refund", 0, pmEpoch) {
		t.Errorf("second pop: %v", second)
	}
	if s.Status() != SagaStateFailed {
		t.Fatalf("the pop that empties the stack fails the saga, got %s", s.Status())
	}
	_, rec = pmSaved(t, s, rec)
	if rec.Status != SagaFailed || rec.FailureReason != "deposit failed" || len(rec.Compensations) != 0 {
		t.Errorf("final record %+v", rec)
	}
	if _, err := s.PopCompensation(fail.Envelope()); !isCode(err, CodeInvalidSagaTransition) {
		t.Errorf("pop on a failed saga: %v", err)
	}
}

func TestSagaCompensationEdgeCases(t *testing.T) {
	def := pmDef(t, pmSaga{})
	t.Run("empty stack fails at once", func(t *testing.T) {
		s := def.New()
		pmHandle(t, s, pmEvent(t, pmTransferStarted{}, 1))
		s, _ = pmSaved(t, s, SagaRecord{})
		pmHandle(t, s, pmEvent(t, pmDepositFailed{}, 2))
		cmds, err := s.PopCompensation(pmEvent(t, pmDepositFailed{}, 2).Envelope())
		if err != nil || cmds != nil || s.Status() != SagaStateFailed {
			t.Errorf("%v %v %s", cmds, err, s.Status())
		}
	})
	t.Run("unknown stored name", func(t *testing.T) {
		_, rec := runningWithStack(t, def)
		rec.Compensations = []string{"refund", "renamed"}
		s, err := def.Restore(rec)
		pmMust(t, err)
		pmHandle(t, s, pmEvent(t, pmDepositFailed{}, 3))
		if _, err := s.PopCompensation(EventEnvelope{}); !isCode(err, CodeInvalidConfiguration) {
			t.Errorf("got %v", err)
		}
		if !slices.Equal(s.Compensations(), []string{"refund", "renamed"}) {
			t.Errorf("stack changed: %v", s.Compensations())
		}
	})
	t.Run("pop while running", func(t *testing.T) {
		s, _ := runningWithStack(t, def)
		if _, err := s.PopCompensation(EventEnvelope{}); !isCode(err, CodeInvalidSagaTransition) {
			t.Errorf("got %v", err)
		}
	})
	t.Run("default failure reason", func(t *testing.T) {
		d := pmDef(t, pmSaga{})
		s, _ := runningWithStack(t, d)
		d.routes["PMDepositFailed"][HandlerCompensateWhen] = sagaRoute[pmState]{step: "deposit",
			handle: func(*SagaCtx[pmState], DomainEvent) ([]Command, error) { return nil, nil }}
		pmHandle(t, s, pmEvent(t, pmDepositFailed{}, 3))
		if s.FailureReason() != "compensateWhen PMDepositFailed" {
			t.Errorf("reason %q", s.FailureReason())
		}
	})
}

func TestSagaLateSteps(t *testing.T) {
	def := pmDef(t, pmSaga{})
	t.Run("held while compensating", func(t *testing.T) {
		s, _ := runningWithStack(t, def)
		pmHandle(t, s, pmEvent(t, pmDepositFailed{}, 3))
		late := pmEvent(t, pmDeposited{Ref: "late"}, 4)
		if cmds := pmHandle(t, s, late); len(cmds) != 0 {
			t.Errorf("a held late step dispatched %v", pmKinds(cmds))
		}
		if s.Status() != SagaStateCompensating || !slices.Equal(s.Compensations(), []string{"refund", "reverse"}) {
			t.Fatalf("held: %s %v", s.Status(), s.Compensations())
		}
		cmds, err := s.PopCompensation(late.Envelope())
		pmMust(t, err)
		if !slices.Equal(pmKinds(cmds), []string{"reverse", "audit"}) || cmds[0].Payload().(pmCmd).Ref != "late" {
			t.Errorf("the late step's entry is popped first, with its state: %v", cmds)
		}
	})
	t.Run("undone after failure", func(t *testing.T) {
		s, rec := runningWithStack(t, def)
		pmHandle(t, s, pmEvent(t, pmDepositFailed{}, 3))
		_, err := s.PopCompensation(EventEnvelope{})
		pmMust(t, err)
		s, rec = pmSaved(t, s, rec)
		before, _ := s.ToSaveInput()

		late := pmEvent(t, pmDeposited{Ref: "late"}, 4)
		cmds := pmHandle(t, s, late)
		if !slices.Equal(pmKinds(cmds), []string{"reverse", "audit"}) || cmds[0].Payload().(pmCmd).Ref != "late" {
			t.Fatalf("undo commands: %v", cmds)
		}
		for i, c := range cmds {
			if want := LateStepCommandID("PMTransfer", pmSagaID, "reverse", i, rec.StartedAt); c.Envelope().ID != want {
				t.Errorf("command %d: ID %s, want %s", i, c.Envelope().ID, want)
			}
		}
		after, _ := s.ToSaveInput()
		if s.Status() != SagaStateFailed || string(before.State) != string(after.State) ||
			!slices.Equal(before.Compensations, after.Compensations) || before.CurrentStep != after.CurrentStep {
			t.Errorf("the failed saga changed: %+v → %+v", before, after)
		}
		if _, err := s.Handle(pmEvent(t, pmDepositFailed{}, 5)); !isCode(err, CodeSagaAlreadyCompleted) {
			t.Errorf("compensateWhen on a failed saga: %v", err)
		}
	})
}

type pmPrioritySaga struct{}

func (pmPrioritySaga) SagaType() string { return "PMPriority" }

func (pmPrioritySaga) Routes(r *SagaRoutes[pmState]) {
	r.Steps("only")
	tag := func(kind string) SagaHandler[pmState, pmWithdrawn] {
		return func(*SagaCtx[pmState], Recorded[pmWithdrawn]) ([]Command, error) {
			return []Command{pmCmd{Kind: kind}}, nil
		}
	}
	StartsWhen(r, func(*SagaCtx[pmState], Recorded[pmTransferStarted]) ([]Command, error) { return nil, nil })
	ContinueWhen(r, "only", tag("continue"))
	CompletedWhen(r, "only", tag("completed"))
	CompensateWhen(r, "only", tag("compensate"))
}

func TestSagaHandlerPriority(t *testing.T) {
	def := pmDef(t, pmPrioritySaga{})
	s := def.New()
	pmHandle(t, s, pmEvent(t, pmTransferStarted{}, 1))
	if got := pmKinds(pmHandle(t, s, pmEvent(t, pmWithdrawn{}, 2))); !slices.Equal(got, []string{"completed"}) {
		t.Errorf("completedWhen should win, got %v", got)
	}
	if s.Status() != SagaStateCompleted {
		t.Errorf("status %s", s.Status())
	}
}

type pmRoutesFunc func(r *SagaRoutes[pmState])

func (pmRoutesFunc) SagaType() string                                   { return "PMBad" }
func (f pmRoutesFunc) Routes(r *SagaRoutes[pmState])                    { f(r) }
func pmNoop[E Event](*SagaCtx[pmState], Recorded[E]) ([]Command, error) { return nil, nil }

type pmTimeout struct{}

func (pmTimeout) EventName() string { return SagaTimeoutEventName }

func TestSagaDefinitionChecks(t *testing.T) {
	start := func(r *SagaRoutes[pmState]) { StartsWhen(r, pmNoop[pmTransferStarted]) }
	cases := map[string]struct {
		routes func(r *SagaRoutes[pmState])
		code   ErrorCode
	}{
		"no StartsWhen": {func(r *SagaRoutes[pmState]) { r.Steps("a") }, CodeInvalidConfiguration},
		"duplicate handler": {func(r *SagaRoutes[pmState]) {
			r.Steps("a")
			start(r)
			start(r)
		}, CodeInvalidConfiguration},
		"one event, two steps": {func(r *SagaRoutes[pmState]) {
			r.Steps("a", "b")
			start(r)
			ContinueWhen(r, "a", pmNoop[pmWithdrawn])
			CompletedWhen(r, "b", pmNoop[pmWithdrawn])
		}, CodeInvalidConfiguration},
		"duplicate compensation": {func(r *SagaRoutes[pmState]) {
			r.Steps("a")
			start(r)
			DefineCompensation(r, "x", func(pmState) []Command { return nil })
			DefineCompensation(r, "x", func(pmState) []Command { return nil })
		}, CodeInvalidConfiguration},
		"nil handler": {func(r *SagaRoutes[pmState]) {
			r.Steps("a")
			StartsWhen[pmState, pmTransferStarted](r, nil)
		}, CodeInvalidConfiguration},
		"bad window":   {func(r *SagaRoutes[pmState]) { r.EarlyEventWindow(0) }, CodeInvalidConfiguration},
		"steps twice":  {func(r *SagaRoutes[pmState]) { r.Steps("a"); r.Steps("b") }, CodeInvalidConfiguration},
		"no steps":     {start, CodeSagaStepsUndeclared},
		"step missing": {func(r *SagaRoutes[pmState]) { r.Steps("a"); start(r); ContinueWhen(r, "", pmNoop[pmWithdrawn]) }, CodeSagaStepsUndeclared},
		"step unknown": {func(r *SagaRoutes[pmState]) { r.Steps("a"); start(r); ContinueWhen(r, "b", pmNoop[pmWithdrawn]) }, CodeSagaStepsUndeclared},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := NewSagaDefinition[pmState](pmRoutesFunc(c.routes)); !isCode(err, c.code) {
				t.Errorf("got %v, want %s", err, c.code)
			}
		})
	}

	ok, err := NewSagaDefinition[pmState](pmRoutesFunc(func(r *SagaRoutes[pmState]) {
		r.Steps("a")
		r.EarlyEventWindow(time.Minute)
		start(r)
		ContinueWhen(r, "a", pmNoop[pmWithdrawn])
		CompensateWhen(r, "", pmNoop[pmTimeout])
	}))
	pmMust(t, err)
	if step, has := ok.StepOf("PMWithdrawn"); !has || step != "a" {
		t.Errorf("StepOf = %q %v", step, has)
	}
	if _, has := ok.StepOf(SagaTimeoutEventName); has {
		t.Error("SagaTimeout reports on no step")
	}
	if !ok.Starts("PMTransferStarted") || ok.Starts("PMWithdrawn") || ok.EarlyEventWindow() != time.Minute {
		t.Error("definition accessors")
	}
	if got := ok.HandledEvents(); !slices.Equal(got, []string{"PMTransferStarted", "PMWithdrawn", SagaTimeoutEventName}) {
		t.Errorf("HandledEvents = %v", got)
	}
	if pmDef(t, pmSaga{}).EarlyEventWindow() != DefaultEarlyEventWindow {
		t.Error("default window")
	}
}

func TestSagaRestoreRejectsBadRecords(t *testing.T) {
	def := pmDef(t, pmSaga{})
	good := SagaRecord{SagaID: pmSagaID, SagaType: "PMTransfer", Status: SagaRunning, State: json.RawMessage(`{}`), Version: 3}
	for name, mutate := range map[string]func(*SagaRecord){
		"other type": func(r *SagaRecord) { r.SagaType = "Other" },
		"bad status": func(r *SagaRecord) { r.Status = "PAUSED" },
		"bad state":  func(r *SagaRecord) { r.State = json.RawMessage(`[1]`) },
	} {
		r := good
		mutate(&r)
		if _, err := def.Restore(r); !isCode(err, CodeSerializationError) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	s, err := def.Restore(good)
	pmMust(t, err)
	in, err := s.ToSaveInput()
	pmMust(t, err)
	if in.ExpectedVersion != 3 {
		t.Errorf("ExpectedVersion = %d, want the record's version (P1)", in.ExpectedVersion)
	}
	s.MarkSaved(pmEpoch)
	if s.Version() != 4 {
		t.Errorf("MarkSaved: v%d", s.Version())
	}
}

func pmMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
