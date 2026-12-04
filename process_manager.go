package tarodomain

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"time"
)

// DefaultEarlyEventWindow is how long an early saga event is retried before
// it is dead-lettered, unless the saga type sets its own (§13.1, P19).
const DefaultEarlyEventWindow = 15 * time.Minute

// SagaTimeoutEventName is the name of the event a saga timeout delivers
// (§19.2). Like the starting event, it reports on no step.
const SagaTimeoutEventName = "SagaTimeout"

// ProcessManager is a saga type (§13.1): long-running decision logic that
// turns events into commands. S is the saga's state, which must round-trip
// through encoding/json; it is saved with the saga after every event.
//
// Handlers are synchronous, take no context, and must be deterministic (P2):
// for a given event and state they return the same commands in the same
// order, reading no clock, random number or outside state.
type ProcessManager[S any] interface {
	// SagaType is the saga's unique type name. Its records and processed
	// events are stored under it.
	SagaType() string
	// Routes declares the saga's steps, handlers and compensations.
	Routes(r *SagaRoutes[S])
}

// SagaHandler handles one event for a saga. It may change c.State, register
// compensations, and return commands to dispatch. The framework sets each
// command's envelope (§13.1), replacing anything the handler set.
type SagaHandler[S any, E Event] func(c *SagaCtx[S], e Recorded[E]) ([]Command, error)

// CompensationFactory returns the commands that undo a step, from the
// saga's state at compensation time (§13.5). Like a handler, it must be
// deterministic.
type CompensationFactory[S any] func(state S) []Command

type sagaRoute[S any] struct {
	step   string
	handle func(c *SagaCtx[S], d DomainEvent) ([]Command, error)
}

// SagaRoutes is a saga type's route table. Fill it in Routes with Steps,
// StartsWhen, ContinueWhen, CompensateWhen, CompletedWhen and
// DefineCompensation. Errors are reported by NewSagaDefinition.
type SagaRoutes[S any] struct {
	routes        map[string]map[HandlerKind]sagaRoute[S]
	steps         []string
	stepsSet      bool
	compensations map[string]CompensationFactory[S]
	earlyWindow   time.Duration
	compWindow    time.Duration
	err           *Error
}

// Steps declares the saga's forward steps, in order (§13.1, P9). An event
// that reports on a step (every ContinueWhen, CompensateWhen and
// CompletedWhen route) names one of these.
func (r *SagaRoutes[S]) Steps(names ...string) {
	if r.err != nil {
		return
	}
	if r.stepsSet {
		r.fail(NewError(CodeInvalidConfiguration, "a saga declares its steps twice"))
		return
	}
	seen := map[string]bool{}
	for _, n := range names {
		if n == "" || seen[n] {
			r.fail(NewError(CodeInvalidConfiguration, fmt.Sprintf("saga step %q is empty or declared twice", n)).
				WithContext("step", n))
			return
		}
		seen[n] = true
	}
	r.steps, r.stepsSet = slices.Clone(names), true
}

// EarlyEventWindow sets how long an early event is retried before it is
// dead-lettered (§13.3, P19). The default is DefaultEarlyEventWindow.
func (r *SagaRoutes[S]) EarlyEventWindow(d time.Duration) {
	if r.err != nil {
		return
	}
	if d <= 0 {
		r.fail(NewError(CodeInvalidConfiguration, "a saga's early event window must be positive").
			WithContext("earlyEventWindow", d.String()))
		return
	}
	r.earlyWindow = d
}

// CompensationWindow sets how long after its last write a timed-out
// COMPENSATING saga is still resumed (§19.1, P20). Past it, the timeout
// scheduler gives up on the saga. The default is the longer of
// DefaultCompensationWindow and twice the saga type's timeout.
func (r *SagaRoutes[S]) CompensationWindow(d time.Duration) {
	if r.err != nil {
		return
	}
	if d <= 0 {
		r.fail(NewError(CodeInvalidConfiguration, "a saga's compensation window must be positive").
			WithContext("compensationWindow", d.String()))
		return
	}
	r.compWindow = d
}

func (r *SagaRoutes[S]) fail(err *Error) {
	if r.err == nil {
		r.err = err
	}
}

// StartsWhen routes the events named like E to a handler that starts the
// saga. The saga's ID is the event's correlation ID (§13.4).
func StartsWhen[S any, E Event](r *SagaRoutes[S], handler SagaHandler[S, E]) {
	addSagaRoute(r, HandlerStartsWhen, "", handler)
}

// ContinueWhen routes the events named like E, which report the success of
// step, to a handler that moves the saga on.
func ContinueWhen[S any, E Event](r *SagaRoutes[S], step string, handler SagaHandler[S, E]) {
	addSagaRoute(r, HandlerContinueWhen, step, handler)
}

// CompensateWhen routes the events named like E, which report the failure
// of step, to a handler that starts compensating. The framework then pops
// the compensation stack one entry at a time (§13.5). Step is empty only for
// SagaTimeout, which reports on no step.
func CompensateWhen[S any, E Event](r *SagaRoutes[S], step string, handler SagaHandler[S, E]) {
	addSagaRoute(r, HandlerCompensateWhen, step, handler)
}

// CompletedWhen routes the events named like E, which report the success of
// the last step, to a handler that completes the saga.
func CompletedWhen[S any, E Event](r *SagaRoutes[S], step string, handler SagaHandler[S, E]) {
	addSagaRoute(r, HandlerCompletedWhen, step, handler)
}

// DefineCompensation declares the factory for the compensation step name
// (§13.5). Handlers push the name with SagaCtx.RegisterCompensation.
func DefineCompensation[S any](r *SagaRoutes[S], name string, factory CompensationFactory[S]) {
	if r.err != nil {
		return
	}
	if name == "" || factory == nil {
		r.fail(NewError(CodeInvalidConfiguration, fmt.Sprintf("compensation %q has no name or no factory", name)).
			WithContext("compensation", name))
		return
	}
	if _, dup := r.compensations[name]; dup {
		r.fail(NewError(CodeInvalidConfiguration, "a saga defines compensation "+name+" twice").
			WithContext("compensation", name))
		return
	}
	if r.compensations == nil {
		r.compensations = map[string]CompensationFactory[S]{}
	}
	r.compensations[name] = factory
}

func addSagaRoute[S any, E Event](r *SagaRoutes[S], kind HandlerKind, step string, handler SagaHandler[S, E]) {
	if r.err != nil {
		return
	}
	t := reflect.TypeFor[E]()
	if t.Kind() == reflect.Pointer || t.Kind() == reflect.Interface {
		r.fail(NewError(CodeInvalidConfiguration,
			fmt.Sprintf("saga route for %s: the event type must be a non-pointer struct value", t)).
			WithContext("type", t.String()))
		return
	}
	var zero E
	name := zero.EventName()
	switch {
	case name == "":
		r.fail(NewError(CodeInvalidConfiguration, fmt.Sprintf("saga route for %s: the event has no name", t)).
			WithContext("type", t.String()))
		return
	case handler == nil:
		r.fail(NewError(CodeInvalidConfiguration, "saga route for "+name+": the handler is nil").
			WithContext("eventType", name))
		return
	}
	kinds := r.routes[name]
	if _, dup := kinds[kind]; dup {
		r.fail(NewError(CodeInvalidConfiguration, fmt.Sprintf("a saga has two %s handlers for %s", kind, name)).
			WithContext("eventType", name).WithContext("handlerKind", kind.String()))
		return
	}
	for other, route := range kinds {
		if other != HandlerStartsWhen && kind != HandlerStartsWhen && route.step != step {
			r.fail(NewError(CodeInvalidConfiguration,
				fmt.Sprintf("event %s reports on step %q in one saga handler and %q in another", name, route.step, step)).
				WithContext("eventType", name))
			return
		}
	}
	if kinds == nil {
		kinds = map[HandlerKind]sagaRoute[S]{}
		if r.routes == nil {
			r.routes = map[string]map[HandlerKind]sagaRoute[S]{}
		}
		r.routes[name] = kinds
	}
	kinds[kind] = sagaRoute[S]{step: step, handle: func(c *SagaCtx[S], d DomainEvent) ([]Command, error) {
		rec, ok := EventAs[E](d)
		if !ok {
			return nil, NewError(CodeInvalidConfiguration,
				fmt.Sprintf("event %s has payload type %T, but the saga routes it as %s", name, d.Payload(), t)).
				WithContext("eventType", name).WithContext("eventId", d.Envelope().ID.String())
		}
		return handler(c, rec)
	}}
}

// handlerPriority is the order in which an event's handlers are tried
// (§13.1): completedWhen > compensateWhen > continueWhen > startsWhen.
var handlerPriority = [...]HandlerKind{HandlerCompletedWhen, HandlerCompensateWhen, HandlerContinueWhen, HandlerStartsWhen}

// SagaDefinition is a checked saga type: its route table, steps and
// compensations. Make one with NewSagaDefinition, then saga instances with
// New and Restore.
type SagaDefinition[S any] struct {
	sagaType      string
	routes        map[string]map[HandlerKind]sagaRoute[S]
	steps         []string
	stepOf        map[string]string
	compensations map[string]CompensationFactory[S]
	earlyWindow   time.Duration
	compWindow    time.Duration
}

// NewSagaDefinition reads and checks the saga type's routes. An empty type,
// an invalid route table, or a saga without a StartsWhen route is
// INVALID_CONFIGURATION. Missing steps are SAGA_STEPS_UNDECLARED (P9): no
// Steps, a step route with no step (except SagaTimeout), or a step that
// Steps doesn't declare; the error names the type and each event at fault.
func NewSagaDefinition[S any](pm ProcessManager[S]) (*SagaDefinition[S], error) {
	if pm == nil {
		return nil, NewError(CodeInvalidConfiguration, "process manager is nil")
	}
	sagaType := pm.SagaType()
	if sagaType == "" {
		return nil, NewError(CodeInvalidConfiguration, fmt.Sprintf("process manager %T has no saga type", pm))
	}
	r := SagaRoutes[S]{earlyWindow: DefaultEarlyEventWindow}
	pm.Routes(&r)
	if r.err != nil {
		return nil, r.err.WithContext("sagaType", sagaType)
	}
	d := &SagaDefinition[S]{
		sagaType: sagaType, routes: r.routes, steps: r.steps, stepOf: map[string]string{},
		compensations: r.compensations, earlyWindow: r.earlyWindow, compWindow: r.compWindow,
	}
	starts := false
	declared := map[string]bool{}
	for _, s := range r.steps {
		declared[s] = true
	}
	var faulty []string
	for _, name := range d.HandledEvents() {
		for kind, route := range r.routes[name] {
			if kind == HandlerStartsWhen {
				starts = true
				continue
			}
			switch {
			case route.step == "" && name == SagaTimeoutEventName:
			case route.step == "" || !declared[route.step]:
				faulty = append(faulty, name)
			default:
				d.stepOf[name] = route.step
			}
		}
	}
	if !starts {
		return nil, NewError(CodeInvalidConfiguration, "saga "+sagaType+" has no StartsWhen route").
			WithContext("sagaType", sagaType)
	}
	if !r.stepsSet || len(faulty) > 0 {
		faulty = slices.Compact(faulty)
		msg := "saga " + sagaType + " declares no steps"
		if r.stepsSet {
			msg = fmt.Sprintf("saga %s has events with no declared step: %v", sagaType, faulty)
		}
		return nil, NewError(CodeSagaStepsUndeclared, msg).
			WithContext("sagaType", sagaType).WithContext("events", faulty)
	}
	return d, nil
}

// SagaType returns the saga's type name.
func (d *SagaDefinition[S]) SagaType() string { return d.sagaType }

// HandledEvents returns the names of the events the saga has routes for, in
// alphabetical order.
func (d *SagaDefinition[S]) HandledEvents() []string {
	names := make([]string, 0, len(d.routes))
	for n := range d.routes {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// Starts reports whether the event has a StartsWhen route.
func (d *SagaDefinition[S]) Starts(eventName string) bool {
	_, ok := d.routes[eventName][HandlerStartsWhen]
	return ok
}

// Steps returns the declared steps, in order.
func (d *SagaDefinition[S]) Steps() []string { return slices.Clone(d.steps) }

// StepOf returns the step the event reports on, and false for an event that
// reports on none (the starting event, SagaTimeout, or one without a route).
func (d *SagaDefinition[S]) StepOf(eventName string) (string, bool) {
	s, ok := d.stepOf[eventName]
	return s, ok
}

// EarlyEventWindow returns how long an early event is retried (P19).
func (d *SagaDefinition[S]) EarlyEventWindow() time.Duration { return d.earlyWindow }

// CompensationWindow returns the window the saga type sets with
// SagaRoutes.CompensationWindow, or 0 when it sets none and the timeout
// scheduler derives it (P20).
func (d *SagaDefinition[S]) CompensationWindow() time.Duration { return d.compWindow }

// New returns a saga that hasn't started: state SagaInitial, the zero S,
// version 0.
func (d *SagaDefinition[S]) New() *SagaInstance[S] {
	return &SagaInstance[S]{def: d, status: SagaInitial}
}

// Restore returns the saga stored in rec, keeping its version for the next
// save (P1). A record of another type, an unknown status, or state that
// doesn't fit S is SERIALIZATION_ERROR.
func (d *SagaDefinition[S]) Restore(rec SagaRecord) (*SagaInstance[S], error) {
	fail := func(msg string, cause error) (*SagaInstance[S], error) {
		e := NewError(CodeSerializationError, msg).
			WithContext("sagaType", d.sagaType).WithContext("sagaId", rec.SagaID.String())
		if cause != nil {
			e = e.WithCause(cause)
		}
		return nil, e
	}
	if rec.SagaType != d.sagaType {
		return fail(fmt.Sprintf("record of saga type %q restored as %q", rec.SagaType, d.sagaType), nil)
	}
	if _, err := ParseSagaStatus(string(rec.Status)); err != nil {
		return fail(fmt.Sprintf("saga has unknown status %q", rec.Status), err)
	}
	var state S
	if len(rec.State) > 0 {
		if err := json.Unmarshal(rec.State, &state); err != nil {
			return fail("saga state doesn't fit its type", err)
		}
	}
	return &SagaInstance[S]{
		def: d, sagaID: rec.SagaID, state: state, status: SagaStateOf(rec.Status),
		currentStep: rec.CurrentStep, failureReason: rec.FailureReason,
		compensations: NewCompensationStack(rec.Compensations...),
		version:       rec.Version, startedAt: rec.StartedAt,
	}, nil
}

// SagaCtx is what a saga handler works with: the saga's state, which it may
// change, and its compensation stack. Changes take effect only if the
// handler succeeds.
type SagaCtx[S any] struct {
	// State is the saga's state. A handler changes it in place.
	State S

	sagaID     UUID
	sagaType   string
	stack      CompensationStack
	registered []string
	known      map[string]CompensationFactory[S]
	reason     string
	err        *Error
}

// SagaID returns the saga's ID: the correlation ID of its starting event.
func (c *SagaCtx[S]) SagaID() UUID { return c.sagaID }

// SagaType returns the saga's type name.
func (c *SagaCtx[S]) SagaType() string { return c.sagaType }

// RegisterCompensation pushes the compensation step name onto the stack, to
// be undone if the saga compensates later (§13.5). A name without a
// DefineCompensation factory is INVALID_CONFIGURATION, returned from the
// handling as if the handler had failed.
func (c *SagaCtx[S]) RegisterCompensation(name string) {
	if c.err != nil {
		return
	}
	if _, ok := c.known[name]; !ok {
		c.err = NewError(CodeInvalidConfiguration, "saga "+c.sagaType+" has no compensation named "+name).
			WithContext("sagaType", c.sagaType).WithContext("compensation", name)
		return
	}
	c.stack.Push(name)
	c.registered = append(c.registered, name)
}

// Compensations returns the compensation step names on the stack, oldest
// first, including any this handler registered.
func (c *SagaCtx[S]) Compensations() []string { return c.stack.Names() }

// SetFailureReason sets the reason the saga records when a compensation
// this handler starts ends it as FAILED. The default names the handler kind
// and the event, such as "compensateWhen WithdrawalRejected".
func (c *SagaCtx[S]) SetFailureReason(reason string) { c.reason = reason }

// SagaInstance is one saga: its ID, state, status, current step, failure
// reason and compensation stack, and the version it was loaded at. It is
// not safe for concurrent use. Make one with SagaDefinition.New or Restore.
//
// SagaEventHandler drives it: Handle for each event, then, while the status
// is COMPENSATING, PopCompensation and a save per entry (§13.3, P7).
type SagaInstance[S any] struct {
	def           *SagaDefinition[S]
	sagaID        UUID
	state         S
	status        SagaState
	currentStep   string
	failureReason string
	compensations CompensationStack
	version       int64
	startedAt     time.Time
}

// SagaID returns the saga's ID; zero until a StartsWhen handler ran.
func (s *SagaInstance[S]) SagaID() UUID { return s.sagaID }

// SagaType returns the saga's type name.
func (s *SagaInstance[S]) SagaType() string { return s.def.sagaType }

// State returns the saga's state. Treat it as read-only.
func (s *SagaInstance[S]) State() S { return s.state }

// Status returns the saga's state-machine state.
func (s *SagaInstance[S]) Status() SagaState { return s.status }

// CurrentStep returns the last step whose outcome the saga handled, or ""
// before the first (§13.1, P9).
func (s *SagaInstance[S]) CurrentStep() string { return s.currentStep }

// FailureReason returns why the saga compensates or failed, or "".
func (s *SagaInstance[S]) FailureReason() string { return s.failureReason }

// Compensations returns the compensation step names on the stack, oldest
// first.
func (s *SagaInstance[S]) Compensations() []string { return s.compensations.Names() }

// Version returns the stored version the saga was loaded at, moved on by
// MarkSaved: 0 for a saga never saved.
func (s *SagaInstance[S]) Version() int64 { return s.version }

// StartedAt returns when the saga was first saved; zero for a new saga.
func (s *SagaInstance[S]) StartedAt() time.Time { return s.startedAt }

// Handle runs the event through the saga (§13.1, §13.2) and returns the
// commands to dispatch. On an error the saga is unchanged.
//
//   - The handler is the event's route of highest priority. With none, a
//     saga not yet started is SAGA_NOT_STARTED, a completed or failed one
//     SAGA_ALREADY_COMPLETED, and an active one ignores the event (no
//     commands, nothing changed).
//   - A transition the state machine forbids is its error (Transition).
//   - Each command gets the envelope of §13.1: an ID derived from the saga
//     type, the event ID, its index and the event's OccurredAt
//     (SagaCommandID), the saga ID as correlation, the event as cause, the
//     event's metadata, and the event's OccurredAt as timestamp.
//   - A late step of a COMPENSATING saga (P13) keeps the handler's changes
//     and its registered compensation but returns no commands: the caller
//     goes on compensating, popping that entry first.
//   - A late step of a FAILED saga (P14) returns only the commands of the
//     compensations the handler registered, from their factories called
//     with the state the handler left, with IDs from LateStepCommandID. The
//     saga itself stays as it was.
//
// After a compensateWhen handler, or a late step held, the status is
// COMPENSATING: call PopCompensation until it isn't.
func (s *SagaInstance[S]) Handle(event DomainEvent) ([]AnyCommand, error) {
	name := event.Name()
	env := event.Envelope()
	var (
		route sagaRoute[S]
		kind  HandlerKind
	)
	for _, k := range handlerPriority {
		if r, ok := s.def.routes[name][k]; ok {
			route, kind = r, k
			break
		}
	}
	if kind == 0 {
		switch s.status {
		case SagaInitial:
			return nil, s.withContext(NewError(CodeSagaNotStarted, "no saga "+s.def.sagaType+" starts with "+name), event)
		case SagaStateCompleted, SagaStateFailed:
			return nil, s.withContext(NewError(CodeSagaAlreadyCompleted, "saga "+s.def.sagaType+" has ended"), event)
		}
		return nil, nil
	}
	tr, err := Transition(s.status, kind)
	if err != nil {
		e, _ := AsError(err)
		return nil, s.withContext(e, event)
	}
	sagaID := s.sagaID
	if s.status == SagaInitial {
		sagaID = env.CorrelationID
	}
	state, err := s.copyState()
	if err != nil {
		return nil, err
	}
	c := &SagaCtx[S]{
		State: state, sagaID: sagaID, sagaType: s.def.sagaType,
		stack: NewCompensationStack(s.compensations.Names()...), known: s.def.compensations,
	}
	cmds, err := route.handle(c, event)
	if err == nil && c.err != nil {
		err = c.err
	}
	if err != nil {
		return nil, err
	}

	if tr.Late == LateUndone {
		var out []AnyCommand
		for _, step := range c.registered {
			for i, cmd := range s.def.compensations[step](c.State) {
				id := LateStepCommandID(s.def.sagaType, sagaID, step, i, s.startedAt)
				a, err := s.sagaCommand(cmd, id, env)
				if err != nil {
					return nil, err
				}
				out = append(out, a)
			}
		}
		return out, nil
	}

	var out []AnyCommand
	if tr.Late == NotLate {
		for i, cmd := range cmds {
			a, err := s.sagaCommand(cmd, SagaCommandID(s.def.sagaType, env.ID, i, env.OccurredAt), env)
			if err != nil {
				return nil, err
			}
			out = append(out, a)
		}
	}
	s.sagaID, s.state, s.compensations, s.status = sagaID, c.State, c.stack, tr.To
	if route.step != "" {
		s.currentStep = route.step
	}
	if kind == HandlerCompensateWhen || tr.Late == LateHeld {
		if c.reason != "" {
			s.failureReason = c.reason
		} else if s.failureReason == "" {
			s.failureReason = kind.String() + " " + name
		}
	}
	return out, nil
}

// PopCompensation pops the top entry of a COMPENSATING saga's stack and
// returns the commands of its factory, called with the saga's state now
// (§13.5). Their IDs come from the entry (CompensationCommandID, P8); their
// correlation is the saga ID and their cause the event being handled. When
// the stack is empty afterwards, or was already, the saga is FAILED, in the
// same save (§13.3, P7). A saga in another state is INVALID_SAGA_TRANSITION;
// an entry with no factory is INVALID_CONFIGURATION, and the stack is left
// as it was.
func (s *SagaInstance[S]) PopCompensation(cause EventEnvelope) ([]AnyCommand, error) {
	if s.status != SagaStateCompensating {
		return nil, NewError(CodeInvalidSagaTransition, "only a compensating saga pops its compensations").
			WithContext("sagaType", s.def.sagaType).WithContext("sagaId", s.sagaID.String()).
			WithContext("state", string(s.status))
	}
	entry, ok := s.compensations.Peek()
	if !ok {
		s.status = SagaStateFailed
		return nil, nil
	}
	factory, ok := s.def.compensations[entry.Name]
	if !ok {
		return nil, NewError(CodeInvalidConfiguration, "saga "+s.def.sagaType+" has no compensation named "+entry.Name).
			WithContext("sagaType", s.def.sagaType).WithContext("sagaId", s.sagaID.String()).
			WithContext("compensation", entry.Name)
	}
	var out []AnyCommand
	for i, cmd := range factory(s.state) {
		id := CompensationCommandID(s.def.sagaType, s.sagaID, entry.Position+1, entry.Name, i, s.startedAt)
		a, err := s.sagaCommand(cmd, id, cause)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	s.compensations.Pop()
	if s.compensations.Len() == 0 {
		s.status = SagaStateFailed
	}
	return out, nil
}

// popStuck pops the top entry of a FAILED saga's stack, as PopCompensation
// does for a compensating one, and leaves the saga FAILED: the replay of a
// SAGA_COMPENSATION_STUCK dead letter (§21.2, P20). An empty stack returns
// no commands.
func (s *SagaInstance[S]) popStuck(cause EventEnvelope) ([]AnyCommand, error) {
	if s.status != SagaStateFailed {
		return nil, NewError(CodeInvalidSagaTransition, "only a failed saga replays its stuck compensations").
			WithContext("sagaType", s.def.sagaType).WithContext("sagaId", s.sagaID.String()).
			WithContext("state", string(s.status))
	}
	if s.compensations.Len() == 0 {
		return nil, nil
	}
	s.status = SagaStateCompensating
	cmds, err := s.PopCompensation(cause)
	s.status = SagaStateFailed
	return cmds, err
}

// ToSaveInput returns the saga as a save input whose ExpectedVersion is the
// version it was loaded at (P1). The state is S as JSON; the compensation
// stack is stored apart, oldest first (§9.2). A saga not yet started can't
// be saved (INVALID_SAGA_TRANSITION), and a state with no JSON form is
// SERIALIZATION_ERROR.
func (s *SagaInstance[S]) ToSaveInput() (SagaSaveInput, error) {
	status, ok := s.status.Status()
	if !ok {
		return SagaSaveInput{}, NewError(CodeInvalidSagaTransition, "saga "+s.def.sagaType+" hasn't started").
			WithContext("sagaType", s.def.sagaType).WithContext("state", string(s.status))
	}
	state, err := json.Marshal(s.state)
	if err != nil {
		return SagaSaveInput{}, NewError(CodeSerializationError, "cannot serialize the state of saga "+s.def.sagaType).
			WithContext("sagaType", s.def.sagaType).WithContext("sagaId", s.sagaID.String()).WithCause(err)
	}
	return SagaSaveInput{
		SagaID: s.sagaID, SagaType: s.def.sagaType, CorrelationID: s.sagaID,
		State: state, Compensations: s.compensations.Names(), Status: status,
		CurrentStep: s.currentStep, FailureReason: s.failureReason, ExpectedVersion: s.version,
	}, nil
}

// MarkSaved records that ToSaveInput's input was stored: the version moves
// on by one, so the next save expects it. at is the start time to keep for
// a saga saved for the first time (the store's StartedAt, if known).
func (s *SagaInstance[S]) MarkSaved(at time.Time) {
	if s.version == 0 && s.startedAt.IsZero() {
		s.startedAt = NormalizeTime(at)
	}
	s.version++
}

func (s *SagaInstance[S]) copyState() (S, error) {
	var out S
	b, err := json.Marshal(s.state)
	if err == nil {
		err = json.Unmarshal(b, &out)
	}
	if err != nil {
		return out, NewError(CodeSerializationError, "saga "+s.def.sagaType+" state doesn't round-trip through JSON").
			WithContext("sagaType", s.def.sagaType).WithCause(err)
	}
	return out, nil
}

func (s *SagaInstance[S]) sagaCommand(c Command, id UUID, cause EventEnvelope) (AnyCommand, error) {
	if c == nil {
		return AnyCommand{}, NewError(CodeInvalidConfiguration, "saga "+s.def.sagaType+" returned a nil command").
			WithContext("sagaType", s.def.sagaType)
	}
	if t := reflect.TypeOf(c); t.Kind() == reflect.Pointer {
		return AnyCommand{}, NewError(CodeInvalidConfiguration,
			fmt.Sprintf("saga %s returned command type %s as a pointer; use a value", s.def.sagaType, t)).
			WithContext("sagaType", s.def.sagaType).WithContext("type", t.String())
	}
	return AnyCommand{name: c.CommandName(), payload: c, envelope: CommandEnvelope{
		ID: id, CorrelationID: s.sagaIDOr(cause), CausationID: cause.ID,
		Metadata: cause.Metadata, Timestamp: cause.OccurredAt,
	}}, nil
}

// sagaIDOr is the saga ID, or, while a StartsWhen handler runs, the
// starting event's correlation ID, which becomes it.
func (s *SagaInstance[S]) sagaIDOr(cause EventEnvelope) UUID {
	if s.sagaID.IsZero() {
		return cause.CorrelationID
	}
	return s.sagaID
}

func (s *SagaInstance[S]) withContext(e *Error, event DomainEvent) *Error {
	e = e.WithContext("sagaType", s.def.sagaType).WithContext("eventType", event.Name()).
		WithContext("eventId", event.Envelope().ID.String())
	if !s.sagaID.IsZero() {
		e = e.WithContext("sagaId", s.sagaID.String())
	}
	return e
}

// SagaCommandID is the ID of the command at index that a saga of sagaType
// returns for the event (§2.2, P2): DerivedUUIDv7 of
// "<sagaType>/<eventId>/<index>" at the event's OccurredAt.
func SagaCommandID(sagaType string, eventID UUID, index int, occurredAt time.Time) UUID {
	return DerivedUUIDv7(sagaType+"/"+eventID.String(), index, occurredAt.UnixMilli())
}

// CompensationCommandID is the ID of the command at index that the factory
// of a compensation stack entry returns (§2.2, P8): DerivedUUIDv7 of
// "<sagaType>/<sagaId>/compensate/<position>/<stepName>/<index>" at the
// saga's StartedAt. Position counts from 1 at the oldest entry.
func CompensationCommandID(sagaType string, sagaID UUID, position int, stepName string, index int, startedAt time.Time) UUID {
	seed := sagaType + "/" + sagaID.String() + "/compensate/" + strconv.Itoa(position) + "/" + stepName
	return DerivedUUIDv7(seed, index, startedAt.UnixMilli())
}

// LateStepCommandID is the ID of the command at index that undoes a late
// step of a FAILED saga (§2.2, P14): DerivedUUIDv7 of
// "<sagaType>/<sagaId>/late/<stepName>/<index>" at the saga's StartedAt.
func LateStepCommandID(sagaType string, sagaID UUID, stepName string, index int, startedAt time.Time) UUID {
	return DerivedUUIDv7(sagaType+"/"+sagaID.String()+"/late/"+stepName, index, startedAt.UnixMilli())
}
