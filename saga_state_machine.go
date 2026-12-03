package tarodomain

import "fmt"

// SagaState is a saga's state for the state machine (§13.2): a stored
// SagaStatus, or SagaInitial for a saga not yet saved.
type SagaState string

const (
	// SagaInitial is a saga that hasn't started: nothing is stored for it.
	SagaInitial SagaState = "INITIAL"
	// SagaStateRunning is SagaRunning.
	SagaStateRunning = SagaState(SagaRunning)
	// SagaStateCompensating is SagaCompensating.
	SagaStateCompensating = SagaState(SagaCompensating)
	// SagaStateCompleted is SagaCompleted.
	SagaStateCompleted = SagaState(SagaCompleted)
	// SagaStateFailed is SagaFailed.
	SagaStateFailed = SagaState(SagaFailed)
)

// SagaStateOf returns the state of a stored saga.
func SagaStateOf(status SagaStatus) SagaState { return SagaState(status) }

// String returns the state's text, such as "INITIAL".
func (s SagaState) String() string { return string(s) }

// Status returns the stored status of the state, and false for SagaInitial
// or an unknown state.
func (s SagaState) Status() (SagaStatus, bool) {
	switch s {
	case SagaStateRunning, SagaStateCompensating, SagaStateCompleted, SagaStateFailed:
		return SagaStatus(s), true
	}
	return "", false
}

// HandlerKind says which kind of saga handler an event matched (§13.1).
type HandlerKind int

const (
	// HandlerStartsWhen starts a saga.
	HandlerStartsWhen HandlerKind = iota + 1
	// HandlerContinueWhen reports a step's success.
	HandlerContinueWhen
	// HandlerCompensateWhen reports a failure and compensates.
	HandlerCompensateWhen
	// HandlerCompletedWhen reports the last step's success.
	HandlerCompletedWhen
)

// String returns the spec's name of the kind, such as "startsWhen".
func (k HandlerKind) String() string {
	switch k {
	case HandlerStartsWhen:
		return "startsWhen"
	case HandlerContinueWhen:
		return "continueWhen"
	case HandlerCompensateWhen:
		return "compensateWhen"
	case HandlerCompletedWhen:
		return "completedWhen"
	}
	return fmt.Sprintf("HandlerKind(%d)", int(k))
}

// LateStep says how a step that reports its success after compensation began
// is treated (§13.2).
type LateStep int

const (
	// NotLate is an ordinary transition.
	NotLate LateStep = iota
	// LateHeld is a late step of a COMPENSATING saga (P13): the handler runs
	// to register the step's compensation, none of its commands are
	// dispatched, and the saga goes on compensating.
	LateHeld
	// LateUndone is a late step of a FAILED saga (P14): the handler runs only
	// to learn the compensation it registers, whose commands alone are
	// dispatched. The saga stays FAILED, unchanged.
	LateUndone
)

// SagaTransition is one allowed row of the state machine.
type SagaTransition struct {
	From SagaState
	Kind HandlerKind
	To   SagaState
	Late LateStep
}

// Transition returns the row of §13.2 for a saga in from that matched a
// handler of kind. A row the table forbids is an error:
//   - INITIAL with anything but startsWhen is SAGA_NOT_STARTED;
//   - RUNNING with startsWhen is SAGA_ALREADY_STARTED;
//   - COMPLETED with anything, and FAILED with startsWhen or compensateWhen,
//     is SAGA_ALREADY_COMPLETED;
//   - COMPENSATING with startsWhen, which the table leaves out, and an
//     unknown state or kind are INVALID_SAGA_TRANSITION.
func Transition(from SagaState, kind HandlerKind) (SagaTransition, error) {
	row := func(to SagaState, late LateStep) (SagaTransition, error) {
		return SagaTransition{From: from, Kind: kind, To: to, Late: late}, nil
	}
	fail := func(code ErrorCode, message string) (SagaTransition, error) {
		return SagaTransition{}, NewError(code, message).
			WithContext("state", string(from)).WithContext("handlerKind", kind.String())
	}
	switch kind {
	case HandlerStartsWhen, HandlerContinueWhen, HandlerCompensateWhen, HandlerCompletedWhen:
	default:
		return fail(CodeInvalidSagaTransition, fmt.Sprintf("unknown saga handler kind %s", kind))
	}
	switch from {
	case SagaInitial:
		if kind == HandlerStartsWhen {
			return row(SagaStateRunning, NotLate)
		}
		return fail(CodeSagaNotStarted, "the saga hasn't started; "+kind.String()+" needs a running saga")
	case SagaStateRunning:
		switch kind {
		case HandlerContinueWhen:
			return row(SagaStateRunning, NotLate)
		case HandlerCompensateWhen:
			return row(SagaStateCompensating, NotLate)
		case HandlerCompletedWhen:
			return row(SagaStateCompleted, NotLate)
		}
		return fail(CodeSagaAlreadyStarted, "the saga has already started")
	case SagaStateCompensating:
		switch kind {
		case HandlerContinueWhen, HandlerCompletedWhen:
			return row(SagaStateCompensating, LateHeld)
		case HandlerCompensateWhen:
			return row(SagaStateCompensating, NotLate)
		}
		return fail(CodeInvalidSagaTransition, "a compensating saga can't start again")
	case SagaStateCompleted:
		return fail(CodeSagaAlreadyCompleted, "the saga has completed")
	case SagaStateFailed:
		switch kind {
		case HandlerContinueWhen, HandlerCompletedWhen:
			return row(SagaStateFailed, LateUndone)
		}
		return fail(CodeSagaAlreadyCompleted, "the saga has failed")
	}
	return fail(CodeInvalidSagaTransition, fmt.Sprintf("unknown saga state %q", string(from)))
}
