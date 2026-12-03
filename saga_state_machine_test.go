package tarodomain

import (
	"errors"
	"testing"
)

func TestTransitionEveryCell(t *testing.T) {
	type want struct {
		to   SagaState
		late LateStep
		code ErrorCode // set for a forbidden cell
	}
	S, C, P, D := HandlerStartsWhen, HandlerContinueWhen, HandlerCompensateWhen, HandlerCompletedWhen
	table := map[SagaState]map[HandlerKind]want{
		SagaInitial: {
			S: {to: SagaStateRunning},
			C: {code: CodeSagaNotStarted},
			P: {code: CodeSagaNotStarted},
			D: {code: CodeSagaNotStarted},
		},
		SagaStateRunning: {
			S: {code: CodeSagaAlreadyStarted},
			C: {to: SagaStateRunning},
			P: {to: SagaStateCompensating},
			D: {to: SagaStateCompleted},
		},
		SagaStateCompensating: {
			S: {code: CodeInvalidSagaTransition},
			C: {to: SagaStateCompensating, late: LateHeld},
			P: {to: SagaStateCompensating},
			D: {to: SagaStateCompensating, late: LateHeld},
		},
		SagaStateCompleted: {
			S: {code: CodeSagaAlreadyCompleted},
			C: {code: CodeSagaAlreadyCompleted},
			P: {code: CodeSagaAlreadyCompleted},
			D: {code: CodeSagaAlreadyCompleted},
		},
		SagaStateFailed: {
			S: {code: CodeSagaAlreadyCompleted},
			C: {to: SagaStateFailed, late: LateUndone},
			P: {code: CodeSagaAlreadyCompleted},
			D: {to: SagaStateFailed, late: LateUndone},
		},
	}
	for from, row := range table {
		for kind, w := range row {
			tr, err := Transition(from, kind)
			if w.code != "" {
				var fe *Error
				if !errors.As(err, &fe) || fe.Code != w.code {
					t.Errorf("%s + %s: got %v, want %s", from, kind, err, w.code)
				} else if fe.Context["state"] != string(from) || fe.Context["handlerKind"] != kind.String() {
					t.Errorf("%s + %s: context %v", from, kind, fe.Context)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s + %s: %v", from, kind, err)
				continue
			}
			if tr != (SagaTransition{From: from, Kind: kind, To: w.to, Late: w.late}) {
				t.Errorf("%s + %s: got %+v", from, kind, tr)
			}
		}
	}
}

func TestTransitionUnknownStateOrKind(t *testing.T) {
	if _, err := Transition("PAUSED", HandlerStartsWhen); !errors.Is(err, ErrCode(CodeInvalidSagaTransition)) {
		t.Errorf("unknown state: %v", err)
	}
	if _, err := Transition(SagaStateRunning, HandlerKind(0)); !errors.Is(err, ErrCode(CodeInvalidSagaTransition)) {
		t.Errorf("unknown kind: %v", err)
	}
}

func TestSagaStateStatus(t *testing.T) {
	for _, s := range []SagaStatus{SagaRunning, SagaCompensating, SagaCompleted, SagaFailed} {
		if got, ok := SagaStateOf(s).Status(); !ok || got != s {
			t.Errorf("%s: %s %v", s, got, ok)
		}
	}
	if _, ok := SagaInitial.Status(); ok {
		t.Error("INITIAL has a stored status")
	}
	if HandlerCompensateWhen.String() != "compensateWhen" || HandlerKind(9).String() != "HandlerKind(9)" {
		t.Error("kind names")
	}
}
