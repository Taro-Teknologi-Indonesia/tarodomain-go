package tarodomain

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func conflict() error { return OptimisticConcurrency("Account-1", 1, 2) }

// failing returns an op that fails with errs in turn, then succeeds, and
// counts its runs.
func failing(runs *int, errs ...error) func(context.Context) error {
	return func(context.Context) error {
		*runs++
		if *runs <= len(errs) {
			return errs[*runs-1]
		}
		return nil
	}
}

func TestConcurrencyCheck(t *testing.T) {
	c := NewConcurrencyChecker(&RecordingSleeper{})
	if err := c.Check(3, 3, "Account-1"); err != nil {
		t.Fatalf("match: %v", err)
	}
	err := c.Check(3, 4, "Account-1")
	e, ok := AsError(err)
	if !ok || e.Code != CodeOptimisticConcurrency || !e.Retryable() {
		t.Fatalf("mismatch: %v", err)
	}
	if e.Context["streamId"] != "Account-1" || e.Context["expectedVersion"] != int64(3) || e.Context["actualVersion"] != int64(4) {
		t.Errorf("context: %v", e.Context)
	}
}

func TestConcurrencyDefaultDelays(t *testing.T) {
	c := NewConcurrencyChecker(&RecordingSleeper{}, ConcurrencyRandom(fixedRandom(0.5)))
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond}
	for i, w := range want {
		if got := c.ComputeDelay(i); got != w {
			t.Errorf("attempt %d: %v, want %v", i, got, w)
		}
	}
	if got := c.ComputeDelay(20); got != time.Second {
		t.Errorf("not capped at 1s: %v", got)
	}
	if got := c.ComputeDelay(0); got != 10*time.Millisecond {
		t.Errorf("first: %v", got)
	}
	low := NewConcurrencyChecker(&RecordingSleeper{}, ConcurrencyRandom(fixedRandom(0)))
	if got := low.ComputeDelay(0); got != 9*time.Millisecond {
		t.Errorf("-10%% jitter: %v", got)
	}
}

func TestConcurrencyRetriesThenSucceeds(t *testing.T) {
	s := &RecordingSleeper{}
	c := NewConcurrencyChecker(s, ConcurrencyRandom(fixedRandom(0.5)))
	runs := 0
	if err := c.WithRetry(context.Background(), failing(&runs, conflict(), conflict())); err != nil {
		t.Fatal(err)
	}
	if runs != 3 {
		t.Errorf("runs: %d", runs)
	}
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond}
	if got := s.Delays(); !reflect.DeepEqual(got, want) {
		t.Errorf("delays: %v", got)
	}
}

func TestConcurrencyGivesUpAfterThreeRetries(t *testing.T) {
	s := &RecordingSleeper{}
	c := NewConcurrencyChecker(s, ConcurrencyRandom(fixedRandom(0.5)))
	last := fmt.Errorf("wrapped: %w", OptimisticConcurrency("Account-1", 5, 6))
	runs := 0
	err := c.WithRetry(context.Background(), failing(&runs, conflict(), conflict(), conflict(), last, nil))
	if err != last {
		t.Fatalf("last conflict not returned unchanged: %v", err)
	}
	if runs != 4 {
		t.Errorf("runs: %d, want 1 + 3 retries", runs)
	}
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond}
	if got := s.Delays(); !reflect.DeepEqual(got, want) {
		t.Errorf("delays: %v", got)
	}
}

func TestConcurrencyOtherErrorsNotRetried(t *testing.T) {
	for name, failure := range map[string]error{
		"domain":         NewDomainError("INSUFFICIENT_FUNDS", "no money"),
		"configuration":  NewConfigurationError("INVALID_CONFIGURATION", "bad"),
		"infrastructure": NewInfrastructureError("INFRASTRUCTURE_ERROR", "down"),
		"foreign":        errors.New("driver failed"),
		"early event":    NewError(CodeSagaEventEarly, "early"),
	} {
		t.Run(name, func(t *testing.T) {
			s := &RecordingSleeper{}
			c := NewConcurrencyChecker(s)
			runs := 0
			if err := c.WithRetry(context.Background(), failing(&runs, failure)); err != failure {
				t.Fatalf("got %v", err)
			}
			if runs != 1 || len(s.Delays()) != 0 {
				t.Errorf("runs %d, delays %v", runs, s.Delays())
			}
		})
	}
}

func TestConcurrencyZeroRetries(t *testing.T) {
	for _, n := range []int{0, -2} {
		s := &RecordingSleeper{}
		c := NewConcurrencyChecker(s, ConcurrencyRetries(n))
		runs := 0
		first := conflict()
		if err := c.WithRetry(context.Background(), failing(&runs, first)); err != first {
			t.Fatalf("retries %d: %v", n, err)
		}
		if runs != 1 || len(s.Delays()) != 0 {
			t.Errorf("retries %d: runs %d, delays %v", n, runs, s.Delays())
		}
	}
}

func TestConcurrencyHookAndBackoffOption(t *testing.T) {
	type call struct {
		retry int
		delay time.Duration
		code  ErrorCode
	}
	var calls []call
	b := Backoff{Initial: time.Millisecond, Multiplier: 3, Max: time.Hour}
	c := NewConcurrencyChecker(&RecordingSleeper{}, ConcurrencyBackoff(b), ConcurrencyRetries(5),
		OnConcurrencyRetry(func(_ context.Context, retry int, delay time.Duration, err error) {
			code, _ := CodeOf(err)
			calls = append(calls, call{retry, delay, code})
		}))
	runs := 0
	if err := c.WithRetry(context.Background(), failing(&runs, conflict(), conflict())); err != nil {
		t.Fatal(err)
	}
	want := []call{
		{1, time.Millisecond, CodeOptimisticConcurrency},
		{2, 3 * time.Millisecond, CodeOptimisticConcurrency},
	}
	if !reflect.DeepEqual(calls, want) {
		t.Errorf("hook calls: %v", calls)
	}
}

func TestConcurrencyCancelledContextStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &RecordingSleeper{}
	c := NewConcurrencyChecker(s, OnConcurrencyRetry(func(context.Context, int, time.Duration, error) { cancel() }))
	runs := 0
	err := c.WithRetry(ctx, failing(&runs, conflict(), conflict()))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if runs != 1 {
		t.Errorf("runs: %d", runs)
	}

	runs = 0
	if err := c.WithRetry(ctx, failing(&runs)); !errors.Is(err, context.Canceled) || runs != 0 {
		t.Errorf("already cancelled: %v, runs %d", err, runs)
	}
}

func TestConcurrencyCancellationIsNotAConflict(t *testing.T) {
	wrapped := OptimisticConcurrency("s", 1, 2).WithCause(context.Canceled)
	if IsConcurrencyConflict(wrapped) {
		t.Error("cancellation counted as a conflict")
	}
	if !IsConcurrencyConflict(fmt.Errorf("x: %w", conflict())) {
		t.Error("wrapped conflict not found")
	}
	if IsConcurrencyConflict(nil) {
		t.Error("nil")
	}
}

func TestConcurrencyNoRetryInsideActiveUnit(t *testing.T) {
	s := &RecordingSleeper{}
	c := NewConcurrencyChecker(s)
	first := conflict()
	unit := &fakeUnit{}
	innerRuns, outerRuns := 0, 0
	err := c.WithRetry(context.Background(), func(ctx context.Context) error {
		outerRuns++
		return ExecuteInUnit(ctx, unit, func(ctx context.Context) error {
			// A nested WithRetry (a nested command, a saga save) runs once and
			// hands its conflict up unchanged (P16).
			nested := c.WithRetry(ctx, func(context.Context) error {
				innerRuns++
				if outerRuns == 1 {
					return first
				}
				return nil
			})
			if outerRuns == 1 && nested != first {
				t.Errorf("nested conflict changed: %v", nested)
			}
			return nested
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if outerRuns != 2 || innerRuns != 2 {
		t.Errorf("outer %d, inner %d: only the outermost WithRetry should retry", outerRuns, innerRuns)
	}
	if len(s.Delays()) != 1 {
		t.Errorf("delays: %v", s.Delays())
	}
	if unit.begins != 2 || unit.rollbacks != 1 || unit.commits != 1 {
		t.Errorf("unit: %d begins, %d rollbacks, %d commits", unit.begins, unit.rollbacks, unit.commits)
	}
}

func TestConcurrencyNilSleeperPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("no panic")
		}
	}()
	NewConcurrencyChecker(nil)
}
