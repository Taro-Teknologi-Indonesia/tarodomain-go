package tarodomain

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

// noJitter is a random source at the middle of the range, so the jitter
// factor is exactly 1.
var noJitter = fixedRandom(0.5)

func transient() error { return NewInfrastructureError("DB_DOWN", "the database is down") }

// failsWith returns an op that fails with errs in turn, then succeeds, and
// counts its runs.
func failsWith(runs *int, errs ...error) func(context.Context) error {
	return func(context.Context) error {
		*runs++
		if *runs <= len(errs) {
			return errs[*runs-1]
		}
		return nil
	}
}

func TestRetryPolicyDefaultDelays(t *testing.T) {
	s := &RecordingSleeper{}
	p := NewRetryPolicy(RetrySleeper(s), RetryRandom(noJitter))
	runs := 0
	last := transient()
	n, err := p.Run(context.Background(), failsWith(&runs, transient(), transient(), transient(), last))
	if err != last {
		t.Fatalf("err = %v, want the last failure unchanged", err)
	}
	if n != 4 || runs != 4 {
		t.Fatalf("attempts = %d, runs = %d, want 4 (1 + %d retries)", n, runs, DefaultRetries)
	}
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}
	if got := s.Delays(); !slices.Equal(got, want) {
		t.Fatalf("delays = %v, want %v", got, want)
	}
}

func TestRetryPolicySuccessAfterTransientFailure(t *testing.T) {
	s := &RecordingSleeper{}
	var hooked []int
	p := NewRetryPolicy(RetrySleeper(s), RetryRandom(noJitter),
		OnRetry(func(_ context.Context, retry int, delay time.Duration, err error) {
			if delay != 100*time.Millisecond<<(retry-1) || err == nil {
				t.Errorf("retry %d: delay %v, err %v", retry, delay, err)
			}
			hooked = append(hooked, retry)
		}))
	runs := 0
	n, err := p.Run(context.Background(), failsWith(&runs, transient(), errors.New("network")))
	if err != nil || n != 3 {
		t.Fatalf("attempts = %d, err = %v", n, err)
	}
	if !slices.Equal(hooked, []int{1, 2}) {
		t.Fatalf("hook saw retries %v", hooked)
	}
}

func TestRetryPolicyNonRetryableReturnsAtOnce(t *testing.T) {
	for _, bad := range []error{
		NewDomainError("INSUFFICIENT_FUNDS", "no money"),
		NewError(CodeInvalidConfiguration, "bad config"),
	} {
		s := &RecordingSleeper{}
		p := NewRetryPolicy(RetrySleeper(s))
		runs := 0
		n, err := p.Run(context.Background(), failsWith(&runs, bad))
		if err != bad || n != 1 || runs != 1 || len(s.Delays()) != 0 {
			t.Errorf("%v: attempts %d, runs %d, delays %v, err %v", bad, n, runs, s.Delays(), err)
		}
	}
}

func TestRetryPolicyLimit(t *testing.T) {
	s := &RecordingSleeper{}
	p := NewRetryPolicy(RetrySleeper(s), RetryLimit(0))
	runs := 0
	if n, err := p.Run(context.Background(), failsWith(&runs, transient())); err == nil || n != 1 {
		t.Fatalf("limit 0: attempts %d, err %v", n, err)
	}
	if NewRetryPolicy(RetryLimit(-2)).Retries() != 0 {
		t.Fatal("a negative limit should count as zero")
	}
	p = NewRetryPolicy(RetrySleeper(s), RetryLimit(1))
	runs = 0
	if n, _ := p.Run(context.Background(), failsWith(&runs, transient(), transient())); n != 2 {
		t.Fatalf("limit 1: attempts %d", n)
	}
}

func TestRetryPolicyShouldRetry(t *testing.T) {
	p := NewRetryPolicy()
	cases := []struct {
		err     error
		attempt int
		want    bool
	}{
		{transient(), 1, true},
		{transient(), 3, true},
		{transient(), 4, false},
		{errors.New("foreign"), 1, true},
		{OptimisticConcurrency("s", 1, 2), 1, true},
		{NewDomainError("NOPE", "no"), 1, false},
		{context.Canceled, 1, false},
		{NewInfrastructureError("X", "x").WithCause(context.DeadlineExceeded), 1, false},
		{nil, 1, false},
	}
	for _, c := range cases {
		if got := p.ShouldRetry(c.err, c.attempt); got != c.want {
			t.Errorf("ShouldRetry(%v, %d) = %v", c.err, c.attempt, got)
		}
	}
}

func TestRetryPolicyJitterBounds(t *testing.T) {
	for _, r := range []float64{0, 0.25, 0.5, 0.75, 0.999999} {
		p := NewRetryPolicy(RetryRandom(fixedRandom(r)))
		for retry, base := range []time.Duration{100, 200, 400} {
			base *= time.Millisecond
			d := p.ComputeDelay(retry)
			if lo, hi := base*9/10, base*11/10; d < lo || d > hi {
				t.Errorf("random %v, retry %d: %v outside [%v, %v]", r, retry, d, lo, hi)
			}
		}
	}
	if d := NewRetryPolicy(RetryRandom(fixedRandom(0))).ComputeDelay(0); d != 90*time.Millisecond {
		t.Errorf("lowest jitter: %v", d)
	}
}

func TestRetryPolicyCancellationIsNotRetried(t *testing.T) {
	s := &RecordingSleeper{}
	p := NewRetryPolicy(RetrySleeper(s))

	// An op that fails with a cancellation.
	runs := 0
	n, err := p.Run(context.Background(), failsWith(&runs, context.Canceled))
	if !errors.Is(err, context.Canceled) || n != 1 || len(s.Delays()) != 0 {
		t.Fatalf("op cancelled: attempts %d, delays %v, err %v", n, s.Delays(), err)
	}

	// A ctx cancelled before the first attempt.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	runs = 0
	if n, err := p.Run(ctx, failsWith(&runs)); !errors.Is(err, context.Canceled) || n != 0 || runs != 0 {
		t.Fatalf("ctx cancelled: attempts %d, runs %d, err %v", n, runs, err)
	}

	// A ctx cancelled by the op: the wait returns the ctx's error.
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	runs = 0
	n, err = p.Run(ctx, func(context.Context) error {
		runs++
		cancel()
		return transient()
	})
	if !errors.Is(err, context.Canceled) || n != 1 || runs != 1 {
		t.Fatalf("cancelled during the wait: attempts %d, runs %d, err %v", n, runs, err)
	}
}

func TestRetryPolicyNoRetryInsideActiveUnit(t *testing.T) {
	s := &RecordingSleeper{}
	p := NewRetryPolicy(RetrySleeper(s))
	want := transient()
	runs := 0
	var n int
	err := ExecuteInUnit(context.Background(), &fakeUnit{}, func(ctx context.Context) error {
		var err error
		n, err = p.Run(ctx, failsWith(&runs, want))
		return err
	})
	if err != want || n != 1 || runs != 1 || len(s.Delays()) != 0 {
		t.Fatalf("attempts %d, runs %d, delays %v, err %v", n, runs, s.Delays(), err)
	}
}
