package tarodomain_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
	"github.com/Taro-Teknologi-Indonesia/tarodomain-go/local"
)

// The DeadLetterWriter (§21.2) over the local provider's dead-letter store,
// with a RecordingSleeper so retries don't wait.

func newWriterRig(t *testing.T) (*tarodomain.DeadLetterWriter, tarodomain.DeadLetterStore, *tarodomain.RecordingSleeper) {
	t.Helper()
	store, err := local.NewProvider().CreateDeadLetterStore()
	must(t, err)
	s := &tarodomain.RecordingSleeper{}
	w, err := tarodomain.NewDeadLetterWriter(store, tarodomain.NewRetryPolicy(tarodomain.RetrySleeper(s)))
	must(t, err)
	return w, store, s
}

func tickEvent(t *testing.T, n int) tarodomain.DomainEvent {
	t.Helper()
	e, err := tarodomain.NewDomainEvent(tarodomain.EventEnvelope{
		ID: tarodomain.NewUUIDv7(), CorrelationID: tarodomain.NewUUIDv7(),
	}, tick{N: n})
	must(t, err)
	return e
}

func onlyEntry(t *testing.T, store tarodomain.DeadLetterStore, handler string) tarodomain.DeadLetterEntry {
	t.Helper()
	entries, err := store.List(context.Background(), handler, 0)
	must(t, err)
	if len(entries) != 1 {
		t.Fatalf("%s has %d dead letters, want 1", handler, len(entries))
	}
	return entries[0]
}

func TestDeadLetterWriterSuccess(t *testing.T) {
	w, store, s := newWriterRig(t)
	runs := 0
	err := w.ExecuteWithRetry(context.Background(), "h", tickEvent(t, 1), func(context.Context) error {
		runs++
		if runs < 3 {
			return errors.New("flaky network")
		}
		return nil
	})
	if err != nil || runs != 3 || len(s.Delays()) != 2 {
		t.Fatalf("runs %d, delays %v, err %v", runs, s.Delays(), err)
	}
	if n, _ := store.Count(context.Background(), ""); n != 0 {
		t.Fatalf("%d dead letters after a success", n)
	}
}

func TestDeadLetterWriterAfterLastAttempt(t *testing.T) {
	w, store, _ := newWriterRig(t)
	event := tickEvent(t, 7)
	fail := tarodomain.NewInfrastructureError("DB_DOWN", "the database is down")
	runs := 0
	err := w.ExecuteWithRetry(context.Background(), "balances", event, func(context.Context) error {
		runs++
		return fail
	})
	if err != fail {
		t.Fatalf("err = %v, want the operation's error unchanged", err)
	}
	if runs != 1+tarodomain.DefaultRetries {
		t.Fatalf("runs = %d", runs)
	}
	e := onlyEntry(t, store, "balances")
	env := event.Envelope()
	if e.EventID != env.ID || e.CorrelationID != env.CorrelationID || e.EventType != "Tick" ||
		e.ErrorCode != "DB_DOWN" || e.ErrorMessage != fail.Error() || e.Attempts != runs {
		t.Fatalf("entry = %+v", e)
	}
	var data tick
	if err := json.Unmarshal(e.EventData, &data); err != nil || data.N != 7 {
		t.Fatalf("event data %s: %v", e.EventData, err)
	}
}

func TestDeadLetterWriterNonRetryableAtOnce(t *testing.T) {
	w, store, s := newWriterRig(t)
	fail := tarodomain.NewDomainError("INSUFFICIENT_FUNDS", "no money")
	runs := 0
	err := w.ExecuteWithRetry(context.Background(), "h", tickEvent(t, 1), func(context.Context) error {
		runs++
		return fail
	})
	if err != fail || runs != 1 || len(s.Delays()) != 0 {
		t.Fatalf("runs %d, delays %v, err %v", runs, s.Delays(), err)
	}
	if e := onlyEntry(t, store, "h"); e.Attempts != 1 || e.ErrorCode != "INSUFFICIENT_FUNDS" {
		t.Fatalf("entry = %+v", e)
	}
}

func TestDeadLetterWriterForeignErrorHasNoCode(t *testing.T) {
	w, store, _ := newWriterRig(t)
	err := w.ExecuteWithRetry(context.Background(), "h", tickEvent(t, 1), func(context.Context) error {
		return errors.New("socket closed")
	})
	if err == nil {
		t.Fatal("no error")
	}
	if e := onlyEntry(t, store, "h"); e.ErrorCode != "" || e.ErrorMessage != "socket closed" || e.Attempts != 4 {
		t.Fatalf("entry = %+v", e)
	}
}

func TestDeadLetterWriterCancellationIsNotDeadLettered(t *testing.T) {
	w, store, _ := newWriterRig(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runs := 0
	err := w.ExecuteWithRetry(ctx, "h", tickEvent(t, 1), func(context.Context) error {
		runs++
		cancel()
		return tarodomain.NewInfrastructureError("DB_DOWN", "down")
	})
	if !errors.Is(err, context.Canceled) || runs != 1 {
		t.Fatalf("runs %d, err %v", runs, err)
	}
	err = w.ExecuteWithRetry(context.Background(), "h", tickEvent(t, 2), func(context.Context) error {
		return context.DeadlineExceeded
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err %v", err)
	}
	if n, _ := store.Count(context.Background(), ""); n != 0 {
		t.Fatalf("%d dead letters for cancelled work", n)
	}
}

// brokenDeadLetters fails every write.
type brokenDeadLetters struct{ tarodomain.DeadLetterStore }

func (brokenDeadLetters) Write(context.Context, tarodomain.DeadLetterInput) (int64, error) {
	return 0, errors.New("disk full")
}

func TestDeadLetterWriterFailedWrite(t *testing.T) {
	w, err := tarodomain.NewDeadLetterWriter(brokenDeadLetters{},
		tarodomain.NewRetryPolicy(tarodomain.RetryLimit(0)))
	must(t, err)
	fail := tarodomain.NewDomainError("INSUFFICIENT_FUNDS", "no money")
	err = w.ExecuteWithRetry(context.Background(), "h", tickEvent(t, 1), func(context.Context) error {
		return fail
	})
	if !hasCode(err, tarodomain.CodeDeadLetter) {
		t.Fatalf("err = %v, want DEAD_LETTER", err)
	}
	if contextOf(err, "originalError") != fail.Error() || contextOf(err, "originalErrorCode") != "INSUFFICIENT_FUNDS" ||
		contextOf(err, "handlerName") != "h" {
		t.Fatalf("context of %v", err)
	}
	if errors.Unwrap(err) == nil || errors.Unwrap(err).Error() != "disk full" {
		t.Fatalf("cause = %v", errors.Unwrap(err))
	}
	// The caller doesn't ack: DEAD_LETTER is infrastructure, so retried.
	if !tarodomain.ShouldRetry(err) {
		t.Fatal("a failed dead-letter write should be retryable")
	}
}

func TestDeadLetterWriterConfiguration(t *testing.T) {
	if _, err := tarodomain.NewDeadLetterWriter(nil, nil); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
		t.Fatalf("nil store: %v", err)
	}
	w, store, _ := newWriterRig(t)
	if w.Policy() == nil {
		t.Fatal("no policy")
	}
	runs := 0
	err := w.ExecuteWithRetry(context.Background(), "", tickEvent(t, 1), func(context.Context) error {
		runs++
		return nil
	})
	if !hasCode(err, tarodomain.CodeInvalidConfiguration) || runs != 0 {
		t.Fatalf("empty handler name: runs %d, err %v", runs, err)
	}
	if n, _ := store.Count(context.Background(), ""); n != 0 {
		t.Fatal("wrote a dead letter")
	}
	w2, err := tarodomain.NewDeadLetterWriter(store, nil)
	must(t, err)
	if w2.Policy().Retries() != tarodomain.DefaultRetries {
		t.Fatal("a nil policy should be the default")
	}
}
