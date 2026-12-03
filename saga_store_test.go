package tarodomain

import (
	"testing"
	"time"
)

func TestSagaStatusRoundTrip(t *testing.T) {
	for _, s := range []SagaStatus{SagaRunning, SagaCompensating, SagaCompleted, SagaFailed} {
		got, err := ParseSagaStatus(s.String())
		if err != nil || got != s {
			t.Errorf("%s: got %q, %v", s, got, err)
		}
		if s.IsActive() == s.IsTerminal() {
			t.Errorf("%s: active and terminal must differ", s)
		}
	}
	if _, err := ParseSagaStatus("running"); !isCode(err, CodeSerializationError) {
		t.Errorf("lower-case status: %v", err)
	}
}

// mustSave saves in over r and fails the test on a conflict.
func mustSave(t *testing.T, r SagaRecord, in SagaSaveInput, now time.Time) SagaRecord {
	t.Helper()
	out, err := r.Saved(in, now)
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	return out
}

func TestSagaSavedTimestamps(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Second), t0.Add(2*time.Second)

	first := mustSave(t, SagaRecord{}, SagaSaveInput{Status: SagaRunning}, t0)
	if !first.StartedAt.Equal(t0) || !first.UpdatedAt.Equal(t0) || !first.CompletedAt.IsZero() {
		t.Fatalf("first save: %+v", first)
	}
	second := mustSave(t, first, SagaSaveInput{Status: SagaCompensating, ExpectedVersion: 1}, t1)
	if !second.StartedAt.Equal(t0) || !second.UpdatedAt.Equal(t1) || !second.CompletedAt.IsZero() {
		t.Fatalf("second save: %+v", second)
	}
	done := mustSave(t, second, SagaSaveInput{Status: SagaCompleted, ExpectedVersion: 2}, t2)
	if !done.StartedAt.Equal(t0) || !done.CompletedAt.Equal(t2) {
		t.Fatalf("terminal save: %+v", done)
	}
	again := mustSave(t, done, SagaSaveInput{Status: SagaFailed, ExpectedVersion: 3}, t2.Add(time.Second))
	if !again.CompletedAt.Equal(t2) {
		t.Errorf("CompletedAt moved: %v", again.CompletedAt)
	}
	reopened := mustSave(t, done, SagaSaveInput{Status: SagaRunning, ExpectedVersion: 3}, t2.Add(time.Second))
	if !reopened.CompletedAt.IsZero() {
		t.Errorf("CompletedAt not cleared: %v", reopened.CompletedAt)
	}
}

func TestSagaSavedVersions(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	id := NewUUIDv7()
	first := mustSave(t, SagaRecord{}, SagaSaveInput{SagaID: id, SagaType: "T", Status: SagaRunning,
		Compensations: []string{"refund", "release"}}, t0)
	if first.Version != 1 || len(first.Compensations) != 2 || first.Compensations[0] != "refund" {
		t.Fatalf("first save: %+v", first)
	}
	second := mustSave(t, first, first.SaveInput(), t0)
	if second.Version != 2 {
		t.Fatalf("SaveInput round trip: version %d", second.Version)
	}

	for _, expected := range []int64{0, 1, 3} {
		got, err := second.Saved(SagaSaveInput{SagaID: id, SagaType: "T", ExpectedVersion: expected}, t0)
		if !isCode(err, CodeOptimisticConcurrency) {
			t.Fatalf("expected %d: err = %v", expected, err)
		}
		if got.Version != 2 || got.Status != SagaRunning {
			t.Errorf("expected %d: a conflict changed the record: %+v", expected, got)
		}
		e, _ := AsError(err)
		if e.Context["sagaType"] != "T" || e.Context["sagaId"] != id.String() ||
			e.Context["expectedVersion"] != expected || e.Context["actualVersion"] != int64(2) {
			t.Errorf("expected %d: context = %v", expected, e.Context)
		}
	}
	if _, err := (SagaRecord{}).Saved(SagaSaveInput{ExpectedVersion: 1}, t0); !isCode(err, CodeOptimisticConcurrency) {
		t.Errorf("a versioned save of a missing saga: %v", err)
	}

	done, _ := second.Complete(t0)
	if done.Version != 3 {
		t.Errorf("Complete: version %d", done.Version)
	}
	if again, _ := done.Fail("late", t0); again.Version != 3 {
		t.Errorf("a no-op Fail moved the version to %d", again.Version)
	}
	if failed, _ := second.Fail("x", t0); failed.Version != 3 {
		t.Errorf("Fail: version %d", failed.Version)
	}
}

func TestSagaEndOnlyOnce(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Second)
	r := mustSave(t, SagaRecord{}, SagaSaveInput{Status: SagaRunning}, t0)

	done, changed := r.Complete(t1)
	if !changed || done.Status != SagaCompleted || !done.CompletedAt.Equal(t1) || !done.UpdatedAt.Equal(t1) {
		t.Fatalf("complete: %+v %v", done, changed)
	}
	if again, changed := done.Complete(t1.Add(time.Hour)); changed || !sameEnd(again, done) {
		t.Errorf("second complete changed the record")
	}
	if again, changed := done.Fail("late", t1.Add(time.Hour)); changed || !sameEnd(again, done) {
		t.Errorf("fail after complete changed the record")
	}

	failed, changed := r.Fail("boom", t1)
	if !changed || failed.Status != SagaFailed || failed.FailureReason != "boom" || !failed.CompletedAt.Equal(t1) {
		t.Fatalf("fail: %+v %v", failed, changed)
	}
	if _, changed := failed.Fail("again", t1); changed {
		t.Error("second fail changed the record")
	}
	if r.Status != SagaRunning {
		t.Error("original record was modified")
	}
}

func TestSagaIsTimedOut(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		status SagaStatus
		before time.Time
		want   bool
	}{
		{SagaRunning, t0.Add(time.Second), true},
		{SagaCompensating, t0.Add(time.Second), true},
		{SagaRunning, t0, false},
		{SagaRunning, t0.Add(-time.Second), false},
		{SagaCompleted, t0.Add(time.Hour), false},
		{SagaFailed, t0.Add(time.Hour), false},
	} {
		r := SagaRecord{Status: c.status, UpdatedAt: t0}
		if got := r.IsTimedOut(c.before); got != c.want {
			t.Errorf("%s before %v: %v, want %v", c.status, c.before, got, c.want)
		}
	}
}

func sameEnd(a, b SagaRecord) bool {
	return a.Status == b.Status && a.FailureReason == b.FailureReason &&
		a.UpdatedAt.Equal(b.UpdatedAt) && a.CompletedAt.Equal(b.CompletedAt)
}
