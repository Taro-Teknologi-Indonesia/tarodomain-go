package tarodomain

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// SagaStatus is where a saga is in its life (§13.2).
type SagaStatus string

const (
	// SagaRunning is a saga that is moving forward.
	SagaRunning SagaStatus = "RUNNING"
	// SagaCompensating is a saga that is undoing its steps.
	SagaCompensating SagaStatus = "COMPENSATING"
	// SagaCompleted is a saga that finished. Terminal.
	SagaCompleted SagaStatus = "COMPLETED"
	// SagaFailed is a saga that ended in failure. Terminal.
	SagaFailed SagaStatus = "FAILED"
)

// String returns the stored text, such as "RUNNING".
func (s SagaStatus) String() string { return string(s) }

// IsActive reports whether the saga is RUNNING or COMPENSATING.
func (s SagaStatus) IsActive() bool { return s == SagaRunning || s == SagaCompensating }

// IsTerminal reports whether the saga is COMPLETED or FAILED.
func (s SagaStatus) IsTerminal() bool { return s == SagaCompleted || s == SagaFailed }

// ParseSagaStatus reads the stored text. Anything else is SERIALIZATION_ERROR.
func ParseSagaStatus(text string) (SagaStatus, error) {
	s := SagaStatus(text)
	switch s {
	case SagaRunning, SagaCompensating, SagaCompleted, SagaFailed:
		return s, nil
	}
	return "", NewError(CodeSerializationError, fmt.Sprintf("unknown saga status %q", text))
}

// SagaSaveInput is a saga to store (§9.2). The key is (SagaType, SagaID), and
// SagaID is the correlation ID of the event that started the saga.
type SagaSaveInput struct {
	SagaID        UUID
	SagaType      string
	CorrelationID UUID
	// State is the saga's JSON state.
	State json.RawMessage
	// Compensations are the names of the compensation steps still to run,
	// oldest first. Stored apart from State.
	Compensations []string
	Status        SagaStatus
	CurrentStep   string
	FailureReason string
	// ExpectedVersion is the version the caller last read: 0 for a new saga,
	// otherwise SagaRecord.Version. Any other stored version is a conflict.
	ExpectedVersion int64
}

// SagaRecord is a stored saga.
type SagaRecord struct {
	SagaID        UUID
	SagaType      string
	CorrelationID UUID
	State         json.RawMessage
	// Compensations are the names of the compensation steps still to run,
	// oldest first.
	Compensations []string
	Status        SagaStatus
	CurrentStep   string
	FailureReason string
	// Version counts the writes to the saga: 1 after the first save, and one
	// more for each save, Complete or Fail that changed it.
	Version int64
	// StartedAt is when the saga was first saved. Later saves keep it.
	StartedAt time.Time
	// UpdatedAt is when the saga was last written.
	UpdatedAt time.Time
	// CompletedAt is when the saga reached a terminal status; zero while it
	// is active.
	CompletedAt time.Time
}

// SaveInput returns the record as an input whose ExpectedVersion is the
// record's Version, so saving it after a change replaces exactly this record.
func (r SagaRecord) SaveInput() SagaSaveInput {
	return SagaSaveInput{
		SagaID: r.SagaID, SagaType: r.SagaType, CorrelationID: r.CorrelationID,
		State: r.State, Compensations: r.Compensations, Status: r.Status,
		CurrentStep: r.CurrentStep, FailureReason: r.FailureReason,
		ExpectedVersion: r.Version,
	}
}

// SagaVersionConflict reports that a saga's stored version isn't the expected
// one. Its code is OPTIMISTIC_CONCURRENCY.
func SagaVersionConflict(sagaType string, sagaID UUID, expected, actual int64) *Error {
	return NewError(CodeOptimisticConcurrency,
		fmt.Sprintf("saga %s %s is at version %d, expected %d", sagaType, sagaID, actual, expected)).
		WithContext("sagaType", sagaType).
		WithContext("sagaId", sagaID.String()).
		WithContext("expectedVersion", expected).
		WithContext("actualVersion", actual)
}

// SagaQuery narrows a list. An empty SagaType matches every type, and a Limit
// of 0 or less means no limit. The type filter applies before the limit.
type SagaQuery struct {
	SagaType string
	Limit    int
}

// Saved returns the record after saving in over r, the record already stored
// (the zero SagaRecord if none), at time now. These are the write rules every
// adapter follows:
//
//   - in.ExpectedVersion must equal r.Version (0 when there is no record);
//     otherwise the result is SagaVersionConflict and r stays as it is.
//   - Version is r.Version + 1.
//   - StartedAt is kept from r (else now), and UpdatedAt is now.
//   - CompletedAt is set when the status is terminal (kept if r already had
//     one) and cleared otherwise.
func (r SagaRecord) Saved(in SagaSaveInput, now time.Time) (SagaRecord, error) {
	if in.ExpectedVersion != r.Version {
		return r, SagaVersionConflict(in.SagaType, in.SagaID, in.ExpectedVersion, r.Version)
	}
	out := SagaRecord{
		SagaID: in.SagaID, SagaType: in.SagaType, CorrelationID: in.CorrelationID,
		State: in.State, Compensations: in.Compensations, Status: in.Status,
		CurrentStep: in.CurrentStep, FailureReason: in.FailureReason,
		Version: r.Version + 1, StartedAt: r.StartedAt, UpdatedAt: now,
	}
	if out.StartedAt.IsZero() {
		out.StartedAt = now
	}
	if in.Status.IsTerminal() {
		out.CompletedAt = r.CompletedAt
		if out.CompletedAt.IsZero() {
			out.CompletedAt = now
		}
	}
	return out, nil
}

// Complete returns the record ended as COMPLETED at now, with its Version
// moved on by one, and true. A saga already in a terminal status is returned
// unchanged, with false: ending a saga twice is a no-op.
func (r SagaRecord) Complete(now time.Time) (SagaRecord, bool) {
	if r.Status.IsTerminal() {
		return r, false
	}
	r.Status, r.UpdatedAt, r.CompletedAt = SagaCompleted, now, now
	r.Version++
	return r, true
}

// Fail returns the record ended as FAILED with reason at now, with its Version
// moved on by one, and true. A saga already in a terminal status is returned
// unchanged, with false.
func (r SagaRecord) Fail(reason string, now time.Time) (SagaRecord, bool) {
	if r.Status.IsTerminal() {
		return r, false
	}
	r.Status, r.FailureReason, r.UpdatedAt, r.CompletedAt = SagaFailed, reason, now, now
	r.Version++
	return r, true
}

// IsTimedOut reports whether the saga is active and was last updated before
// the given time (exclusive).
func (r SagaRecord) IsTimedOut(before time.Time) bool {
	return r.Status.IsActive() && r.UpdatedAt.Before(before)
}

// SagaStoreAdapter is the storage contract for saga state (§9.1).
//
//   - Save is an upsert following SagaRecord.Saved: the check of
//     ExpectedVersion against the stored version and the write are atomic, so
//     of two saves that read the same version exactly one succeeds. A stale
//     one fails with SagaVersionConflict and writes nothing.
//   - Compensations come back as saved, in the same order.
//   - Complete and Fail follow SagaRecord.Complete and Fail: they move
//     Version on by one when they change the saga, and do nothing for a
//     missing saga.
//   - Fail with a non-zero expected version is versioned, like Save: the
//     check and the write are atomic, and a saga at another version (a
//     missing one is at 0) fails with SagaVersionConflict and is left as it
//     is (§9.1, P11). At the expected version, it then follows
//     SagaRecord.Fail.
//   - LoadByStatus is ordered by UpdatedAt ascending, then type and ID.
//   - LoadTimedOut returns only active sagas, ordered the same way.
type SagaStoreAdapter interface {
	// Save stores the saga, replacing the one with the same key if its
	// version is in.ExpectedVersion.
	Save(ctx context.Context, in SagaSaveInput) error
	// Load returns the saga, and false if there is none.
	Load(ctx context.Context, sagaType string, sagaID UUID) (SagaRecord, bool, error)
	// LoadByCorrelationID returns the saga of that type started by the
	// correlation ID (its saga ID), and false if there is none.
	LoadByCorrelationID(ctx context.Context, sagaType string, correlationID UUID) (SagaRecord, bool, error)
	// Complete marks the saga COMPLETED. Idempotent.
	Complete(ctx context.Context, sagaType string, sagaID UUID) error
	// Fail marks the saga FAILED with reason. Idempotent. An expectedVersion
	// of zero means unversioned; any other value must be the stored version.
	Fail(ctx context.Context, sagaType string, sagaID UUID, reason string, expectedVersion int64) error
	// LoadByStatus lists sagas with the status.
	LoadByStatus(ctx context.Context, status SagaStatus, q SagaQuery) ([]SagaRecord, error)
	// LoadTimedOut lists active sagas last updated before the given time.
	LoadTimedOut(ctx context.Context, before time.Time, q SagaQuery) ([]SagaRecord, error)
	// Delete removes the saga.
	Delete(ctx context.Context, sagaType string, sagaID UUID) error
	// Count returns how many sagas match; an empty type or status matches all.
	Count(ctx context.Context, sagaType string, status SagaStatus) (int, error)
}
