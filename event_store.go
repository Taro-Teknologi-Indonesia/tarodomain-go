package tarodomain

import (
	"context"
	"fmt"
)

// EventStore is the typed face of an EventStoreAdapter (§3.3): it serializes
// DomainEvents on append and deserializes, through an EventRegistry and its
// upcasters, on load. Repositories use it.
//
// A load that meets an event it can't read fails as a whole. Subscriptions,
// and readers that must step past one bad event (catch-up, §18), use the raw
// SerializedEvents of Adapter instead.
//
// Methods that take a ctx join the unit of work in it, as the adapter does.
// An EventStore is safe for concurrent use if its adapter is.
type EventStore struct {
	adapter  EventStoreAdapter
	registry *EventRegistry
}

// NewEventStore wraps adapter, reading and checking events with registry.
func NewEventStore(adapter EventStoreAdapter, registry *EventRegistry) *EventStore {
	return &EventStore{adapter: adapter, registry: registry}
}

// Adapter returns the wrapped adapter, for subscriptions and raw reads.
func (s *EventStore) Adapter() EventStoreAdapter { return s.adapter }

// Registry returns the registry the store reads and checks events with.
func (s *EventStore) Registry() *EventRegistry { return s.registry }

// AppendToStream appends events to an aggregate stream if its version is
// expectedVersion (0 for a new stream). Every event is checked and serialized
// before the adapter is called, so one bad event stores none: a type the
// registry doesn't know is UNKNOWN_EVENT_TYPE, one registered at another
// version is EVENT_VERSION_MISMATCH, and a payload with no JSON form is
// SERIALIZATION_ERROR. The adapter's errors (OPTIMISTIC_CONCURRENCY among
// them) are returned as they are.
func (s *EventStore) AppendToStream(ctx context.Context, streamID string, events []DomainEvent, expectedVersion int64) (AppendResult, error) {
	serialized := make([]SerializedEvent, len(events))
	for i, e := range events {
		if err := s.checkRegistered(streamID, e); err != nil {
			return AppendResult{}, err
		}
		se, err := e.Serialize()
		if err != nil {
			if fe, ok := AsError(err); ok {
				err = fe.WithContext("streamId", streamID).WithContext("eventId", e.Envelope().ID.String())
			}
			return AppendResult{}, err
		}
		serialized[i] = se
	}
	return s.adapter.AppendToStream(ctx, streamID, serialized, expectedVersion)
}

// checkRegistered refuses an event the registry would not read back as it
// was written.
func (s *EventStore) checkRegistered(streamID string, e DomainEvent) error {
	name := e.Name()
	registered, ok := s.registry.RegisteredVersion(name)
	if !ok {
		return NewError(CodeUnknownEventType,
			fmt.Sprintf("cannot append event %s to %s: its type is not registered", name, streamID)).
			WithContext("eventType", name).
			WithContext("eventId", e.Envelope().ID.String()).
			WithContext("streamId", streamID)
	}
	if registered != e.Version() {
		return NewError(CodeEventVersionMismatch,
			fmt.Sprintf("cannot append event %s at version %s to %s: it is registered at version %s",
				name, e.Version(), streamID, registered)).
			WithContext("eventType", name).
			WithContext("eventId", e.Envelope().ID.String()).
			WithContext("streamId", streamID).
			WithContext("eventVersion", e.Version()).
			WithContext("registeredVersion", registered)
	}
	return nil
}

// LoadStream returns the events of an aggregate stream with a version greater
// than afterVersion, in version order; maxCount of 0 or less means no limit.
// An event that can't be read fails the load, with streamId in its context.
func (s *EventStore) LoadStream(ctx context.Context, streamID string, afterVersion int64, maxCount int) ([]DomainEvent, error) {
	raw, err := s.adapter.LoadStream(ctx, streamID, afterVersion, maxCount)
	if err != nil {
		return nil, err
	}
	return s.deserializeAll(raw, "streamId", streamID)
}

// LoadStreamAfterEvent returns the events of a stream (aggregate, category or
// StreamAll) after the event afterEventID, in append order. A zero
// afterEventID reads from the start. An event that can't be read fails the
// load, with streamId in its context.
func (s *EventStore) LoadStreamAfterEvent(ctx context.Context, streamID string, afterEventID UUID, maxCount int) ([]DomainEvent, error) {
	raw, err := s.adapter.LoadStreamAfterEvent(ctx, streamID, afterEventID, maxCount)
	if err != nil {
		return nil, err
	}
	return s.deserializeAll(raw, "streamId", streamID)
}

// LoadAll returns every event after afterEventID, in append order. An event
// that can't be read fails the load, with streamId StreamAll in its context.
func (s *EventStore) LoadAll(ctx context.Context, afterEventID UUID, maxCount int) ([]DomainEvent, error) {
	raw, err := s.adapter.LoadAll(ctx, afterEventID, maxCount)
	if err != nil {
		return nil, err
	}
	return s.deserializeAll(raw, "streamId", StreamAll)
}

// LoadByCorrelationID returns every event with the correlation ID, in append
// order. An event that can't be read fails the load, with correlationId in
// its context.
func (s *EventStore) LoadByCorrelationID(ctx context.Context, correlationID UUID) ([]DomainEvent, error) {
	raw, err := s.adapter.LoadByCorrelationID(ctx, correlationID)
	if err != nil {
		return nil, err
	}
	return s.deserializeAll(raw, "correlationId", correlationID.String())
}

// LoadByIDs returns the events with the given IDs, in the order given; an ID
// with no event is skipped. An event that can't be read fails the load.
func (s *EventStore) LoadByIDs(ctx context.Context, eventIDs []UUID) ([]DomainEvent, error) {
	raw, err := s.adapter.LoadByIDs(ctx, eventIDs)
	if err != nil {
		return nil, err
	}
	return s.deserializeAll(raw, "", "")
}

// StreamExists reports whether an aggregate stream has any event.
func (s *EventStore) StreamExists(ctx context.Context, streamID string) (bool, error) {
	return s.adapter.StreamExists(ctx, streamID)
}

// StreamVersion returns the stream's version, 0 if it doesn't exist.
func (s *EventStore) StreamVersion(ctx context.Context, streamID string) (int64, error) {
	return s.adapter.StreamVersion(ctx, streamID)
}

// StreamMetadata returns the stream's metadata, and false if it doesn't exist.
func (s *EventStore) StreamMetadata(ctx context.Context, streamID string) (StreamMetadata, bool, error) {
	return s.adapter.StreamMetadata(ctx, streamID)
}

// DeleteStream removes an aggregate stream and its events.
func (s *EventStore) DeleteStream(ctx context.Context, streamID string) error {
	return s.adapter.DeleteStream(ctx, streamID)
}

// deserializeAll reads every event or none. A failure gets key = value in its
// context when key isn't empty.
func (s *EventStore) deserializeAll(raw []SerializedEvent, key, value string) ([]DomainEvent, error) {
	out := make([]DomainEvent, len(raw))
	for i, se := range raw {
		e, err := s.registry.Deserialize(se)
		if err != nil {
			if fe, ok := AsError(err); ok && key != "" {
				err = fe.WithContext(key, value)
			}
			return nil, err
		}
		out[i] = e
	}
	return out, nil
}
