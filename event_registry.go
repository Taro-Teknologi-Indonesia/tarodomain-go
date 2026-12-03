package tarodomain

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sync"
)

// Upcaster turns an event's stored data at one version into its data at the
// next version (§3.4). It must not keep or change its argument.
type Upcaster func(data json.RawMessage) (json.RawMessage, error)

type registeredEvent struct {
	goType  reflect.Type
	version string
	decode  func(json.RawMessage) (Event, error)
}

type upcastStep struct {
	to string
	fn Upcaster
}

// EventRegistry maps stored event types to Go types and upgrades old stored
// versions on read (§3.4). Register every event type and upcaster while the
// application is built; after that, any number of goroutines may read through
// it at once.
type EventRegistry struct {
	mu        sync.RWMutex
	events    map[string]registeredEvent
	upcasters map[string]map[string]upcastStep // event name → from version → step
}

// NewEventRegistry returns an empty registry.
func NewEventRegistry() *EventRegistry {
	return &EventRegistry{
		events:    map[string]registeredEvent{},
		upcasters: map[string]map[string]upcastStep{},
	}
}

// RegisterEvent registers E under its EventName at its EventVersion (or
// 1.0.0). E must be a non-pointer, non-interface type with a non-empty name:
// INVALID_CONFIGURATION otherwise. A second registration of the same name is
// DUPLICATE_EVENT_REGISTRATION, naming both Go types.
func RegisterEvent[E Event](r *EventRegistry) error {
	t := reflect.TypeFor[E]()
	switch t.Kind() {
	case reflect.Pointer:
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("event type %s must be registered by value, not as a pointer", t)).
			WithContext("type", t.String())
	case reflect.Interface:
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("event type %s is an interface; register a concrete type", t)).
			WithContext("type", t.String())
	}
	var zero E
	name := zero.EventName()
	if name == "" {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("event type %s has an empty EventName", t)).
			WithContext("type", t.String())
	}
	version := EventVersionOf(zero)
	if version == "" {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("event %s has an empty EventVersion", name)).
			WithContext("eventType", name)
	}
	decode := func(data json.RawMessage) (Event, error) {
		var e E
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, err
		}
		return e, nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if prev, ok := r.events[name]; ok {
		return NewError(CodeDuplicateEventRegistration,
			fmt.Sprintf("event %s is already registered by %s; %s cannot register it again", name, prev.goType, t)).
			WithContext("eventType", name).
			WithContext("registeredType", prev.goType.String()).
			WithContext("type", t.String())
	}
	r.events[name] = registeredEvent{goType: t, version: version, decode: decode}
	return nil
}

// RegisterUpcaster registers fn to turn name's stored data at version from
// into data at version to. Upcasters may be registered before or after their
// event. An upcaster from a version to itself, a second one from the same
// version, a nil fn, an empty argument, or one that would close a loop is
// INVALID_CONFIGURATION.
func (r *EventRegistry) RegisterUpcaster(name, from, to string, fn Upcaster) error {
	invalid := func(msg string) error {
		return NewError(CodeInvalidConfiguration, msg).
			WithContext("eventType", name).
			WithContext("fromVersion", from).
			WithContext("toVersion", to)
	}
	switch {
	case name == "" || from == "" || to == "":
		return invalid("an upcaster needs an event type, a from version and a to version")
	case fn == nil:
		return invalid(fmt.Sprintf("upcaster for %s %s → %s is nil", name, from, to))
	case from == to:
		return invalid(fmt.Sprintf("upcaster for %s goes from %s to itself", name, from))
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	steps := r.upcasters[name]
	if prev, ok := steps[from]; ok {
		return invalid(fmt.Sprintf("event %s already has an upcaster from %s (to %s)", name, from, prev.to))
	}
	// Each version has at most one step out and there is no loop yet, so
	// following the chain from to ends; it closes a loop if it reaches from.
	for v := to; ; {
		if v == from {
			return invalid(fmt.Sprintf("upcaster for %s %s → %s would close a loop", name, from, to))
		}
		next, ok := steps[v]
		if !ok {
			break
		}
		v = next.to
	}
	if steps == nil {
		steps = map[string]upcastStep{}
		r.upcasters[name] = steps
	}
	steps[from] = upcastStep{to: to, fn: fn}
	return nil
}

// Deserialize turns a stored event into a DomainEvent of its registered Go
// type, first applying upcasters one step at a time from the stored version
// to the registered one. An unregistered type is UNKNOWN_EVENT_TYPE; a stored
// version the upcasters can't bring to the registered one (a gap, or a newer
// version) is EVENT_VERSION_MISMATCH; data that doesn't decode, and an
// upcaster's error, are SERIALIZATION_ERROR.
func (r *EventRegistry) Deserialize(s SerializedEvent) (DomainEvent, error) {
	name := s.EventType
	r.mu.RLock()
	reg, ok := r.events[name]
	var chain []upcastStep
	if ok {
		for v := s.EventVersion; v != reg.version; {
			step, found := r.upcasters[name][v]
			if !found {
				r.mu.RUnlock()
				return DomainEvent{}, NewError(CodeEventVersionMismatch,
					fmt.Sprintf("event %s stored at version %s has no upcaster from %s toward registered version %s",
						name, s.EventVersion, v, reg.version)).
					WithContext("eventType", name).
					WithContext("eventId", s.EventID.String()).
					WithContext("storedVersion", s.EventVersion).
					WithContext("registeredVersion", reg.version)
			}
			chain = append(chain, step)
			v = step.to
		}
	}
	r.mu.RUnlock()
	if !ok {
		return DomainEvent{}, NewError(CodeUnknownEventType,
			fmt.Sprintf("event type %s is not registered", name)).
			WithContext("eventType", name).
			WithContext("eventId", s.EventID.String())
	}

	serializationError := func(msg string, cause error) error {
		return NewError(CodeSerializationError, msg).
			WithContext("eventType", name).
			WithContext("eventId", s.EventID.String()).
			WithCause(cause)
	}
	data, from := s.Data, s.EventVersion
	for _, step := range chain {
		out, err := step.fn(data)
		if err != nil {
			return DomainEvent{}, serializationError(
				fmt.Sprintf("upcaster for %s %s → %s failed", name, from, step.to), err)
		}
		data, from = out, step.to
	}
	payload, err := reg.decode(data)
	if err != nil {
		return DomainEvent{}, serializationError(
			fmt.Sprintf("cannot deserialize event %s at version %s", name, reg.version), err)
	}
	return DomainEvent{envelope: s.Envelope(), name: name, version: reg.version, payload: payload}, nil
}

// Knows reports whether name is registered at version; an empty version
// matches any.
func (r *EventRegistry) Knows(name, version string) bool {
	v, ok := r.RegisteredVersion(name)
	return ok && (version == "" || version == v)
}

// RegisteredVersion returns the version name is registered at.
func (r *EventRegistry) RegisteredVersion(name string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	reg, ok := r.events[name]
	return reg.version, ok
}

// Names returns the registered event type names in alphabetical order.
func (r *EventRegistry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.events))
	for n := range r.events {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}
