package tarodomain

import (
	"encoding/json"
	"fmt"
)

// CommandStatus says whether a dispatch ran the handler (§4.2).
type CommandStatus string

const (
	// CommandProcessed means this dispatch ran the handler.
	CommandProcessed CommandStatus = "processed"
	// CommandDuplicate means the command ID was already processed (§14.1):
	// the handler didn't run, and the events are the first run's.
	CommandDuplicate CommandStatus = "duplicate"
)

// EventRef names an event a command appended (§4.2). It holds no event
// data; a caller who needs the event loads it by ID.
type EventRef struct {
	EventID   UUID   `json:"eventId"`
	EventType string `json:"eventType"`
	StreamID  string `json:"streamId"`
	Version   int64  `json:"version"`
}

// NewEventRef names event, appended to streamID at version.
func NewEventRef(streamID string, version int64, event DomainEvent) EventRef {
	return EventRef{EventID: event.Envelope().ID, EventType: event.Name(), StreamID: streamID, Version: version}
}

// CommandResult is what the idempotency store keeps with a command's mark
// (§14.1, P5): the command ID and each appended event, in append order.
type CommandResult struct {
	CommandID UUID       `json:"commandId"`
	Events    []EventRef `json:"events"`
}

// MarshalJSON writes an empty event list as [], not null.
func (r CommandResult) MarshalJSON() ([]byte, error) {
	type plain CommandResult
	if r.Events == nil {
		r.Events = []EventRef{}
	}
	return json.Marshal(plain(r))
}

// Encode returns the result as the JSON stored with the mark.
func (r CommandResult) Encode() (json.RawMessage, error) {
	data, err := json.Marshal(r)
	if err != nil {
		return nil, NewError(CodeSerializationError, "cannot serialize command result").
			WithContext("commandId", r.CommandID.String()).WithCause(err)
	}
	return data, nil
}

// DecodeCommandResult reads a result stored with a mark. JSON that isn't one
// is SERIALIZATION_ERROR.
func DecodeCommandResult(data json.RawMessage) (CommandResult, error) {
	var r CommandResult
	if err := json.Unmarshal(data, &r); err != nil {
		return CommandResult{}, NewError(CodeSerializationError, "invalid stored command result").WithCause(err)
	}
	if r.Events == nil {
		r.Events = []EventRef{}
	}
	return r, nil
}

// CommandDispatchResult is the answer to a dispatch (§4.2), and the body of
// the HTTP answer (§26.1).
type CommandDispatchResult struct {
	Status    CommandStatus `json:"status"`
	CommandID UUID          `json:"commandId"`
	// Events are the events the command appended, in order. For a duplicate
	// they are the first run's, read from its stored result.
	Events []EventRef `json:"events"`
}

// MarshalJSON writes an empty event list as [], not null.
func (r CommandDispatchResult) MarshalJSON() ([]byte, error) {
	type plain CommandDispatchResult
	if r.Events == nil {
		r.Events = []EventRef{}
	}
	return json.Marshal(plain(r))
}

// Stored returns the part of the result kept with the command's mark.
func (r CommandDispatchResult) Stored() CommandResult {
	return CommandResult{CommandID: r.CommandID, Events: r.Events}
}

// DuplicateOf answers a repeat of a command from its stored result. stored
// is what the idempotency store returned for commandID; an empty stored
// result (a mark written without one) gives no events. A stored result for
// another command, or one that can't be read, is SERIALIZATION_ERROR.
func DuplicateOf(commandID UUID, stored json.RawMessage) (CommandDispatchResult, error) {
	out := CommandDispatchResult{Status: CommandDuplicate, CommandID: commandID, Events: []EventRef{}}
	if len(stored) == 0 {
		return out, nil
	}
	r, err := DecodeCommandResult(stored)
	if err != nil {
		return CommandDispatchResult{}, err.(*Error).WithContext("commandId", commandID.String())
	}
	if r.CommandID != commandID {
		return CommandDispatchResult{}, NewError(CodeSerializationError,
			fmt.Sprintf("stored result of command %s names command %s", commandID, r.CommandID)).
			WithContext("commandId", commandID.String())
	}
	out.Events = r.Events
	return out, nil
}

// CommandOutcome is one command's part of a batch: its result, or the error
// it failed with.
type CommandOutcome struct {
	CommandID   UUID
	CommandType string
	// Result is set when Err is nil.
	Result CommandDispatchResult
	Err    error
}

// BatchDispatchResult is the answer to DispatchAll (§4.2). Outcomes are in
// the order the commands were given. When a command fails and the batch
// doesn't continue on error, the commands after it are not run and their
// IDs are in Skipped.
type BatchDispatchResult struct {
	Outcomes []CommandOutcome
	Skipped  []UUID
}

// Failed returns the outcomes that ended in an error.
func (b BatchDispatchResult) Failed() []CommandOutcome {
	var out []CommandOutcome
	for _, o := range b.Outcomes {
		if o.Err != nil {
			out = append(out, o)
		}
	}
	return out
}
