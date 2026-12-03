package tarodomain

import (
	"encoding/json"
	"slices"
)

// CompensationEntry is one entry of a CompensationStack: a step name and its
// position, counted from 0 at the bottom (the oldest entry). Compensating
// command IDs are derived from both (P8).
type CompensationEntry struct {
	Position int
	Name     string
}

// CompensationStack is a saga's LIFO stack of compensation step names
// (§13.5, §17), saved with the saga oldest first (SagaRecord.Compensations).
// The factories that turn a name into commands live in the saga's route
// table and run at compensation time. The zero value is an empty stack.
type CompensationStack struct {
	names []string
}

// NewCompensationStack returns a stack holding names, oldest first, as a
// saga record stores them.
func NewCompensationStack(names ...string) CompensationStack {
	return CompensationStack{names: slices.Clone(names)}
}

// Push puts the step's name on top.
func (s *CompensationStack) Push(name string) { s.names = append(s.names, name) }

// Pop removes the top entry and returns it, and false if the stack is empty.
func (s *CompensationStack) Pop() (CompensationEntry, bool) {
	n := len(s.names)
	if n == 0 {
		return CompensationEntry{}, false
	}
	e := CompensationEntry{Position: n - 1, Name: s.names[n-1]}
	s.names = s.names[:n-1]
	return e, true
}

// Peek returns the top entry without removing it, and false if the stack is
// empty.
func (s CompensationStack) Peek() (CompensationEntry, bool) {
	n := len(s.names)
	if n == 0 {
		return CompensationEntry{}, false
	}
	return CompensationEntry{Position: n - 1, Name: s.names[n-1]}, true
}

// TakeAll empties the stack and returns its entries in the order they are
// compensated: newest first.
func (s *CompensationStack) TakeAll() []CompensationEntry {
	out := make([]CompensationEntry, 0, len(s.names))
	for e, ok := s.Pop(); ok; e, ok = s.Pop() {
		out = append(out, e)
	}
	return out
}

// Len returns the number of entries.
func (s CompensationStack) Len() int { return len(s.names) }

// Names returns a copy of the names, oldest first, as a saga record stores
// them. An empty stack gives an empty, non-nil slice.
func (s CompensationStack) Names() []string {
	if len(s.names) == 0 {
		return []string{}
	}
	return slices.Clone(s.names)
}

// MarshalJSON writes the names, oldest first, as a JSON array.
func (s CompensationStack) MarshalJSON() ([]byte, error) { return json.Marshal(s.Names()) }

// UnmarshalJSON reads a JSON array of names, oldest first; null is empty.
func (s *CompensationStack) UnmarshalJSON(data []byte) error {
	var names []string
	if err := json.Unmarshal(data, &names); err != nil {
		return err
	}
	s.names = names
	return nil
}
