package tarodomain

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestEnvelopeDefaultsOutsideContext(t *testing.T) {
	e := NewEventEnvelope(context.Background())
	if !e.ID.IsV7() || !e.CorrelationID.IsV7() {
		t.Error("IDs should be v7")
	}
	if !e.CausationID.IsZero() || !e.CommandCausationID.IsZero() {
		t.Error("no causation outside a context")
	}
	if e.OccurredAt.Location() != time.UTC || e.OccurredAt.Nanosecond()%1e6 != 0 {
		t.Errorf("time not UTC milliseconds: %v", e.OccurredAt)
	}
	c := NewCommandEnvelope(context.Background())
	if !c.ID.IsV7() || !c.CorrelationID.IsV7() || !c.CausationID.IsZero() {
		t.Error("bad command defaults")
	}
	if e.CorrelationID == NewEventEnvelope(context.Background()).CorrelationID {
		t.Error("each root should be new")
	}
}

func TestEnvelopeInheritsFromContext(t *testing.T) {
	ec := ExecutionContext{
		CorrelationID:      NewUUIDv7(),
		CausationID:        NewUUIDv7(),
		CommandCausationID: NewUUIDv7(),
		Metadata:           MustMetadata(map[string]any{"user": "u1"}),
	}
	at := time.Date(2026, 1, 2, 3, 4, 5, 6_789_000, time.FixedZone("x", 3600))
	ctx := WithClock(WithExecutionContext(context.Background(), ec), NewManualClock(at))

	e := NewEventEnvelope(ctx)
	if e.CorrelationID != ec.CorrelationID || e.CausationID != ec.CausationID ||
		e.CommandCausationID != ec.CommandCausationID || !e.Metadata.Equal(ec.Metadata) {
		t.Errorf("event envelope %+v", e)
	}
	if want := time.Date(2026, 1, 2, 2, 4, 5, 6_000_000, time.UTC); !e.OccurredAt.Equal(want) {
		t.Errorf("OccurredAt %v, want %v", e.OccurredAt, want)
	}
	c := NewCommandEnvelope(ctx)
	if c.CorrelationID != ec.CorrelationID || c.CausationID != ec.CausationID || !c.Timestamp.Equal(e.OccurredAt) {
		t.Errorf("command envelope %+v", c)
	}
}

func TestInvalidIDs(t *testing.T) {
	t.Run("envelope.invalid-ids-rejected", func(t *testing.T) {
		testParseIDCodes(t)
		testDecodeRejectsInvalidIDs(t)
	})
}

func testParseIDCodes(t *testing.T) {
	cases := []struct {
		parse func(string) (UUID, error)
		code  ErrorCode
	}{
		{ParseEventID, CodeInvalidEventID},
		{ParseCorrelationID, CodeInvalidCorrelationID},
		{ParseCausationID, CodeInvalidCausationID},
		{ParseCommandID, CodeInvalidCommandID},
		{ParseCommandCorrelationID, CodeInvalidCommandCorrelationID},
		{ParseCommandCausationID, CodeInvalidCommandCausationID},
	}
	good := NewUUIDv7()
	for _, tc := range cases {
		if _, err := tc.parse("nope"); !isCode(err, tc.code) {
			t.Errorf("%s: got %v", tc.code, err)
		}
		if u, err := tc.parse(good.String()); err != nil || u != good {
			t.Errorf("%s: valid ID failed: %v", tc.code, err)
		}
	}
}

// testDecodeRejectsInvalidIDs decodes serialized events and commands with
// each ID replaced by one that isn't a UUID; a null causation ID is accepted.
func testDecodeRejectsInvalidIDs(t *testing.T) {
	id := NewUUIDv7().String()
	q := func(s string) string { return `"` + s + `"` }
	event := func(eventID, corr, cause, cmdCause string) string {
		return `{"event_id":` + eventID + `,"event_type":"E","event_version":"1.0.0","correlation_id":` + corr +
			`,"causation_id":` + cause + `,"command_causation_id":` + cmdCause +
			`,"data":{},"metadata":{},"occurred_at":"2026-01-01T00:00:00.000Z"}`
	}
	command := func(cmdID, corr, cause string) string {
		return `{"command_id":` + cmdID + `,"command_type":"C","correlation_id":` + corr +
			`,"causation_id":` + cause + `,"data":{},"metadata":{},"timestamp":"2026-01-01T00:00:00.000Z"}`
	}
	for _, c := range []struct {
		name string
		json string
		code ErrorCode // "" means it decodes
	}{
		{"event: every ID valid", event(q(id), q(id), q(id), q(id)), ""},
		{"event: null causation IDs", event(q(id), q(id), "null", "null"), ""},
		{"event: event ID", event(q("x"), q(id), "null", "null"), CodeInvalidEventID},
		{"event: correlation ID", event(q(id), q("x"), "null", "null"), CodeInvalidCorrelationID},
		{"event: empty correlation ID", event(q(id), q(""), "null", "null"), CodeInvalidCorrelationID},
		{"event: causation ID", event(q(id), q(id), q("x"), "null"), CodeInvalidCausationID},
		{"event: command causation ID", event(q(id), q(id), q(id), q("x")), CodeInvalidCommandCausationID},
		{"command: every ID valid", command(q(id), q(id), q(id)), ""},
		{"command: null causation ID", command(q(id), q(id), "null"), ""},
		{"command: command ID", command(q("x"), q(id), "null"), CodeInvalidCommandID},
		{"command: correlation ID", command(q(id), q("x"), "null"), CodeInvalidCommandCorrelationID},
		{"command: causation ID", command(q(id), q(id), q("x")), CodeInvalidCommandCausationID},
	} {
		var err error
		if c.name[0] == 'e' {
			var e SerializedEvent
			err = json.Unmarshal([]byte(c.json), &e)
		} else {
			var cmd SerializedCommand
			err = json.Unmarshal([]byte(c.json), &cmd)
		}
		switch {
		case c.code == "" && err != nil:
			t.Errorf("%s: %v", c.name, err)
		case c.code != "" && !isCode(err, c.code):
			t.Errorf("%s: got %v, want %s", c.name, err, c.code)
		}
	}
}

func TestExecutionContextPropagation(t *testing.T) {
	// §28.2: request → command → event → saga command.
	root := NewExecutionContext(UUID{})
	if root.CorrelationID.IsZero() || !root.CausationID.IsZero() {
		t.Fatalf("root %+v", root)
	}
	ctx := WithExecutionContext(context.Background(), root)

	cmd := NewCommandEnvelope(ctx)
	if cmd.CorrelationID != root.CorrelationID {
		t.Fatal("command lost correlation")
	}
	cmdCtx := WithExecutionContext(ctx, root.ForCommand(cmd))
	ev := NewEventEnvelope(cmdCtx)
	if ev.CorrelationID != root.CorrelationID || ev.CausationID != cmd.ID || ev.CommandCausationID != cmd.CausationID {
		t.Fatalf("event %+v from command %+v", ev, cmd)
	}
	evCtx := WithExecutionContext(ctx, root.ForEvent(ev))
	next := NewCommandEnvelope(evCtx)
	if next.CorrelationID != root.CorrelationID || next.CausationID != ev.ID {
		t.Fatalf("saga command %+v", next)
	}
	if !root.ForEvent(ev).CommandCausationID.IsZero() {
		t.Error("ForEvent should clear CommandCausationID")
	}
}

func TestNestedExecutionContext(t *testing.T) {
	t.Run("envelope.nested-scope-restores-context", func(t *testing.T) {
		outer := NewExecutionContext(UUID{})
		outer.Metadata = MustMetadata(map[string]any{"user": "u1"})
		ctx := WithExecutionContext(context.Background(), outer)
		unit := &fakeUnit{}
		err := ExecuteInUnit(ctx, unit, func(u context.Context) error {
			cmd := NewCommandEnvelope(u)
			nested := WithExecutionContext(u, outer.ForCommand(cmd))

			// The nested scope sees the enclosing values and the active unit.
			got, ok := ExecutionContextFrom(nested)
			if !ok || got.CorrelationID != outer.CorrelationID || !got.Metadata.Equal(outer.Metadata) || got.CausationID != cmd.ID {
				t.Errorf("nested context = %+v", got)
			}
			if active, ok := ActiveUnit(nested); !ok || active != unit {
				t.Errorf("the nested scope lost the unit of work")
			}
			if e := NewEventEnvelope(nested); e.CausationID != cmd.ID || e.CorrelationID != outer.CorrelationID {
				t.Errorf("event in the nested scope = %+v", e)
			}

			// When it ends, the enclosing context is back.
			back, _ := ExecutionContextFrom(u)
			if back.CorrelationID != outer.CorrelationID || !back.CausationID.IsZero() || !back.Metadata.Equal(outer.Metadata) {
				t.Errorf("enclosing context after the nested scope = %+v", back)
			}
			if e := NewEventEnvelope(u); !e.CausationID.IsZero() {
				t.Errorf("event after the nested scope has causation %v", e.CausationID)
			}
			if _, ok := ActiveUnit(u); !ok {
				t.Errorf("the enclosing scope lost the unit of work")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestExecutionContextDerivedDoesNotChangeParent(t *testing.T) {
	parent := WithExecutionContext(context.Background(), NewExecutionContext(UUID{}))
	before, _ := ExecutionContextFrom(parent)
	child := WithExecutionContext(parent, NewExecutionContext(UUID{}))
	after, _ := ExecutionContextFrom(parent)
	if before.CorrelationID != after.CorrelationID {
		t.Error("parent changed")
	}
	if c, _ := ExecutionContextFrom(child); c.CorrelationID == before.CorrelationID {
		t.Error("child not replaced")
	}
	if _, ok := ExecutionContextFrom(context.Background()); ok {
		t.Error("empty context reported one")
	}
}
