package tarodomain

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// depositClone claims Deposit's name from another Go type.
type depositClone struct{}

func (depositClone) CommandName() string { return "Deposit" }

type unnamedCommand struct{}

func (unnamedCommand) CommandName() string { return "" }

// pointerCommand implements Command only through its pointer.
type pointerCommand struct{}

func (*pointerCommand) CommandName() string { return "Pointer" }

// namedBus is an EventBus that only has a name.
type namedBus string

func (b namedBus) Name() string                                  { return string(b) }
func (namedBus) PublishAll(context.Context, []DomainEvent) error { return nil }

// busRepository records the bus its factory was given.
type busRepository struct {
	Repository[*account]
	bus EventBus
}

func registryWith(t *testing.T, factory CommandHandlerFactory[deposit], opts ...CommandOption) *CommandRegistry {
	t.Helper()
	r := NewCommandRegistry()
	if err := RegisterCommand(r, factory, opts...); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRegisterAndResolveCommand(t *testing.T) {
	var got []int64
	var gotMode ConsistencyMode
	r := registryWith(t, func(c CommandContext) CommandHandler[deposit] {
		gotMode = c.Consistency()
		return CommandHandlerFunc[deposit](func(_ context.Context, m CommandMessage[deposit]) error {
			got = append(got, m.Command.Amount)
			return nil
		})
	}, CommandConsistency(ConsistencyStrong), CommandHandlerName("DepositHandler"))
	if err := RegisterCommand(r, func(CommandContext) CommandHandler[withdraw] { return nil }); err != nil {
		t.Fatal(err)
	}

	reg, err := r.Resolve(Erase(NewCommandMessage(context.Background(), deposit{3})))
	if err != nil {
		t.Fatal(err)
	}
	if reg.Name() != "Deposit" || reg.HandlerName() != "DepositHandler" || reg.GoType() != reflect.TypeFor[deposit]() {
		t.Errorf("registration %+v", reg)
	}
	if mode, ok := reg.Consistency(); !ok || mode != ConsistencyStrong {
		t.Errorf("consistency %q %v", mode, ok)
	}
	cc := NewCommandContext(ConsistencyEventual, namedBus("bus"), nil)
	if err := reg.Handle(context.Background(), cc, Erase(NewCommandMessage(context.Background(), deposit{7}))); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []int64{7}) || gotMode != ConsistencyEventual {
		t.Errorf("handled %v in %q", got, gotMode)
	}

	w, err := r.Resolve(Erase(NewCommandMessage(context.Background(), withdraw{})))
	if err != nil {
		t.Fatal(err)
	}
	if mode, ok := w.Consistency(); ok || mode != "" {
		t.Errorf("withdraw has override %q", mode)
	}
	if w.HandlerName() != "Withdraw" {
		t.Errorf("default handler name %q", w.HandlerName())
	}
	if err := w.Handle(context.Background(), cc, Erase(NewCommandMessage(context.Background(), withdraw{}))); !isCode(err, CodeInvalidConfiguration) {
		t.Errorf("nil handler: %v", err)
	}
	if !r.Has("Deposit") || r.Has("Nope") || !slices.Equal(r.Names(), []string{"Deposit", "Withdraw"}) {
		t.Errorf("Has/Names: %v", r.Names())
	}
}

func TestHandlerFactoryRunsForEveryAttempt(t *testing.T) {
	made := 0
	r := registryWith(t, func(CommandContext) CommandHandler[deposit] {
		made++
		return CommandHandlerFunc[deposit](func(context.Context, CommandMessage[deposit]) error { return nil })
	})
	cmd := Erase(NewCommandMessage(context.Background(), deposit{1}))
	reg, _ := r.Resolve(cmd)
	for range 3 {
		if err := reg.Handle(context.Background(), CommandContext{}, cmd); err != nil {
			t.Fatal(err)
		}
	}
	if made != 3 {
		t.Errorf("factory ran %d times, want 3", made)
	}
}

func TestHandlerErrorPassesThrough(t *testing.T) {
	boom := NewDomainError("INSUFFICIENT_FUNDS", "no")
	r := registryWith(t, func(CommandContext) CommandHandler[deposit] {
		return CommandHandlerFunc[deposit](func(context.Context, CommandMessage[deposit]) error { return boom })
	})
	cmd := Erase(NewCommandMessage(context.Background(), deposit{1}))
	reg, _ := r.Resolve(cmd)
	if err := reg.Handle(context.Background(), CommandContext{}, cmd); !errors.Is(err, boom) {
		t.Errorf("got %v", err)
	}
}

func TestRegisterCommandRejects(t *testing.T) {
	ok := func(CommandContext) CommandHandler[deposit] { return nil }
	r := registryWith(t, ok)

	err := RegisterCommand(r, func(CommandContext) CommandHandler[depositClone] { return nil })
	if !isCode(err, CodeInvalidConfiguration) || !strings.Contains(err.Error(), "deposit") ||
		!strings.Contains(err.Error(), "depositClone") {
		t.Errorf("duplicate: %v", err)
	}
	if err := RegisterCommand(r, ok); !isCode(err, CodeInvalidConfiguration) {
		t.Errorf("same type twice: %v", err)
	}
	if err := RegisterCommand(r, func(CommandContext) CommandHandler[*pointerCommand] { return nil }); !isCode(err, CodeInvalidConfiguration) ||
		!strings.Contains(err.Error(), "pointer") {
		t.Errorf("pointer: %v", err)
	}
	if err := RegisterCommand(r, func(CommandContext) CommandHandler[Command] { return nil }); !isCode(err, CodeInvalidConfiguration) {
		t.Errorf("interface: %v", err)
	}
	if err := RegisterCommand(r, func(CommandContext) CommandHandler[unnamedCommand] { return nil }); !isCode(err, CodeInvalidConfiguration) {
		t.Errorf("empty name: %v", err)
	}
	fresh := NewCommandRegistry()
	if err := RegisterCommand[deposit](fresh, nil); !isCode(err, CodeInvalidConfiguration) {
		t.Errorf("nil factory: %v", err)
	}
	if err := RegisterCommand(fresh, ok, CommandConsistency("sometimes")); !isCode(err, CodeInvalidConfiguration) {
		t.Errorf("bad mode: %v", err)
	}
	if err := RegisterCommand(fresh, ok, CommandHandlerName("")); !isCode(err, CodeInvalidConfiguration) {
		t.Errorf("empty handler name: %v", err)
	}
	if fresh.Has("Deposit") {
		t.Error("a rejected registration was kept")
	}
}

func TestUnknownCommand(t *testing.T) {
	r := registryWith(t, func(CommandContext) CommandHandler[deposit] { return nil })
	_, err := r.Resolve(Erase(NewCommandMessage(context.Background(), withdraw{})))
	if !isCode(err, CodeCommandHandlerNotRegistered) {
		t.Errorf("unknown name: %v", err)
	}
	// Same name, another Go type.
	clone := Erase(NewCommandMessage(context.Background(), depositClone{}))
	if _, err := r.Resolve(clone); !isCode(err, CodeCommandHandlerNotRegistered) {
		t.Errorf("other type: %v", err)
	}
	reg, _ := r.Resolve(Erase(NewCommandMessage(context.Background(), deposit{})))
	if err := reg.Handle(context.Background(), CommandContext{}, clone); !isCode(err, CodeCommandHandlerNotRegistered) {
		t.Errorf("handle other type: %v", err)
	}
	if _, err := r.Deserialize(SerializedCommand{CommandID: NewUUIDv7(), CommandType: "Withdraw", Data: json.RawMessage(`{}`)}); !isCode(err, CodeCommandHandlerNotRegistered) {
		t.Errorf("deserialize unknown: %v", err)
	}
}

func TestDeserializeCommand(t *testing.T) {
	r := registryWith(t, func(CommandContext) CommandHandler[deposit] { return nil })
	m := NewCommandMessage(context.Background(), deposit{42}).
		WithCausationID(NewUUIDv7()).
		WithMetadata(MustMetadata(map[string]any{"user": "u1"}))
	s, err := Erase(m).Serialize()
	if err != nil {
		t.Fatal(err)
	}
	wire, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	var back SerializedCommand
	if err := json.Unmarshal(wire, &back); err != nil {
		t.Fatal(err)
	}
	a, err := r.Deserialize(back)
	if err != nil {
		t.Fatal(err)
	}
	typed, ok := CommandAs[deposit](a)
	if !ok || typed.Command.Amount != 42 || a.Name() != "Deposit" {
		t.Fatalf("%+v %v", a, ok)
	}
	e := typed.Envelope
	if e.ID != m.Envelope.ID || e.CorrelationID != m.Envelope.CorrelationID ||
		e.CausationID != m.Envelope.CausationID || !e.Metadata.Equal(m.Envelope.Metadata) ||
		!e.Timestamp.Equal(m.Envelope.Timestamp) {
		t.Errorf("envelope %+v, want %+v", e, m.Envelope)
	}
	if _, err := r.Resolve(a); err != nil {
		t.Errorf("deserialized command doesn't resolve: %v", err)
	}

	s.Data = json.RawMessage(`{"amount":"lots"}`)
	_, err = r.Deserialize(s)
	if !isCode(err, CodeCommandValidation) || errors.Unwrap(err) == nil {
		t.Errorf("bad data: %v", err)
	}
	if fe, _ := AsError(err); fe.Context["commandId"] != s.CommandID.String() {
		t.Errorf("context %v", fe.Context)
	}
}

func TestRepositoryFor(t *testing.T) {
	repos := NewRepositoryRegistry()
	err := RegisterRepository(repos, func(bus EventBus) Repository[*account] {
		return busRepository{bus: bus}
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, bus := range []EventBus{namedBus("strong"), namedBus("eventual")} {
		repo, err := RepositoryFor[*account](NewCommandContext(ConsistencyStrong, bus, repos))
		if err != nil {
			t.Fatal(err)
		}
		if got := repo.(busRepository).bus; got != bus {
			t.Errorf("repository on %v, want %v", got, bus)
		}
	}
	cc := NewCommandContext(ConsistencyStrong, namedBus("b"), repos)
	if cc.Bus() != namedBus("b") {
		t.Errorf("bus %v", cc.Bus())
	}
	if _, err := RepositoryFor[*plainAggregate](cc); !isCode(err, CodeAggregateNotRegistered) {
		t.Errorf("unregistered: %v", err)
	}
	if _, err := RepositoryFor[*account](CommandContext{}); !isCode(err, CodeAggregateNotRegistered) {
		t.Errorf("no registry: %v", err)
	}
	if err := RegisterRepository(repos, func(EventBus) Repository[*account] { return nil }); !isCode(err, CodeInvalidConfiguration) {
		t.Errorf("duplicate: %v", err)
	}
	if err := RegisterRepository[*plainAggregate](repos, nil); !isCode(err, CodeInvalidConfiguration) {
		t.Errorf("nil factory: %v", err)
	}
}

func TestCommandResultJSON(t *testing.T) {
	cmdID := NewUUIDv7()
	ev, err := NewDomainEvent(NewEventEnvelope(context.Background()), opened{})
	if err != nil {
		t.Fatal(err)
	}
	ref := NewEventRef("account-1", 4, ev)
	if ref.EventID != ev.Envelope().ID || ref.EventType != "AccountOpened" || ref.StreamID != "account-1" || ref.Version != 4 {
		t.Errorf("ref %+v", ref)
	}
	res := CommandDispatchResult{Status: CommandProcessed, CommandID: cmdID, Events: []EventRef{ref}}
	body, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"status":"processed","commandId":"` + cmdID.String() + `","events":[{"eventId":"` +
		ev.Envelope().ID.String() + `","eventType":"AccountOpened","streamId":"account-1","version":4}]}`
	if string(body) != want {
		t.Errorf("got  %s\nwant %s", body, want)
	}

	empty, _ := json.Marshal(CommandDispatchResult{Status: CommandProcessed, CommandID: cmdID})
	if !strings.HasSuffix(string(empty), `"events":[]}`) {
		t.Errorf("empty events: %s", empty)
	}
	stored, err := CommandResult{CommandID: cmdID}.Encode()
	if err != nil || string(stored) != `{"commandId":"`+cmdID.String()+`","events":[]}` {
		t.Errorf("empty stored: %s %v", stored, err)
	}
}

func TestDuplicateRestoresStoredResult(t *testing.T) {
	cmdID := NewUUIDv7()
	first := CommandDispatchResult{Status: CommandProcessed, CommandID: cmdID, Events: []EventRef{
		{EventID: NewUUIDv7(), EventType: "A", StreamID: "s-1", Version: 1},
		{EventID: NewUUIDv7(), EventType: "B", StreamID: "s-1", Version: 2},
	}}
	stored, err := first.Stored().Encode()
	if err != nil {
		t.Fatal(err)
	}
	dup, err := DuplicateOf(cmdID, stored)
	if err != nil {
		t.Fatal(err)
	}
	if dup.Status != CommandDuplicate || dup.CommandID != cmdID || !slices.Equal(dup.Events, first.Events) {
		t.Errorf("duplicate %+v", dup)
	}

	none, err := DuplicateOf(cmdID, nil)
	if err != nil || none.Status != CommandDuplicate || none.Events == nil || len(none.Events) != 0 {
		t.Errorf("no stored result: %+v %v", none, err)
	}
	if _, err := DuplicateOf(NewUUIDv7(), stored); !isCode(err, CodeSerializationError) {
		t.Errorf("other command's result: %v", err)
	}
	if _, err := DuplicateOf(cmdID, json.RawMessage(`{"events":`)); !isCode(err, CodeSerializationError) {
		t.Errorf("broken JSON: %v", err)
	}
}

func TestBatchFailed(t *testing.T) {
	boom := errors.New("boom")
	b := BatchDispatchResult{Outcomes: []CommandOutcome{
		{CommandType: "A"}, {CommandType: "B", Err: boom}, {CommandType: "C"},
	}}
	f := b.Failed()
	if len(f) != 1 || f[0].CommandType != "B" {
		t.Errorf("failed %+v", f)
	}
}
