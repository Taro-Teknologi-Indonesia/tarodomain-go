package tarodomain

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"sync"
)

// CommandHandlerFactory makes a fresh handler for one attempt of a command,
// on the pipeline described by c.
type CommandHandlerFactory[C Command] func(c CommandContext) CommandHandler[C]

// CommandOption configures a command's registration.
type CommandOption func(*commandOptions)

type commandOptions struct {
	consistency ConsistencyMode
	handlerName string
}

// CommandConsistency routes the command to the pipeline of mode, whatever
// the default (§11.3).
func CommandConsistency(mode ConsistencyMode) CommandOption {
	return func(o *commandOptions) { o.consistency = mode }
}

// CommandHandlerName sets the handler name stored with the command's
// idempotency mark (§14.1). It defaults to the command's name.
func CommandHandlerName(name string) CommandOption {
	return func(o *commandOptions) { o.handlerName = name }
}

// CommandRegistration is one registered command (§4.3): its name, Go type,
// consistency override and handler factory, with the Go type erased.
type CommandRegistration struct {
	name        string
	goType      reflect.Type
	handlerName string
	consistency ConsistencyMode
	decode      func(json.RawMessage) (Command, error)
	handle      func(ctx context.Context, c CommandContext, command AnyCommand) error
}

// Name returns the command's registered name.
func (r CommandRegistration) Name() string { return r.name }

// GoType returns the command's Go type.
func (r CommandRegistration) GoType() reflect.Type { return r.goType }

// HandlerName returns the name stored with the command's idempotency mark.
func (r CommandRegistration) HandlerName() string { return r.handlerName }

// Consistency returns the command's consistency override, and false if it
// follows the default.
func (r CommandRegistration) Consistency() (ConsistencyMode, bool) {
	return r.consistency, r.consistency != ""
}

// Handle makes a fresh handler with c and runs the command through it. A
// command whose payload isn't the registered Go type is
// COMMAND_HANDLER_NOT_REGISTERED; a factory that returns nil is
// INVALID_CONFIGURATION.
func (r CommandRegistration) Handle(ctx context.Context, c CommandContext, command AnyCommand) error {
	return r.handle(ctx, c, command)
}

// CommandRegistry maps command names to their Go types and handlers (§4.3).
// Register every command while the application is built; after that, any
// number of goroutines may read through it at once.
type CommandRegistry struct {
	mu       sync.RWMutex
	commands map[string]CommandRegistration
}

// NewCommandRegistry returns an empty registry.
func NewCommandRegistry() *CommandRegistry {
	return &CommandRegistry{commands: map[string]CommandRegistration{}}
}

// RegisterCommand registers C under its CommandName with the factory of its
// handlers. C must be a non-pointer, non-interface type with a non-empty
// name, the factory must not be nil, and a consistency override must be
// strong or eventual: INVALID_CONFIGURATION otherwise. A second handler for
// the same name is INVALID_CONFIGURATION, naming both Go types.
func RegisterCommand[C Command](r *CommandRegistry, factory CommandHandlerFactory[C], opts ...CommandOption) error {
	t := reflect.TypeFor[C]()
	switch t.Kind() {
	case reflect.Pointer:
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("command type %s must be registered by value, not as a pointer", t)).
			WithContext("type", t.String())
	case reflect.Interface:
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("command type %s is an interface; register a concrete type", t)).
			WithContext("type", t.String())
	}
	var zero C
	name := zero.CommandName()
	if name == "" {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("command type %s has an empty CommandName", t)).
			WithContext("type", t.String())
	}
	if factory == nil {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("handler factory for command %s is nil", name)).
			WithContext("commandType", name)
	}
	o := commandOptions{handlerName: name}
	for _, opt := range opts {
		opt(&o)
	}
	if o.consistency != "" {
		if _, err := ParseConsistencyMode(string(o.consistency)); err != nil {
			return err.(*Error).WithContext("commandType", name)
		}
	}
	if o.handlerName == "" {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("command %s has an empty handler name", name)).
			WithContext("commandType", name)
	}
	reg := CommandRegistration{
		name:        name,
		goType:      t,
		handlerName: o.handlerName,
		consistency: o.consistency,
		decode: func(data json.RawMessage) (Command, error) {
			var c C
			if err := json.Unmarshal(data, &c); err != nil {
				return nil, err
			}
			return c, nil
		},
		handle: func(ctx context.Context, cc CommandContext, command AnyCommand) error {
			m, ok := CommandAs[C](command)
			if !ok {
				return notRegisteredType(command)
			}
			h := factory(cc)
			if h == nil {
				return NewError(CodeInvalidConfiguration,
					fmt.Sprintf("handler factory for command %s returned nil", name)).
					WithContext("commandType", name)
			}
			return h.Handle(ctx, m)
		},
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if prev, ok := r.commands[name]; ok {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("command %s already has a handler, for %s; %s claims the same name", name, prev.goType, t)).
			WithContext("commandType", name).
			WithContext("registered", prev.goType.String()).
			WithContext("type", t.String())
	}
	r.commands[name] = reg
	return nil
}

// Resolve returns the registration that handles the command. An unknown
// name, or a payload of another Go type than the one registered under the
// name, is COMMAND_HANDLER_NOT_REGISTERED.
func (r *CommandRegistry) Resolve(command AnyCommand) (CommandRegistration, error) {
	reg, ok := r.lookup(command.Name())
	if !ok {
		return CommandRegistration{}, NewError(CodeCommandHandlerNotRegistered,
			fmt.Sprintf("no handler is registered for command %s", command.Name())).
			WithContext("commandType", command.Name())
	}
	if reflect.TypeOf(command.Payload()) != reg.goType {
		return CommandRegistration{}, notRegisteredType(command)
	}
	return reg, nil
}

// Has reports whether a handler is registered under the name.
func (r *CommandRegistry) Has(name string) bool {
	_, ok := r.lookup(name)
	return ok
}

// Names returns the registered command names, alphabetically.
func (r *CommandRegistry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.commands))
	for n := range r.commands {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// Deserialize turns a command in its stored or wire form back into an
// AnyCommand (§4.3). An unknown type is COMMAND_HANDLER_NOT_REGISTERED, and
// data that doesn't fit the command's Go type is COMMAND_VALIDATION.
func (r *CommandRegistry) Deserialize(s SerializedCommand) (AnyCommand, error) {
	reg, ok := r.lookup(s.CommandType)
	if !ok {
		return AnyCommand{}, NewError(CodeCommandHandlerNotRegistered,
			fmt.Sprintf("no handler is registered for command %s", s.CommandType)).
			WithContext("commandType", s.CommandType).
			WithContext("commandId", s.CommandID.String())
	}
	payload, err := reg.decode(s.Data)
	if err != nil {
		return AnyCommand{}, NewError(CodeCommandValidation,
			fmt.Sprintf("data does not fit command %s", s.CommandType)).
			WithContext("commandType", s.CommandType).
			WithContext("commandId", s.CommandID.String()).
			WithCause(err)
	}
	return AnyCommand{name: reg.name, envelope: s.Envelope(), payload: payload}, nil
}

func (r *CommandRegistry) lookup(name string) (CommandRegistration, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	reg, ok := r.commands[name]
	return reg, ok
}

func notRegisteredType(command AnyCommand) *Error {
	t := reflect.TypeOf(command.Payload())
	return NewError(CodeCommandHandlerNotRegistered,
		fmt.Sprintf("command %s is registered for another Go type than %v", command.Name(), t)).
		WithContext("commandType", command.Name()).
		WithContext("type", fmt.Sprint(t))
}
