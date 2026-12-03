package tarodomain

import (
	"context"
	"fmt"
)

// CommandDispatcher routes each command to the pipeline of its consistency:
// the registration's override, else the default (§4.2, §11.3).
// It is safe for concurrent use.
type CommandDispatcher struct {
	commands    *CommandRegistry
	defaultMode ConsistencyMode
	strong      *CommandPipeline
	eventual    *CommandPipeline
}

// NewCommandDispatcher returns a dispatcher over the two pipelines, which
// must share one command registry. Either may be nil if no command is routed
// to it, but the default mode's pipeline is required. An unknown mode, a
// pipeline of the other mode in a slot, or pipelines with different
// registries is INVALID_CONFIGURATION.
func NewCommandDispatcher(defaultMode ConsistencyMode, strong, eventual *CommandPipeline) (*CommandDispatcher, error) {
	if _, err := ParseConsistencyMode(string(defaultMode)); err != nil {
		return nil, err
	}
	d := &CommandDispatcher{defaultMode: defaultMode, strong: strong, eventual: eventual}
	if d.pipeline(defaultMode) == nil {
		return nil, NewError(CodeInvalidConfiguration,
			fmt.Sprintf("the default consistency is %s, but there is no %s pipeline", defaultMode, defaultMode)).
			WithContext("consistency", string(defaultMode))
	}
	for _, slot := range []struct {
		mode ConsistencyMode
		p    *CommandPipeline
	}{{ConsistencyStrong, strong}, {ConsistencyEventual, eventual}} {
		if slot.p == nil {
			continue
		}
		if slot.p.Consistency() != slot.mode {
			return nil, NewError(CodeInvalidConfiguration,
				fmt.Sprintf("the %s pipeline slot holds a %s pipeline", slot.mode, slot.p.Consistency()))
		}
		if d.commands == nil {
			d.commands = slot.p.Commands()
		} else if d.commands != slot.p.Commands() {
			return nil, NewError(CodeInvalidConfiguration, "the strong and eventual pipelines use different command registries")
		}
	}
	return d, nil
}

// DefaultConsistency returns the mode of commands without an override.
func (d *CommandDispatcher) DefaultConsistency() ConsistencyMode { return d.defaultMode }

func (d *CommandDispatcher) pipeline(mode ConsistencyMode) *CommandPipeline {
	if mode == ConsistencyStrong {
		return d.strong
	}
	return d.eventual
}

// ConsistencyOf returns the mode the registration is routed to.
func (d *CommandDispatcher) ConsistencyOf(reg CommandRegistration) ConsistencyMode {
	if mode, ok := reg.Consistency(); ok {
		return mode
	}
	return d.defaultMode
}

// Resolve returns the registration that handles the command, and the
// pipeline it is routed to. An unknown command is
// COMMAND_HANDLER_NOT_REGISTERED; one routed to a mode with no pipeline is
// INVALID_CONFIGURATION.
func (d *CommandDispatcher) Resolve(command AnyCommand) (CommandRegistration, *CommandPipeline, error) {
	reg, err := d.commands.Resolve(command)
	if err != nil {
		return CommandRegistration{}, nil, err
	}
	mode := d.ConsistencyOf(reg)
	p := d.pipeline(mode)
	if p == nil {
		return CommandRegistration{}, nil, NewError(CodeInvalidConfiguration,
			fmt.Sprintf("command %s is routed to the %s pipeline, which is not configured", command.Name(), mode)).
			WithContext("commandType", command.Name()).
			WithContext("consistency", string(mode))
	}
	return reg, p, nil
}

// CanDispatch reports whether the command has a handler and a pipeline.
func (d *CommandDispatcher) CanDispatch(command AnyCommand) bool {
	_, _, err := d.Resolve(command)
	return err == nil
}

// Dispatch runs the command in its pipeline (see [CommandPipeline.Dispatch]).
func (d *CommandDispatcher) Dispatch(ctx context.Context, command AnyCommand) (CommandDispatchResult, error) {
	reg, p, err := d.Resolve(command)
	if err != nil {
		return CommandDispatchResult{}, err
	}
	return p.run(ctx, reg, command)
}

// DispatchAll dispatches the commands one after another, in order. Without
// continueOnError it stops at the first failure, and the commands after it
// are listed in Skipped; with it every command runs.
func (d *CommandDispatcher) DispatchAll(ctx context.Context, commands []AnyCommand, continueOnError bool) BatchDispatchResult {
	var out BatchDispatchResult
	for i, c := range commands {
		r, err := d.Dispatch(ctx, c)
		out.Outcomes = append(out.Outcomes, CommandOutcome{
			CommandID: c.Envelope().ID, CommandType: c.Name(), Result: r, Err: err,
		})
		if err != nil && !continueOnError {
			for _, rest := range commands[i+1:] {
				out.Skipped = append(out.Skipped, rest.Envelope().ID)
			}
			break
		}
	}
	return out
}
