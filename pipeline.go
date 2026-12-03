package tarodomain

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// PipelineConfig is what a CommandPipeline is built from.
type PipelineConfig struct {
	// Consistency is the pipeline's mode: strong or eventual (§11).
	Consistency ConsistencyMode
	// Bus is the bus the pipeline's repositories publish to: the in-memory
	// bus with projections and sagas in strong mode, the queue bus in
	// eventual mode (§11.3).
	Bus EventBus
	// Commands resolves commands to their handlers.
	Commands *CommandRegistry
	// Repositories builds the repositories handlers get from
	// [RepositoryFor]. Nil means no aggregate is registered.
	Repositories *RepositoryRegistry
	// Idempotency holds the processed-command marks (§14.1).
	Idempotency CommandIdempotencyStore
	// NewUnit returns a new, inactive unit of work for each attempt, such as
	// a provider's CreateUnitOfWork. Strong mode needs one. In eventual mode
	// a nil function, or one that returns nil, runs without a unit, so the
	// append and the mark are two writes (§A, P3).
	NewUnit func() UnitOfWork
	// Checker retries attempts that lose an optimistic concurrency race.
	Checker *ConcurrencyChecker
	// OnPublishError receives an eventual-mode publish that failed after the
	// commit: the events are stored and catch-up delivers them (§11.2). Nil
	// logs a warning with slog.
	OnPublishError RepositoryErrorHook
}

// CommandPipeline runs commands in one consistency mode (§11.1, §11.2).
//
// Each attempt checks the command's mark, runs a fresh handler in the
// command's execution context, and marks the command with its result, all in
// one unit of work: in strong mode always, in eventual mode when there is a
// unit of work, where the bus also holds the events until the commit (P3). A
// conflict reruns the whole attempt through the checker.
//
// A command dispatched while a unit of work is active (a nested command, for
// example one a saga dispatches from a strong command's publish) joins that
// unit, whichever mode its pipeline has: it begins, commits, rolls back and
// retries nothing itself, and its events and mark commit with the outer
// command's or not at all (P15–P17).
//
// It is safe for concurrent use.
type CommandPipeline struct {
	mode           ConsistencyMode
	bus            EventBus
	commands       *CommandRegistry
	repositories   *RepositoryRegistry
	idempotency    CommandIdempotencyStore
	newUnit        func() UnitOfWork
	checker        *ConcurrencyChecker
	onPublishError RepositoryErrorHook
}

// NewCommandPipeline checks cfg and returns its pipeline. A missing bus,
// registry, idempotency store or checker, an unknown mode, or a strong
// pipeline without NewUnit is INVALID_CONFIGURATION.
func NewCommandPipeline(cfg PipelineConfig) (*CommandPipeline, error) {
	if _, err := ParseConsistencyMode(string(cfg.Consistency)); err != nil {
		return nil, err
	}
	missing := func(what string) error {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("%s command pipeline needs %s", cfg.Consistency, what)).
			WithContext("consistency", string(cfg.Consistency))
	}
	switch {
	case cfg.Bus == nil:
		return nil, missing("an event bus")
	case cfg.Commands == nil:
		return nil, missing("a command registry")
	case cfg.Idempotency == nil:
		return nil, missing("a command idempotency store")
	case cfg.Checker == nil:
		return nil, missing("a concurrency checker")
	case cfg.Consistency == ConsistencyStrong && cfg.NewUnit == nil:
		return nil, missing("a unit of work")
	}
	hook := cfg.OnPublishError
	if hook == nil {
		hook = logRepositoryError("events committed but not published; catch-up will deliver them")
	}
	return &CommandPipeline{
		mode:           cfg.Consistency,
		bus:            cfg.Bus,
		commands:       cfg.Commands,
		repositories:   cfg.Repositories,
		idempotency:    cfg.Idempotency,
		newUnit:        cfg.NewUnit,
		checker:        cfg.Checker,
		onPublishError: hook,
	}, nil
}

// Consistency returns the pipeline's mode.
func (p *CommandPipeline) Consistency() ConsistencyMode { return p.mode }

// Commands returns the registry the pipeline resolves commands with.
func (p *CommandPipeline) Commands() *CommandRegistry { return p.commands }

// Dispatch runs the command in this pipeline, whatever its consistency
// override. A command already processed is answered from its stored result
// as CommandDuplicate, without running the handler (§14.1, P5). An unknown
// command is COMMAND_HANDLER_NOT_REGISTERED; a handler's error comes back
// unchanged.
func (p *CommandPipeline) Dispatch(ctx context.Context, command AnyCommand) (CommandDispatchResult, error) {
	reg, err := p.commands.Resolve(command)
	if err != nil {
		return CommandDispatchResult{}, err
	}
	return p.run(ctx, reg, command)
}

// run dispatches a resolved command.
func (p *CommandPipeline) run(ctx context.Context, reg CommandRegistration, command AnyCommand) (CommandDispatchResult, error) {
	if _, joined := ActiveUnit(ctx); joined {
		// Nested (P15, P16): no unit, retry or repeat handling of its own.
		return p.attempt(ctx, reg, command)
	}
	var result CommandDispatchResult
	err := p.checker.WithRetry(ctx, func(ctx context.Context) error {
		r, err := p.ownAttempt(ctx, reg, command)
		result = r
		return err
	})
	if err != nil {
		return CommandDispatchResult{}, err
	}
	return result, nil
}

// ownAttempt is one attempt of an outermost command, in a unit of work of its
// own when there is one. A command another run marked first is a repeat.
func (p *CommandPipeline) ownAttempt(ctx context.Context, reg CommandRegistration, command AnyCommand) (CommandDispatchResult, error) {
	var unit UnitOfWork
	if p.newUnit != nil {
		unit = p.newUnit()
	}
	var result CommandDispatchResult
	var err error
	switch {
	case unit != nil:
		err = ExecuteInUnit(ctx, unit, func(ctx context.Context) error {
			r, err := p.attempt(ctx, reg, command)
			result = r
			return err
		})
	case p.mode == ConsistencyStrong:
		err = NewError(CodeInvalidConfiguration, "strong command pipeline got no unit of work").
			WithContext("commandType", command.Name())
	default:
		result, err = p.attempt(ctx, reg, command)
	}
	if err != nil && errors.Is(err, ErrCode(CodeCommandAlreadyProcessed)) {
		return p.repeatOf(ctx, command, err)
	}
	return result, err
}

// repeatOf answers a command whose mark lost the race to another run (§11.2,
// §14.1) from that run's stored result. If the command has no mark, the
// repeat was another command's, and err comes back.
func (p *CommandPipeline) repeatOf(ctx context.Context, command AnyCommand, err error) (CommandDispatchResult, error) {
	id := command.Envelope().ID
	stored, found, gerr := p.idempotency.GetResult(ctx, id)
	if gerr != nil {
		return CommandDispatchResult{}, gerr
	}
	if !found {
		return CommandDispatchResult{}, err
	}
	return DuplicateOf(id, stored)
}

// attempt checks the mark, runs a fresh handler and marks the command, in
// whatever unit of work ctx carries.
func (p *CommandPipeline) attempt(ctx context.Context, reg CommandRegistration, command AnyCommand) (CommandDispatchResult, error) {
	id := command.Envelope().ID
	stored, found, err := p.idempotency.GetResult(ctx, id)
	if err != nil {
		return CommandDispatchResult{}, err
	}
	if found {
		return DuplicateOf(id, stored)
	}

	hctx := WithExecutionContext(ctx, ExecutionContext{}.ForCommand(command.Envelope()))
	hctx, saved := withSavedEvents(hctx)
	bus := p.bus
	if p.mode == ConsistencyEventual {
		bus = &afterCommitBus{bus: p.bus, onError: p.onPublishError}
	}
	if err := reg.Handle(hctx, NewCommandContext(p.mode, bus, p.repositories), command); err != nil {
		return CommandDispatchResult{}, err
	}

	result := CommandDispatchResult{Status: CommandProcessed, CommandID: id, Events: saved.list()}
	data, err := result.Stored().Encode()
	if err != nil {
		return CommandDispatchResult{}, err
	}
	if err := p.idempotency.MarkProcessed(ctx, id, command.Name(), reg.HandlerName(), data); err != nil {
		return CommandDispatchResult{}, err
	}
	// MarkProcessed keeps the first mark. If the one stored isn't ours,
	// another run marked the command first: this one is a repeat.
	got, found, err := p.idempotency.GetResult(ctx, id)
	if err != nil {
		return CommandDispatchResult{}, err
	}
	if found && !isResult(got, result.Stored()) {
		return CommandDispatchResult{}, NewError(CodeCommandAlreadyProcessed,
			fmt.Sprintf("command %s was processed by another run", id)).
			WithContext("commandId", id.String()).
			WithContext("commandType", command.Name())
	}
	return result, nil
}

// isResult reports whether stored is r.
func isResult(stored []byte, r CommandResult) bool {
	got, err := DecodeCommandResult(stored)
	if err != nil {
		return false
	}
	return got.CommandID == r.CommandID && slices.Equal(got.Events, r.Events)
}

// afterCommitBus holds what an eventual command publishes inside a unit of
// work until the outermost commit, so a rolled-back attempt sends nothing
// (§11.2, P3). Outside a unit it publishes at once.
type afterCommitBus struct {
	bus     EventBus
	onError RepositoryErrorHook
}

func (b *afterCommitBus) Name() string { return b.bus.Name() }

func (b *afterCommitBus) PublishAll(ctx context.Context, events []DomainEvent) error {
	held := slices.Clone(events)
	publish := func() {
		if err := b.bus.PublishAll(ctx, held); err != nil {
			b.onError(ctx, NewInfrastructureError(string(CodeEventPublishFailed),
				"committed events were not published on "+b.bus.Name()).
				WithContext("bus", b.bus.Name()).
				WithContext("events", len(held)).
				WithCause(err))
		}
	}
	if AfterCommit(ctx, publish) {
		return nil
	}
	return b.bus.PublishAll(ctx, events)
}
