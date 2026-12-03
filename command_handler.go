package tarodomain

import (
	"context"
	"fmt"
	"reflect"
	"sync"
)

// CommandHandler executes one type of command (§4.1). It loads aggregates
// through [RepositoryFor], calls their methods and saves them; a business
// rule it finds broken is a domain error.
//
// A handler may touch several aggregates or none, so it names no aggregate
// type. The pipeline makes a fresh handler for every attempt (see
// [RegisterCommand]), so a handler may keep per-attempt state in its fields.
type CommandHandler[C Command] interface {
	Handle(ctx context.Context, command CommandMessage[C]) error
}

// CommandHandlerFunc adapts a function to a CommandHandler.
type CommandHandlerFunc[C Command] func(ctx context.Context, command CommandMessage[C]) error

// Handle calls f.
func (f CommandHandlerFunc[C]) Handle(ctx context.Context, command CommandMessage[C]) error {
	return f(ctx, command)
}

// CommandContext is what a handler's factory gets from the pipeline running
// the command: the pipeline's consistency mode and event bus, and the
// repositories built on that bus (§11.3).
type CommandContext struct {
	consistency  ConsistencyMode
	bus          EventBus
	repositories *RepositoryRegistry
}

// NewCommandContext returns the context a pipeline passes to handler
// factories. A nil repositories registry has no aggregates.
func NewCommandContext(consistency ConsistencyMode, bus EventBus, repositories *RepositoryRegistry) CommandContext {
	return CommandContext{consistency: consistency, bus: bus, repositories: repositories}
}

// Consistency returns the mode of the pipeline running the command.
func (c CommandContext) Consistency() ConsistencyMode { return c.consistency }

// Bus returns the pipeline's event bus, which its repositories publish to.
func (c CommandContext) Bus() EventBus { return c.bus }

// RepositoryFactory builds a repository for A that publishes to bus. Each
// pipeline calls it with its own bus.
type RepositoryFactory[A Aggregate] func(bus EventBus) Repository[A]

// RepositoryRegistry holds one RepositoryFactory per aggregate Go type.
// Register while the application is built; after that, any number of
// goroutines may resolve through it at once.
type RepositoryRegistry struct {
	mu        sync.RWMutex
	factories map[reflect.Type]any // A → RepositoryFactory[A]
}

// NewRepositoryRegistry returns an empty registry.
func NewRepositoryRegistry() *RepositoryRegistry {
	return &RepositoryRegistry{factories: map[reflect.Type]any{}}
}

// RegisterRepository registers the factory of A's repositories. A nil factory,
// or a second registration for A, is INVALID_CONFIGURATION.
func RegisterRepository[A Aggregate](r *RepositoryRegistry, factory RepositoryFactory[A]) error {
	t := reflect.TypeFor[A]()
	if factory == nil {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("repository factory for %s is nil", t)).
			WithContext("type", t.String())
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.factories[t]; ok {
		return NewError(CodeInvalidConfiguration,
			fmt.Sprintf("a repository for %s is already registered", t)).
			WithContext("type", t.String())
	}
	r.factories[t] = factory
	return nil
}

// RepositoryFor returns a repository for A on the context's bus. An A with no
// registered repository is AGGREGATE_NOT_REGISTERED.
func RepositoryFor[A Aggregate](c CommandContext) (Repository[A], error) {
	t := reflect.TypeFor[A]()
	var factory any
	if c.repositories != nil {
		c.repositories.mu.RLock()
		factory = c.repositories.factories[t]
		c.repositories.mu.RUnlock()
	}
	if factory == nil {
		return nil, NewError(CodeAggregateNotRegistered,
			fmt.Sprintf("no repository is registered for %s", t)).
			WithContext("type", t.String())
	}
	return factory.(RepositoryFactory[A])(c.bus), nil
}
