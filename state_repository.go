package tarodomain

import "context"

// StateRepository is what the user writes for a state-stored aggregate
// (§6.3): its own table, with no generic implementation. The framework wraps
// it in a [StateStoredRepository], which publishes the events.
//
// Both methods must join the unit of work in ctx, as the provider's stores
// do, so that a strong command stores the state and its events' effects in
// one transaction. [ToSnapshot] and [RestoreSnapshot] are a ready way to
// turn the aggregate into a row and back.
type StateRepository[A Aggregate] interface {
	// Load returns the stored aggregate at its stored version (see
	// [RestoreVersion]), or false if there is none.
	Load(ctx context.Context, id AggregateID) (A, bool, error)
	// SaveState stores the aggregate at aggregate.Root().Version(), only if
	// the stored version is aggregate.Root().CommittedVersion() (0 for a new
	// aggregate). Otherwise it stores nothing and returns
	// OPTIMISTIC_CONCURRENCY (see [OptimisticConcurrency]).
	SaveState(ctx context.Context, aggregate A) error
}

// StateExister is optionally implemented by a [StateRepository] that can
// tell whether an aggregate exists without loading it.
type StateExister interface {
	// Exists reports whether the aggregate is stored.
	Exists(ctx context.Context, id AggregateID) (bool, error)
}

// StateStoredRepository is the [Repository] of a state-stored aggregate: it
// stores state through the user's [StateRepository] and publishes events on
// its bus, so one user repository serves both pipelines' buses (§11.3).
type StateStoredRepository[A Aggregate] struct {
	aggregateType string
	state         StateRepository[A]
	bus           EventBus
	opts          repositoryOptions
}

var _ Repository[Aggregate] = (*StateStoredRepository[Aggregate])(nil)

// NewStateStoredRepository wraps state, publishing saved events on bus.
// aggregateType names the aggregate in AGGREGATE_NOT_FOUND. Of the options,
// only [OnPublishError] applies.
func NewStateStoredRepository[A Aggregate](aggregateType string, state StateRepository[A], bus EventBus, opts ...RepositoryOption) *StateStoredRepository[A] {
	return &StateStoredRepository[A]{aggregateType: aggregateType, state: state, bus: bus, opts: newRepositoryOptions(opts)}
}

// Load returns the aggregate, or AGGREGATE_NOT_FOUND.
func (r *StateStoredRepository[A]) Load(ctx context.Context, id AggregateID) (A, error) {
	a, found, err := r.LoadOrNil(ctx, id)
	if err == nil && !found {
		err = AggregateNotFound(r.aggregateType, id.String())
	}
	return a, err
}

// LoadOrNil returns the aggregate and true, or the zero A and false.
func (r *StateStoredRepository[A]) LoadOrNil(ctx context.Context, id AggregateID) (A, bool, error) {
	a, found, err := r.state.Load(ctx, id)
	if err != nil || !found {
		var zero A
		return zero, false, err
	}
	withLoadContext(ctx, a)
	return a, true, nil
}

// Save stores the state with SaveState, publishes the uncommitted events and
// marks them committed (§6.3). A conflict leaves the events uncommitted and
// unpublished. A publish failure fails the save only inside a unit of work
// (see [OnPublishError]).
func (r *StateStoredRepository[A]) Save(ctx context.Context, aggregate A) error {
	root := aggregate.Root()
	changes := root.UncommittedChanges()
	if len(changes) == 0 {
		return nil
	}
	before := root.CommittedVersion()
	if err := r.state.SaveState(ctx, aggregate); err != nil {
		return err
	}
	RecordSavedEvents(ctx, StreamForAggregate(aggregate.AggregateType(), aggregate.AggregateID()), before, changes)
	if err := r.opts.publishSaved(ctx, r.bus, aggregate, changes); err != nil {
		return err
	}
	root.MarkChangesAsCommitted()
	return nil
}

// Exists asks the user's repository, through [StateExister] if it has it,
// else by loading.
func (r *StateStoredRepository[A]) Exists(ctx context.Context, id AggregateID) (bool, error) {
	if e, ok := r.state.(StateExister); ok {
		return e.Exists(ctx, id)
	}
	_, found, err := r.state.Load(ctx, id)
	return found, err
}
