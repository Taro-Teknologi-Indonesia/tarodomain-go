package tarodomain

import "context"

// EventSourcedRepository stores an aggregate as its stream of events (§6.2),
// optionally starting loads from a snapshot. It is safe for concurrent use if
// its stores and bus are; the aggregates it returns are not.
type EventSourcedRepository[A Aggregate] struct {
	events  *EventStore
	bus     EventBus
	factory AggregateFactory[A]
	opts    repositoryOptions
}

var _ Repository[Aggregate] = (*EventSourcedRepository[Aggregate])(nil)

// NewEventSourcedRepository returns a repository that reads and appends
// through eventStore, publishes saved events on bus, and builds empty
// aggregates with factory.
func NewEventSourcedRepository[A Aggregate](eventStore *EventStore, bus EventBus, factory AggregateFactory[A], opts ...RepositoryOption) *EventSourcedRepository[A] {
	return &EventSourcedRepository[A]{events: eventStore, bus: bus, factory: factory, opts: newRepositoryOptions(opts)}
}

// Load returns the aggregate, or AGGREGATE_NOT_FOUND.
func (r *EventSourcedRepository[A]) Load(ctx context.Context, id AggregateID) (A, error) {
	a, found, err := r.load(ctx, id)
	if err != nil {
		var zero A
		return zero, err
	}
	if !found {
		var zero A
		return zero, AggregateNotFound(a.AggregateType(), id.String())
	}
	return a, nil
}

// LoadOrNil rebuilds the aggregate (§6.2): from the latest snapshot, if
// there is one, and then the events after it. A snapshot that can't be loaded
// or restored goes to the snapshot hook, and the load replays every event
// instead. With neither a snapshot nor events the aggregate isn't found.
func (r *EventSourcedRepository[A]) LoadOrNil(ctx context.Context, id AggregateID) (A, bool, error) {
	a, found, err := r.load(ctx, id)
	if err != nil || !found {
		var zero A
		return zero, false, err
	}
	return a, true, nil
}

// load is LoadOrNil, but it returns the empty aggregate when there is none,
// so Load can name its type.
func (r *EventSourcedRepository[A]) load(ctx context.Context, id AggregateID) (A, bool, error) {
	a := r.factory(id)
	streamID := StreamForAggregate(a.AggregateType(), id)

	var after int64
	if snap, ok := r.loadSnapshot(ctx, a, id); ok {
		if err := RestoreSnapshot(a, snap.Data, snap.SourceVersion); err != nil {
			r.opts.report(ctx, r.opts.onSnapshotError, repositoryFailure(CodeSnapshotLoadFailed,
				"cannot restore the snapshot of "+a.AggregateType(), a, err).
				WithContext("snapshotVersion", snap.SourceVersion))
			a = r.factory(id) // the failed restore may have left partial state
		} else {
			after = snap.SourceVersion
		}
	}

	events, err := r.events.LoadStream(ctx, streamID, after, 0)
	if err != nil {
		return a, false, err
	}
	if after == 0 && len(events) == 0 {
		return a, false, nil
	}
	if err := LoadFromHistory(a, events); err != nil {
		return a, false, err
	}
	withLoadContext(ctx, a)
	return a, true, nil
}

// loadSnapshot returns the latest snapshot, if snapshots are on and one can
// be read. A failure goes to the hook.
func (r *EventSourcedRepository[A]) loadSnapshot(ctx context.Context, a A, id AggregateID) (Snapshot, bool) {
	if r.opts.snapshots == nil {
		return Snapshot{}, false
	}
	snap, ok, err := r.opts.snapshots.LoadLatest(ctx, id, a.AggregateType())
	if err != nil {
		r.opts.report(ctx, r.opts.onSnapshotError, repositoryFailure(CodeSnapshotLoadFailed,
			"cannot load the snapshot of "+a.AggregateType(), a, err))
		return Snapshot{}, false
	}
	return snap, ok
}

// Save follows §6.2: it appends the uncommitted events at the aggregate's
// committed version, publishes them, marks them committed, and then, if the
// save crossed a multiple of the snapshot interval, saves a snapshot. A
// conflicting append is OPTIMISTIC_CONCURRENCY and leaves the events
// uncommitted. A publish failure fails the save only inside a unit of work
// (see [OnPublishError]); a snapshot failure never does.
func (r *EventSourcedRepository[A]) Save(ctx context.Context, aggregate A) error {
	root := aggregate.Root()
	changes := root.UncommittedChanges()
	if len(changes) == 0 {
		return nil
	}
	before := root.CommittedVersion()
	streamID := StreamForAggregate(aggregate.AggregateType(), aggregate.AggregateID())
	if _, err := r.events.AppendToStream(ctx, streamID, changes, before); err != nil {
		return err
	}
	RecordSavedEvents(ctx, streamID, before, changes)
	if err := r.opts.publishSaved(ctx, r.bus, aggregate, changes); err != nil {
		return err
	}
	root.MarkChangesAsCommitted()
	if every := r.opts.snapshotEvery; r.opts.snapshots != nil && every > 0 && root.Version()/every > before/every {
		r.saveSnapshot(ctx, aggregate)
	}
	return nil
}

// saveSnapshot stores the aggregate's state at its version. A failure goes to
// the hook.
func (r *EventSourcedRepository[A]) saveSnapshot(ctx context.Context, a A) {
	data, err := ToSnapshot(a)
	if err == nil {
		err = r.opts.snapshots.Save(ctx, SnapshotInput{
			SourceID:      a.AggregateID(),
			SourceVersion: a.Root().Version(),
			SourceType:    a.AggregateType(),
			Data:          data,
		})
	}
	if err != nil {
		r.opts.report(ctx, r.opts.onSnapshotError, repositoryFailure(CodeSnapshotSaveFailed,
			"cannot save the snapshot of "+a.AggregateType(), a, err).
			WithContext("snapshotVersion", a.Root().Version()))
	}
}

// Exists reports whether the aggregate's stream has any event.
func (r *EventSourcedRepository[A]) Exists(ctx context.Context, id AggregateID) (bool, error) {
	return r.events.StreamExists(ctx, StreamForAggregate(r.factory(id).AggregateType(), id))
}
