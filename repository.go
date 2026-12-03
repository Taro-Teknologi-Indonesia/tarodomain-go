package tarodomain

import (
	"context"
	"log/slog"
	"sync"
)

// Repository loads and saves one type of aggregate (§6.1). The framework
// gives two: [EventSourcedRepository] and [StateStoredRepository].
//
// Load and LoadOrNil give the aggregate the execution context in ctx, if
// any, so the events it raises trace back to the work that loaded it.
type Repository[A Aggregate] interface {
	// Load returns the aggregate, or AGGREGATE_NOT_FOUND.
	Load(ctx context.Context, id AggregateID) (A, error)
	// LoadOrNil returns the aggregate and true, or the zero A and false if
	// there is none.
	LoadOrNil(ctx context.Context, id AggregateID) (A, bool, error)
	// Save stores the aggregate's uncommitted events, publishes them and
	// marks them committed. With nothing to save it does nothing. A save
	// that fails leaves the events uncommitted.
	Save(ctx context.Context, aggregate A) error
	// Exists reports whether the aggregate is stored.
	Exists(ctx context.Context, id AggregateID) (bool, error)
}

// AggregateFactory returns an empty aggregate with the ID, ready for its
// history or state.
type AggregateFactory[A Aggregate] func(id AggregateID) A

// RepositoryErrorHook receives a failure that a repository survives: a
// snapshot that can't be loaded or saved, or events that were stored but not
// published outside a unit of work. err is an *Error with the aggregate's
// type and ID in its context, and the original failure as its cause.
type RepositoryErrorHook func(ctx context.Context, err error)

// RepositoryOption configures a repository.
type RepositoryOption func(*repositoryOptions)

type repositoryOptions struct {
	snapshots       SnapshotStoreAdapter
	snapshotEvery   int64
	onSnapshotError RepositoryErrorHook
	onPublishError  RepositoryErrorHook
}

func newRepositoryOptions(opts []RepositoryOption) repositoryOptions {
	o := repositoryOptions{
		onSnapshotError: logRepositoryError("snapshot failed; the repository went on without it"),
		onPublishError:  logRepositoryError("events stored but not published; catch-up will deliver them"),
	}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// WithSnapshots makes an event-sourced repository load from the latest
// snapshot in store, and save a snapshot when a save crosses a multiple of
// every. An every of 0 or less keeps the loads but saves no snapshot. A
// state-stored repository ignores it.
func WithSnapshots(store SnapshotStoreAdapter, every int) RepositoryOption {
	return func(o *repositoryOptions) {
		o.snapshots = store
		o.snapshotEvery = int64(every)
	}
}

// OnSnapshotError replaces the hook for snapshot failures, which by default
// logs a warning with slog. A nil hook ignores them.
func OnSnapshotError(hook RepositoryErrorHook) RepositoryOption {
	return func(o *repositoryOptions) { o.onSnapshotError = hook }
}

// OnPublishError replaces the hook for a publish that fails outside a unit of
// work, which by default logs a warning with slog. A nil hook ignores it.
// Inside a unit of work the failure fails the save instead.
func OnPublishError(hook RepositoryErrorHook) RepositoryOption {
	return func(o *repositoryOptions) { o.onPublishError = hook }
}

func logRepositoryError(message string) RepositoryErrorHook {
	return func(ctx context.Context, err error) {
		slog.WarnContext(ctx, message, slog.Any("error", err))
	}
}

func (o repositoryOptions) report(ctx context.Context, hook RepositoryErrorHook, err error) {
	if hook != nil {
		hook(ctx, err)
	}
}

// repositoryFailure wraps a failure the repository survives for its hook.
func repositoryFailure(code ErrorCode, message string, a Aggregate, cause error) *Error {
	return NewInfrastructureError(string(code), message).
		WithContext("aggregateType", a.AggregateType()).
		WithContext("aggregateId", a.AggregateID().String()).
		WithCause(cause)
}

// publishSaved publishes the events a save has just stored. Inside a unit of
// work a failure fails the save, so the rollback undoes the store. Outside
// one the events are already durable: the failure goes to the hook, and
// catch-up delivers them (design table).
func (o repositoryOptions) publishSaved(ctx context.Context, bus EventBus, a Aggregate, events []DomainEvent) error {
	err := bus.PublishAll(ctx, events)
	if err == nil {
		return nil
	}
	if _, inUnit := ActiveUnit(ctx); inUnit {
		return err
	}
	o.report(ctx, o.onPublishError, repositoryFailure(CodeEventPublishFailed,
		"events of "+a.AggregateType()+" were stored but not published on "+bus.Name(), a, err).
		WithContext("bus", bus.Name()))
	return nil
}

// withLoadContext gives a loaded aggregate the execution context in ctx.
func withLoadContext(ctx context.Context, a Aggregate) {
	if ec, ok := ExecutionContextFrom(ctx); ok {
		a.Root().SetExecutionContext(ec)
	}
}

type savedEventsKey struct{}

// savedEvents collects the events a command's saves append, for its
// dispatch result (§4.2).
type savedEvents struct {
	mu   sync.Mutex
	refs []EventRef
}

// withSavedEvents returns a ctx whose saves report to a fresh recorder. A
// nested command gets its own, so its events are not counted as the outer
// command's.
func withSavedEvents(ctx context.Context) (context.Context, *savedEvents) {
	rec := &savedEvents{}
	return context.WithValue(ctx, savedEventsKey{}, rec), rec
}

func (r *savedEvents) list() []EventRef {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]EventRef{}, r.refs...)
}

// RecordSavedEvents tells the command pipeline running in ctx, if any, that
// events were appended to streamID after version before, so that the
// command's dispatch result names them (§4.2). The framework's repositories
// call it after each successful append; a hand-written [Repository] should
// do the same.
func RecordSavedEvents(ctx context.Context, streamID string, before int64, events []DomainEvent) {
	rec, ok := ctx.Value(savedEventsKey{}).(*savedEvents)
	if !ok || len(events) == 0 {
		return
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for i, e := range events {
		rec.refs = append(rec.refs, NewEventRef(streamID, before+int64(i)+1, e))
	}
}
