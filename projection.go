package tarodomain

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"sort"
)

// Projection builds a read model from events (§12.1). It owns its storage:
// the framework never touches the read model. Wrap it in a ProjectionHandler
// (or the handlers of NewShardProjection) to subscribe it to a bus.
//
// In strong mode the handler runs inside the command's unit of work, so a
// projection whose writes go through that unit commits or rolls back with the
// command.
type Projection interface {
	// Name is the projection's unique name. Its processed-event marks are
	// stored under it.
	Name() string
	// Routes registers a handler per event with On.
	Routes(r *ProjectionRoutes)
}

// ProjectionInstancer is a Projection that stores its processed-event marks
// per instance (§12.1 getInstanceId). Without it the instance is the name.
type ProjectionInstancer interface {
	InstanceID(event DomainEvent) string
}

// ProjectionRebuildStarter is a Projection that prepares for a rebuild
// (§12.1, §20), for example by dropping its tables.
type ProjectionRebuildStarter interface {
	OnRebuildStart(ctx context.Context) error
}

// ProjectionRebuildCompleter is a Projection that finishes a rebuild, for
// example by creating its indexes.
type ProjectionRebuildCompleter interface {
	OnRebuildComplete(ctx context.Context) error
}

// ProjectionEventHandler handles one event for a projection.
type ProjectionEventHandler[E Event] func(ctx context.Context, event Recorded[E]) error

// ProjectionRoutes is a projection's route table: one handler per event name
// (§12.2). Fill it with On.
type ProjectionRoutes struct {
	routes map[string]func(context.Context, DomainEvent) error
	err    *Error
}

// On routes the events named like E to handler. A second route for the same
// event, a pointer or interface E, or a nil handler is INVALID_CONFIGURATION,
// reported by NewProjectionHandler.
func On[E Event](r *ProjectionRoutes, handler ProjectionEventHandler[E]) {
	if r.err != nil {
		return
	}
	t := reflect.TypeFor[E]()
	if t.Kind() == reflect.Pointer || t.Kind() == reflect.Interface {
		r.err = NewError(CodeInvalidConfiguration,
			fmt.Sprintf("projection route for %s: the event type must be a non-pointer struct value", t)).
			WithContext("type", t.String())
		return
	}
	var zero E
	name := zero.EventName()
	if name == "" {
		r.err = NewError(CodeInvalidConfiguration, fmt.Sprintf("projection route for %s: the event has no name", t)).
			WithContext("type", t.String())
		return
	}
	if handler == nil {
		r.err = NewError(CodeInvalidConfiguration, "projection route for "+name+": the handler is nil").
			WithContext("eventType", name)
		return
	}
	if _, dup := r.routes[name]; dup {
		r.err = NewError(CodeInvalidConfiguration, "a projection has two routes for "+name).
			WithContext("eventType", name)
		return
	}
	if r.routes == nil {
		r.routes = map[string]func(context.Context, DomainEvent) error{}
	}
	r.routes[name] = func(ctx context.Context, d DomainEvent) error {
		rec, ok := EventAs[E](d)
		if !ok {
			return NewError(CodeInvalidConfiguration,
				fmt.Sprintf("event %s has payload type %T, but the projection routes it as %s", name, d.Payload(), t)).
				WithContext("eventType", name).WithContext("eventId", d.Envelope().ID.String())
		}
		return handler(ctx, rec)
	}
}

// UnhandledEventHook is told about an event the projection has no route for.
// The event is marked processed all the same.
type UnhandledEventHook func(ctx context.Context, projection string, event DomainEvent)

// ProjectionOption configures a ProjectionHandler.
type ProjectionOption func(*projectionOptions)

type projectionOptions struct {
	onUnhandled UnhandledEventHook
}

// OnUnhandled replaces the hook for events without a route, which by default
// logs them at debug level with slog. A nil hook ignores them.
func OnUnhandled(hook UnhandledEventHook) ProjectionOption {
	return func(o *projectionOptions) { o.onUnhandled = hook }
}

func newProjectionOptions(opts []ProjectionOption) projectionOptions {
	o := projectionOptions{
		onUnhandled: func(ctx context.Context, projection string, event DomainEvent) {
			slog.DebugContext(ctx, "projection has no route for the event; marked as processed",
				slog.String("projection", projection), slog.String("eventType", event.Name()),
				slog.String("eventId", event.Envelope().ID.String()))
		},
	}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// ProjectionHandler is the EventHandler of a projection (§12.1). For each
// event it skips one already marked for its instance, runs the route, and
// marks the event. An event without a route is marked too, so it is never
// retried; a failed one isn't, so it runs again on redelivery.
type ProjectionHandler struct {
	projection Projection
	name       string // the handler's name on the bus
	markName   string // the handler name of its marks
	instance   func(DomainEvent) string
	accepts    func(DomainEvent) bool
	routes     map[string]func(context.Context, DomainEvent) error
	processed  ProcessedEventStore
	opts       projectionOptions
}

var _ EventHandler = (*ProjectionHandler)(nil)

// NewProjectionHandler wraps the projection, marking processed events in
// processed. A projection without a name, a nil store, or an invalid route
// table is INVALID_CONFIGURATION.
func NewProjectionHandler(p Projection, processed ProcessedEventStore, opts ...ProjectionOption) (*ProjectionHandler, error) {
	h, err := newProjectionHandler(p, processed, opts)
	if err != nil {
		return nil, err
	}
	if in, ok := p.(ProjectionInstancer); ok {
		h.instance = in.InstanceID
	}
	return h, nil
}

func newProjectionHandler(p Projection, processed ProcessedEventStore, opts []ProjectionOption) (*ProjectionHandler, error) {
	if p == nil {
		return nil, NewError(CodeInvalidConfiguration, "projection is nil")
	}
	name := p.Name()
	if name == "" {
		return nil, NewError(CodeInvalidConfiguration, fmt.Sprintf("projection %T has no name", p))
	}
	if processed == nil {
		return nil, NewError(CodeInvalidConfiguration, "projection "+name+" has no processed-event store").
			WithContext("projection", name)
	}
	var r ProjectionRoutes
	p.Routes(&r)
	if r.err != nil {
		return nil, r.err.WithContext("projection", name)
	}
	return &ProjectionHandler{
		projection: p,
		name:       name,
		markName:   name,
		instance:   func(DomainEvent) string { return name },
		accepts:    func(DomainEvent) bool { return true },
		routes:     r.routes,
		processed:  processed,
		opts:       newProjectionOptions(opts),
	}, nil
}

// Name returns the handler's name: the projection's, or its shard's.
func (h *ProjectionHandler) Name() string { return h.name }

// Projection returns the wrapped projection.
func (h *ProjectionHandler) Projection() Projection { return h.projection }

// HandledEvents returns the names of the events the projection has routes
// for, in alphabetical order.
func (h *ProjectionHandler) HandledEvents() []string {
	names := make([]string, 0, len(h.routes))
	for n := range h.routes {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// Handle processes the event once per projection instance.
func (h *ProjectionHandler) Handle(ctx context.Context, event DomainEvent) error {
	if !h.accepts(event) {
		return nil
	}
	instance := h.instance(event)
	eventID := event.Envelope().ID
	done, err := h.processed.Exists(ctx, h.markName, instance, eventID)
	if err != nil {
		return err
	}
	if done {
		return nil
	}
	if route, ok := h.routes[event.Name()]; ok {
		if err := route(ctx, event); err != nil {
			return err
		}
	} else if h.opts.onUnhandled != nil {
		h.opts.onUnhandled(ctx, h.markName, event)
	}
	return h.processed.MarkProcessed(ctx, h.markName, instance, eventID)
}
