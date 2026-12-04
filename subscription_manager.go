package tarodomain

import (
	"context"
	"fmt"
	"sort"
	"sync"
)

// SubscriptionManager keeps the catch-up cursors (§18.2): the subscriptions
// registered in this process, and their rows in the event store. A cursor
// only moves forward, by append position (§18.1, P4).
//
// A SubscriptionManager is safe for concurrent use if its adapter is.
type SubscriptionManager struct {
	events EventStoreAdapter

	mu         sync.Mutex
	registered map[string]string // name → stream ID
}

// NewSubscriptionManager manages the subscriptions stored by events.
func NewSubscriptionManager(events EventStoreAdapter) *SubscriptionManager {
	return &SubscriptionManager{events: events, registered: map[string]string{}}
}

// Adapter returns the event store adapter the cursors are stored in.
func (m *SubscriptionManager) Adapter() EventStoreAdapter { return m.events }

// Register tracks the subscription name on streamID: StreamAll (or ""), a
// category, or an aggregate stream. It writes nothing; see
// EnsureAllSubscriptions. Registering a name again on the same stream does
// nothing. An empty name, or a name already registered on another stream, is
// INVALID_CONFIGURATION.
func (m *SubscriptionManager) Register(name, streamID string) error {
	if name == "" {
		return NewError(CodeInvalidConfiguration, "a subscription needs a name")
	}
	if streamID == "" {
		streamID = StreamAll
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if have, ok := m.registered[name]; ok && have != streamID {
		return subscriptionStreamConflict(name, have, streamID)
	}
	m.registered[name] = streamID
	return nil
}

func subscriptionStreamConflict(name, have, want string) *Error {
	return NewError(CodeInvalidConfiguration,
		fmt.Sprintf("subscription %q follows %s, not %s", name, have, want)).
		WithContext("subscription", name).
		WithContext("streamId", have).
		WithContext("requestedStreamId", want)
}

// Registered returns the registered names in name order.
func (m *SubscriptionManager) Registered() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	names := make([]string, 0, len(m.registered))
	for name := range m.registered {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// StreamOf returns the stream the name is registered on, and false if it
// isn't registered.
func (m *SubscriptionManager) StreamOf(name string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.registered[name]
	return s, ok
}

// EnsureAllSubscriptions creates every registered subscription the store
// doesn't have yet, at the start of its stream, and returns the names it
// created in name order. A stored subscription that follows another stream
// than the one registered is INVALID_CONFIGURATION.
func (m *SubscriptionManager) EnsureAllSubscriptions(ctx context.Context) ([]string, error) {
	var created []string
	for _, name := range m.Registered() {
		_, isNew, err := m.ensure(ctx, name)
		if err != nil {
			return created, err
		}
		if isNew {
			created = append(created, name)
		}
	}
	return created, nil
}

// ensure returns the registered subscription's row, creating it if it is
// missing, and whether it was created. An unregistered name is
// INVALID_CONFIGURATION.
func (m *SubscriptionManager) ensure(ctx context.Context, name string) (Subscription, bool, error) {
	stream, ok := m.StreamOf(name)
	if !ok {
		return Subscription{}, false, NewError(CodeInvalidConfiguration,
			fmt.Sprintf("subscription %q is not registered", name)).WithContext("subscription", name)
	}
	sub, found, err := m.events.GetSubscription(ctx, name)
	if err != nil {
		return Subscription{}, false, err
	}
	if !found {
		sub, err = m.events.Subscribe(ctx, name, stream)
		if err != nil {
			return Subscription{}, false, err
		}
	}
	if sub.StreamID != stream {
		return Subscription{}, false, subscriptionStreamConflict(name, sub.StreamID, stream)
	}
	return sub, !found, nil
}

// Get returns the stored subscription, and false if there is none.
func (m *SubscriptionManager) Get(ctx context.Context, name string) (Subscription, bool, error) {
	return m.events.GetSubscription(ctx, name)
}

// List returns every stored subscription, registered or not, in name order.
func (m *SubscriptionManager) List(ctx context.Context) ([]Subscription, error) {
	return m.events.ListSubscriptions(ctx)
}

// Advance moves the cursor to lastSeen. It is idempotent and never moves the
// cursor back by position, so acknowledging an older event does nothing. A
// subscription that isn't stored is EVENT_STORE_ERROR.
func (m *SubscriptionManager) Advance(ctx context.Context, name string, lastSeen UUID) error {
	return m.events.AckSubscription(ctx, name, lastSeen)
}

// Delete removes the stored subscription; it stays registered.
func (m *SubscriptionManager) Delete(ctx context.Context, name string) error {
	return m.events.DeleteSubscription(ctx, name)
}

// IsCaughtUp reports whether no event follows the subscription's cursor. A
// registered subscription that isn't stored yet reads from the start of its
// stream. A name neither registered nor stored is INVALID_CONFIGURATION.
func (m *SubscriptionManager) IsCaughtUp(ctx context.Context, name string) (bool, error) {
	stream, last, err := m.cursor(ctx, name)
	if err != nil {
		return false, err
	}
	next, err := loadAfter(ctx, m.events, stream, last, 1)
	if err != nil {
		return false, err
	}
	return len(next) == 0, nil
}

// AreAllCaughtUp reports whether every registered subscription is caught up.
func (m *SubscriptionManager) AreAllCaughtUp(ctx context.Context) (bool, error) {
	for _, name := range m.Registered() {
		ok, err := m.IsCaughtUp(ctx, name)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

// cursor returns the stream and last-seen event of a stored subscription,
// or of a registered one that isn't stored yet (the zero UUID).
func (m *SubscriptionManager) cursor(ctx context.Context, name string) (string, UUID, error) {
	sub, found, err := m.events.GetSubscription(ctx, name)
	if err != nil {
		return "", UUID{}, err
	}
	if found {
		return sub.StreamID, sub.LastSeen, nil
	}
	stream, ok := m.StreamOf(name)
	if !ok {
		return "", UUID{}, NewError(CodeInvalidConfiguration,
			fmt.Sprintf("subscription %q is neither registered nor stored", name)).WithContext("subscription", name)
	}
	return stream, UUID{}, nil
}

// SubscriptionLag is one subscription's line of a LagReport.
type SubscriptionLag struct {
	// Name and StreamID identify the subscription.
	Name     string
	StreamID string
	// Stored is false for a registered subscription not yet in the store.
	Stored bool
	// LastSeen is the cursor, the zero UUID before the first event.
	LastSeen UUID
	// Behind counts the events after the cursor, up to the report's limit.
	Behind int
	// AtLeast is true when Behind stopped at the limit: there are more.
	AtLeast bool
	// FailedEventID and FailedAttempts are the subscription's failure record.
	FailedEventID  UUID
	FailedAttempts int
}

// CaughtUp reports whether no event follows the cursor.
func (l SubscriptionLag) CaughtUp() bool { return l.Behind == 0 }

// LagReport is how far each subscription is behind its stream (§18.2).
type LagReport struct {
	// Subscriptions has one line per registered or stored subscription, in
	// name order.
	Subscriptions []SubscriptionLag
}

// CaughtUp reports whether every subscription is caught up.
func (r LagReport) CaughtUp() bool {
	for _, s := range r.Subscriptions {
		if !s.CaughtUp() {
			return false
		}
	}
	return true
}

// GetLagReport counts, for every registered or stored subscription, the
// events after its cursor. It counts at most countLimit per subscription and
// sets AtLeast when there are more; a countLimit of 0 or less counts them all.
func (m *SubscriptionManager) GetLagReport(ctx context.Context, countLimit int) (LagReport, error) {
	stored, err := m.events.ListSubscriptions(ctx)
	if err != nil {
		return LagReport{}, err
	}
	lines := map[string]SubscriptionLag{}
	for _, s := range stored {
		lines[s.Name] = SubscriptionLag{
			Name: s.Name, StreamID: s.StreamID, Stored: true, LastSeen: s.LastSeen,
			FailedEventID: s.FailedEventID, FailedAttempts: s.FailedAttempts,
		}
	}
	for _, name := range m.Registered() {
		if _, ok := lines[name]; !ok {
			stream, _ := m.StreamOf(name)
			lines[name] = SubscriptionLag{Name: name, StreamID: stream}
		}
	}
	read := 0
	if countLimit > 0 {
		read = countLimit + 1
	}
	report := LagReport{Subscriptions: make([]SubscriptionLag, 0, len(lines))}
	for _, line := range lines {
		after, err := loadAfter(ctx, m.events, line.StreamID, line.LastSeen, read)
		if err != nil {
			return LagReport{}, err
		}
		line.Behind = len(after)
		if countLimit > 0 && line.Behind > countLimit {
			line.Behind, line.AtLeast = countLimit, true
		}
		report.Subscriptions = append(report.Subscriptions, line)
	}
	sort.Slice(report.Subscriptions, func(i, j int) bool {
		return report.Subscriptions[i].Name < report.Subscriptions[j].Name
	})
	return report, nil
}

// Reset deletes the stored subscription and creates it again at the start of
// its stream, for a rebuild (§20). The stream is the registered one, or the
// stored one for a name that isn't registered; a name that is neither is
// INVALID_CONFIGURATION.
func (m *SubscriptionManager) Reset(ctx context.Context, name string) error {
	stream, _, err := m.cursor(ctx, name)
	if err != nil {
		return err
	}
	if registered, ok := m.StreamOf(name); ok {
		stream = registered
	}
	if err := m.events.DeleteSubscription(ctx, name); err != nil {
		return err
	}
	_, err = m.events.Subscribe(ctx, name, stream)
	return err
}

// ResetAll resets every registered subscription.
func (m *SubscriptionManager) ResetAll(ctx context.Context) error {
	for _, name := range m.Registered() {
		if err := m.Reset(ctx, name); err != nil {
			return err
		}
	}
	return nil
}

// loadAfter reads up to maxCount raw events of streamID after the event
// after, in append order.
func loadAfter(ctx context.Context, events EventStoreAdapter, streamID string, after UUID, maxCount int) ([]SerializedEvent, error) {
	if streamID == StreamAll || streamID == "" {
		return events.LoadAll(ctx, after, maxCount)
	}
	return events.LoadStreamAfterEvent(ctx, streamID, after, maxCount)
}
