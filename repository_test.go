package tarodomain_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
	"github.com/Taro-Teknologi-Indonesia/tarodomain-go/local"
)

// bankAccount is event-sourced in some tests and state-stored in others.
type bankAccount struct {
	tarodomain.AggregateRoot
	id      tarodomain.AggregateID
	balance int64
	closed  bool
	applied int // events applied since the aggregate was made
}

func newBankAccount(id tarodomain.AggregateID) *bankAccount { return &bankAccount{id: id} }

func (a *bankAccount) AggregateType() string               { return "BankAccount" }
func (a *bankAccount) AggregateID() tarodomain.AggregateID { return a.id }
func (a *bankAccount) Apply(e tarodomain.Event) error {
	switch e := e.(type) {
	case fundsDeposited:
		a.balance += e.Amount
	case accountClosed:
		a.closed = true
	default:
		return tarodomain.MissingEventHandler(e)
	}
	a.applied++
	return nil
}

type bankAccountState struct {
	Balance int64 `json:"balance"`
	Closed  bool  `json:"closed"`
}

func (a *bankAccount) SnapshotState() (any, error) {
	return bankAccountState{Balance: a.balance, Closed: a.closed}, nil
}

func (a *bankAccount) RestoreSnapshotState(raw json.RawMessage) error {
	var s bankAccountState
	if err := json.Unmarshal(raw, &s); err != nil {
		return err
	}
	a.balance, a.closed = s.Balance, s.Closed
	return nil
}

// recordingBus records what it publishes, or fails with err.
type recordingBus struct {
	mu        sync.Mutex
	err       error
	published []tarodomain.DomainEvent
}

func (b *recordingBus) Name() string { return "recording" }

func (b *recordingBus) PublishAll(_ context.Context, events []tarodomain.DomainEvent) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return b.err
	}
	b.published = append(b.published, events...)
	return nil
}

func (b *recordingBus) ids() []tarodomain.UUID {
	b.mu.Lock()
	defer b.mu.Unlock()
	return ids(b.published)
}

// hookRecorder collects what a repository hook receives.
type hookRecorder struct {
	mu   sync.Mutex
	errs []error
}

func (h *hookRecorder) hook(_ context.Context, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.errs = append(h.errs, err)
}

func (h *hookRecorder) codes() []tarodomain.ErrorCode {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []tarodomain.ErrorCode
	for _, err := range h.errs {
		code, _ := tarodomain.CodeOf(err)
		out = append(out, code)
	}
	return out
}

type repoFixture struct {
	provider  *local.Provider
	store     *tarodomain.EventStore
	snapshots tarodomain.SnapshotStoreAdapter
	bus       *recordingBus
}

func newRepoFixture(t *testing.T) repoFixture {
	t.Helper()
	p := local.NewProvider()
	adapter, err := p.CreateEventStoreAdapter()
	must(t, err)
	snapshots, err := p.CreateSnapshotStoreAdapter()
	must(t, err)
	return repoFixture{
		provider:  p,
		store:     tarodomain.NewEventStore(adapter, currentRegistry(t)),
		snapshots: snapshots,
		bus:       &recordingBus{},
	}
}

func (f repoFixture) repo(opts ...tarodomain.RepositoryOption) *tarodomain.EventSourcedRepository[*bankAccount] {
	return tarodomain.NewEventSourcedRepository(f.store, f.bus, newBankAccount, opts...)
}

// deposit raises one fundsDeposited per amount.
func deposit(t *testing.T, ctx context.Context, a *bankAccount, amounts ...int64) {
	t.Helper()
	for _, amount := range amounts {
		must(t, tarodomain.Raise(ctx, a, fundsDeposited{Amount: amount, Currency: "IDR"}))
	}
}

func TestEventSourcedRepositoryNotFound(t *testing.T) {
	ctx := context.Background()
	repo := newRepoFixture(t).repo()
	id := tarodomain.NewAggregateID()

	_, err := repo.Load(ctx, id)
	if !hasCode(err, tarodomain.CodeAggregateNotFound) || contextOf(err, "aggregateType") != "BankAccount" ||
		contextOf(err, "aggregateId") != id.String() {
		t.Errorf("Load: %v", err)
	}
	a, found, err := repo.LoadOrNil(ctx, id)
	if err != nil || found || a != nil {
		t.Errorf("LoadOrNil: %v %v %v", a, found, err)
	}
	exists, err := repo.Exists(ctx, id)
	if err != nil || exists {
		t.Errorf("Exists: %v %v", exists, err)
	}
	// Saving nothing stores nothing.
	must(t, repo.Save(ctx, newBankAccount(id)))
	if exists, _ := repo.Exists(ctx, id); exists {
		t.Error("an empty save stored a stream")
	}
}

func TestEventSourcedRepositoryRoundTrip(t *testing.T) {
	ctx := context.Background()
	f := newRepoFixture(t)
	repo := f.repo()
	id := tarodomain.NewAggregateID()

	a := newBankAccount(id)
	deposit(t, ctx, a, 100, 50)
	must(t, repo.Save(ctx, a))
	if a.HasUncommittedChanges() || a.CommittedVersion() != 2 {
		t.Fatalf("after save: version %d, uncommitted %v", a.CommittedVersion(), a.HasUncommittedChanges())
	}

	stored, err := f.store.LoadStream(ctx, tarodomain.StreamForAggregate("BankAccount", id), 0, 0)
	must(t, err)
	if !slices.Equal(f.bus.ids(), ids(stored)) || len(stored) != 2 {
		t.Errorf("published %v, stored %v", f.bus.ids(), ids(stored))
	}

	// A load inside an execution context hands it to the aggregate.
	ec := tarodomain.NewExecutionContext(tarodomain.NewUUIDv7())
	ec.CausationID = tarodomain.NewUUIDv7()
	loaded, err := repo.Load(tarodomain.WithExecutionContext(ctx, ec), id)
	must(t, err)
	if loaded.balance != 150 || loaded.Version() != 2 || loaded.applied != 2 {
		t.Errorf("loaded balance %d, version %d", loaded.balance, loaded.Version())
	}
	must(t, tarodomain.Raise(ctx, loaded, accountClosed{Reason: "moved"}))
	env := loaded.UncommittedChanges()[0].Envelope()
	if env.CorrelationID != ec.CorrelationID || env.CausationID != ec.CausationID {
		t.Errorf("raised after load: correlation %v causation %v, want %v %v",
			env.CorrelationID, env.CausationID, ec.CorrelationID, ec.CausationID)
	}
	must(t, repo.Save(ctx, loaded))
	if exists, err := repo.Exists(ctx, id); err != nil || !exists {
		t.Errorf("Exists: %v %v", exists, err)
	}
	again, err := repo.Load(ctx, id)
	must(t, err)
	if !again.closed || again.Version() != 3 {
		t.Errorf("reloaded: closed %v, version %d", again.closed, again.Version())
	}
}

func TestEventSourcedRepositorySnapshotsWhenCrossingAMultiple(t *testing.T) {
	ctx := context.Background()
	f := newRepoFixture(t)
	hooks := &hookRecorder{}
	repo := f.repo(tarodomain.WithSnapshots(f.snapshots, 3), tarodomain.OnSnapshotError(hooks.hook))
	id := tarodomain.NewAggregateID()
	a := newBankAccount(id)

	versions := func() []int64 {
		list, err := f.snapshots.List(ctx, id, "BankAccount", tarodomain.SnapshotListOptions{})
		must(t, err)
		var out []int64
		for _, s := range list {
			out = append(out, s.SourceVersion)
		}
		slices.Sort(out)
		return out
	}

	steps := []struct {
		amounts []int64
		want    []int64
	}{
		{[]int64{1, 1}, nil},                     // 0 → 2: no multiple of 3
		{[]int64{1, 1}, []int64{4}},              // 2 → 4: crosses 3 without landing on it
		{[]int64{1, 1}, []int64{4, 6}},           // 4 → 6: lands on 6
		{[]int64{1}, []int64{4, 6}},              // 6 → 7: none
		{[]int64{1, 1, 1, 1}, []int64{4, 6, 11}}, // 7 → 11: crosses 9
	}
	for i, s := range steps {
		deposit(t, ctx, a, s.amounts...)
		must(t, repo.Save(ctx, a))
		if got := versions(); !slices.Equal(got, s.want) {
			t.Errorf("save %d (to version %d): snapshots at %v, want %v", i+1, a.Version(), got, s.want)
		}
	}
	snap, ok, err := f.snapshots.LoadAtVersion(ctx, id, "BankAccount", 4)
	must(t, err)
	if !ok || string(snap.Data) != `{"balance":4,"closed":false}` || snap.SourceType != "BankAccount" {
		t.Errorf("snapshot at 4: %v %+v", ok, snap)
	}
	if len(hooks.errs) != 0 {
		t.Errorf("snapshot hook called: %v", hooks.errs)
	}
}

func TestEventSourcedRepositoryReplaysOnlyTheTail(t *testing.T) {
	ctx := context.Background()
	f := newRepoFixture(t)
	id := tarodomain.NewAggregateID()
	a := newBankAccount(id)
	deposit(t, ctx, a, 10, 20, 30, 40)
	must(t, f.repo().Save(ctx, a))

	// A doctored snapshot at version 3: a replay from the start would ignore it.
	must(t, f.snapshots.Save(ctx, tarodomain.SnapshotInput{
		SourceID: id, SourceVersion: 3, SourceType: "BankAccount",
		Data: json.RawMessage(`{"balance":1000000,"closed":false}`),
	}))
	loaded, err := f.repo(tarodomain.WithSnapshots(f.snapshots, 0)).Load(ctx, id)
	must(t, err)
	if loaded.balance != 1000040 || loaded.Version() != 4 || loaded.applied != 1 {
		t.Errorf("balance %d, version %d, applied %d", loaded.balance, loaded.Version(), loaded.applied)
	}

	// A snapshot alone, with its events gone, still loads.
	only := tarodomain.NewAggregateID()
	must(t, f.snapshots.Save(ctx, tarodomain.SnapshotInput{
		SourceID: only, SourceVersion: 2, SourceType: "BankAccount", Data: json.RawMessage(`{"balance":7}`),
	}))
	loaded, err = f.repo(tarodomain.WithSnapshots(f.snapshots, 0)).Load(ctx, only)
	must(t, err)
	if loaded.balance != 7 || loaded.Version() != 2 {
		t.Errorf("snapshot only: balance %d, version %d", loaded.balance, loaded.Version())
	}
}

// failingSnapshots fails every load and save.
type failingSnapshots struct {
	tarodomain.SnapshotStoreAdapter
}

func (failingSnapshots) LoadLatest(context.Context, tarodomain.AggregateID, string) (tarodomain.Snapshot, bool, error) {
	return tarodomain.Snapshot{}, false, errors.New("snapshot table gone")
}

func (failingSnapshots) Save(context.Context, tarodomain.SnapshotInput) error {
	return errors.New("snapshot table gone")
}

func TestEventSourcedRepositorySnapshotFailures(t *testing.T) {
	t.Run("repository.snapshot-failure-falls-back", func(t *testing.T) {
		ctx := context.Background()
		f := newRepoFixture(t)
		hooks := &hookRecorder{}
		repo := f.repo(tarodomain.WithSnapshots(failingSnapshots{f.snapshots}, 2), tarodomain.OnSnapshotError(hooks.hook))
		id := tarodomain.NewAggregateID()

		a := newBankAccount(id)
		deposit(t, ctx, a, 5, 6, 7)
		if err := repo.Save(ctx, a); err != nil {
			t.Fatalf("a failing snapshot save failed the save: %v", err)
		}
		if a.HasUncommittedChanges() || len(f.bus.ids()) != 3 {
			t.Error("the save stopped at the snapshot")
		}
		loaded, err := repo.Load(ctx, id)
		must(t, err)
		if loaded.balance != 18 || loaded.Version() != 3 || loaded.applied != 3 {
			t.Errorf("fallback replay: balance %d, version %d", loaded.balance, loaded.Version())
		}
		want := []tarodomain.ErrorCode{tarodomain.CodeSnapshotSaveFailed, tarodomain.CodeSnapshotLoadFailed}
		if got := hooks.codes(); !slices.Equal(got, want) {
			t.Errorf("hook got %v, want %v", got, want)
		}
		for _, err := range hooks.errs {
			if contextOf(err, "aggregateId") != id.String() || errors.Unwrap(err) == nil {
				t.Errorf("hook error lacks the aggregate or its cause: %v", err)
			}
		}
	})

	t.Run("restore failure falls back", func(t *testing.T) {
		ctx := context.Background()
		f := newRepoFixture(t)
		hooks := &hookRecorder{}
		id := tarodomain.NewAggregateID()
		a := newBankAccount(id)
		deposit(t, ctx, a, 5, 6)
		must(t, f.repo().Save(ctx, a))
		must(t, f.snapshots.Save(ctx, tarodomain.SnapshotInput{
			SourceID: id, SourceVersion: 1, SourceType: "BankAccount", Data: json.RawMessage(`"not an object"`),
		}))
		loaded, err := f.repo(tarodomain.WithSnapshots(f.snapshots, 0), tarodomain.OnSnapshotError(hooks.hook)).Load(ctx, id)
		must(t, err)
		if loaded.balance != 11 || loaded.Version() != 2 || loaded.applied != 2 {
			t.Errorf("balance %d, version %d", loaded.balance, loaded.Version())
		}
		if got := hooks.codes(); !slices.Equal(got, []tarodomain.ErrorCode{tarodomain.CodeSnapshotLoadFailed}) ||
			contextOf(hooks.errs[0], "snapshotVersion") != int64(1) {
			t.Errorf("hook got %v", hooks.errs)
		}
	})
}

func TestEventSourcedRepositoryConcurrentSaveConflicts(t *testing.T) {
	ctx := context.Background()
	f := newRepoFixture(t)
	repo := f.repo()
	id := tarodomain.NewAggregateID()
	a := newBankAccount(id)
	deposit(t, ctx, a, 1)
	must(t, repo.Save(ctx, a))

	first, err := repo.Load(ctx, id)
	must(t, err)
	second, err := repo.Load(ctx, id)
	must(t, err)
	deposit(t, ctx, first, 10)
	deposit(t, ctx, second, 20)
	must(t, repo.Save(ctx, first))
	published := len(f.bus.ids())

	err = repo.Save(ctx, second)
	if !hasCode(err, tarodomain.CodeOptimisticConcurrency) {
		t.Fatalf("second save: %v", err)
	}
	if !second.HasUncommittedChanges() || second.CommittedVersion() != 1 {
		t.Error("the conflicting save dropped its events")
	}
	if len(f.bus.ids()) != published {
		t.Error("the conflicting save published")
	}
}

func TestEventSourcedRepositoryPublishFailure(t *testing.T) {
	busDown := errors.New("queue down")

	t.Run("outside a unit of work it is reported", func(t *testing.T) {
		ctx := context.Background()
		f := newRepoFixture(t)
		f.bus.err = busDown
		hooks := &hookRecorder{}
		repo := f.repo(tarodomain.OnPublishError(hooks.hook))
		id := tarodomain.NewAggregateID()
		a := newBankAccount(id)
		deposit(t, ctx, a, 1, 2)

		if err := repo.Save(ctx, a); err != nil {
			t.Fatalf("save failed although the events are stored: %v", err)
		}
		if a.HasUncommittedChanges() {
			t.Error("stored events left uncommitted")
		}
		if v, _ := f.store.StreamVersion(ctx, tarodomain.StreamForAggregate("BankAccount", id)); v != 2 {
			t.Errorf("stream version %d", v)
		}
		if len(hooks.errs) != 1 || !errors.Is(hooks.errs[0], busDown) ||
			contextOf(hooks.errs[0], "bus") != "recording" || contextOf(hooks.errs[0], "aggregateId") != id.String() {
			t.Errorf("hook got %v", hooks.errs)
		}
	})

	t.Run("inside a unit of work it rolls back", func(t *testing.T) {
		ctx := context.Background()
		f := newRepoFixture(t)
		f.bus.err = busDown
		hooks := &hookRecorder{}
		repo := f.repo(tarodomain.OnPublishError(hooks.hook))
		id := tarodomain.NewAggregateID()
		a := newBankAccount(id)
		deposit(t, ctx, a, 1, 2)

		err := tarodomain.ExecuteInUnit(ctx, f.provider.CreateUnitOfWork(), func(ctx context.Context) error {
			return repo.Save(ctx, a)
		})
		if !errors.Is(err, busDown) {
			t.Fatalf("unit: %v", err)
		}
		if exists, _ := repo.Exists(ctx, id); exists {
			t.Error("the rollback kept the append")
		}
		if !a.HasUncommittedChanges() || len(hooks.errs) != 0 {
			t.Errorf("uncommitted %v, hook %v", a.HasUncommittedChanges(), hooks.errs)
		}
	})
}

// accountTable is a user's StateRepository: one row per account.
type accountTable struct {
	mu   sync.Mutex
	rows map[tarodomain.AggregateID]accountRow
}

type accountRow struct {
	data    json.RawMessage
	version int64
}

func (t *accountTable) Load(_ context.Context, id tarodomain.AggregateID) (*bankAccount, bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	row, ok := t.rows[id]
	if !ok {
		return nil, false, nil
	}
	a := newBankAccount(id)
	if err := tarodomain.RestoreSnapshot(a, row.data, row.version); err != nil {
		return nil, false, err
	}
	return a, true, nil
}

func (t *accountTable) SaveState(_ context.Context, a *bankAccount) error {
	data, err := tarodomain.ToSnapshot(a)
	if err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	stream := tarodomain.StreamForAggregate(a.AggregateType(), a.id)
	if stored := t.rows[a.id].version; stored != a.CommittedVersion() {
		return tarodomain.OptimisticConcurrency(stream, a.CommittedVersion(), stored)
	}
	t.rows[a.id] = accountRow{data: data, version: a.Version()}
	return nil
}

// countingTable adds StateExister to accountTable and counts its calls.
type countingTable struct {
	*accountTable
	calls int
}

func (t *countingTable) Exists(_ context.Context, id tarodomain.AggregateID) (bool, error) {
	t.calls++
	_, ok := t.rows[id]
	return ok, nil
}

func TestStateStoredRepository(t *testing.T) {
	ctx := context.Background()
	table := &accountTable{rows: map[tarodomain.AggregateID]accountRow{}}
	bus := &recordingBus{}
	repo := tarodomain.NewStateStoredRepository[*bankAccount]("BankAccount", table, bus)
	id := tarodomain.NewAggregateID()

	_, err := repo.Load(ctx, id)
	if !hasCode(err, tarodomain.CodeAggregateNotFound) || contextOf(err, "aggregateType") != "BankAccount" {
		t.Errorf("Load of nothing: %v", err)
	}
	if exists, err := repo.Exists(ctx, id); err != nil || exists {
		t.Errorf("Exists of nothing: %v %v", exists, err)
	}

	a := newBankAccount(id)
	deposit(t, ctx, a, 30, 12)
	must(t, repo.Save(ctx, a))
	if a.HasUncommittedChanges() || len(bus.ids()) != 2 {
		t.Errorf("after save: uncommitted %v, published %d", a.HasUncommittedChanges(), len(bus.ids()))
	}

	ec := tarodomain.NewExecutionContext(tarodomain.NewUUIDv7())
	loaded, err := repo.Load(tarodomain.WithExecutionContext(ctx, ec), id)
	must(t, err)
	if loaded.balance != 42 || loaded.Version() != 2 {
		t.Errorf("loaded balance %d, version %d", loaded.balance, loaded.Version())
	}
	must(t, tarodomain.Raise(ctx, loaded, accountClosed{}))
	if got := loaded.UncommittedChanges()[0].Envelope().CorrelationID; got != ec.CorrelationID {
		t.Errorf("raised after load: correlation %v, want %v", got, ec.CorrelationID)
	}

	// A stale copy conflicts, stores nothing and publishes nothing.
	stale, err := repo.Load(ctx, id)
	must(t, err)
	must(t, repo.Save(ctx, loaded))
	deposit(t, ctx, stale, 1)
	published := len(bus.ids())
	if err := repo.Save(ctx, stale); !hasCode(err, tarodomain.CodeOptimisticConcurrency) {
		t.Fatalf("stale save: %v", err)
	}
	if !stale.HasUncommittedChanges() || len(bus.ids()) != published {
		t.Error("the conflicting save committed or published")
	}
	again, err := repo.Load(ctx, id)
	must(t, err)
	if !again.closed || again.balance != 42 || again.Version() != 3 {
		t.Errorf("after conflict: %+v version %d", again, again.Version())
	}

	// Exists goes through StateExister when the user's repository has it.
	counting := &countingTable{accountTable: table}
	withExists := tarodomain.NewStateStoredRepository[*bankAccount]("BankAccount", counting, bus)
	if exists, err := withExists.Exists(ctx, id); err != nil || !exists || counting.calls != 1 {
		t.Errorf("Exists through StateExister: %v %v, %d calls", exists, err, counting.calls)
	}
}

func TestStateStoredRepositoryPublishFailure(t *testing.T) {
	ctx := context.Background()
	busDown := errors.New("queue down")
	p := local.NewProvider()
	table := &accountTable{rows: map[tarodomain.AggregateID]accountRow{}}
	hooks := &hookRecorder{}
	repo := tarodomain.NewStateStoredRepository[*bankAccount]("BankAccount", table, &recordingBus{err: busDown},
		tarodomain.OnPublishError(hooks.hook))

	outside := newBankAccount(tarodomain.NewAggregateID())
	deposit(t, ctx, outside, 1)
	if err := repo.Save(ctx, outside); err != nil || outside.HasUncommittedChanges() {
		t.Errorf("outside a unit: %v", err)
	}
	if got := hooks.codes(); !slices.Equal(got, []tarodomain.ErrorCode{tarodomain.CodeEventPublishFailed}) {
		t.Errorf("hook got %v", got)
	}

	inside := newBankAccount(tarodomain.NewAggregateID())
	deposit(t, ctx, inside, 1)
	err := tarodomain.ExecuteInUnit(ctx, p.CreateUnitOfWork(), func(ctx context.Context) error {
		return repo.Save(ctx, inside)
	})
	if !errors.Is(err, busDown) || !inside.HasUncommittedChanges() || len(hooks.errs) != 1 {
		t.Errorf("inside a unit: %v", err)
	}
}
