# Implementation plan: TaroDomain for Go

Status: Phases 0–7 are done (Phase 0's follow-up is the first green CI run; Steps 1.1–4.10, 4.13–4.18, 5.1–5.3, 6.1–6.4, 7.1–7.5 and 8.1–8.4 are complete). Next, Step 8.5. Written 2026-11-17; revised 2026-12-03 to bring PostgreSQL, the worker, and AWS into scope. Every tool runs in a dev container on Kiri, none on the host (Step 0.3). Targets the [TaroDomain spec v2.1.1](../spec/README.md) at commit `57073db` (the `spec/` submodule; moved from v1.0 at `a9243e3` on 2026-12-03, and from v2.0.0 at `d7ecee8` through v2.1.0 at `f06f05d` on 2026-12-04). The [Rust port's](https://github.com/Taro-Teknologi-Indonesia/tarodomain-rust) [plan](https://github.com/Taro-Teknologi-Indonesia/tarodomain-rust/blob/main/docs/IMPLEMENTATION_PLAN.md) records the design problems this plan reuses; it in turn reuses the [Dart port's](https://github.com/Taro-Teknologi-Indonesia/tarodomain-dart).

## How to use this plan

- Follow the execution order below: 0, 4.9–4.18 (4.11 and 4.12 dropped), 5–10, A, B, C, 11, 12. Phases 0–4.8 are already complete; the step numbers and their file lists stay stable.
- Work one step at a time. Each step should create or edit **1–5 files, tests included**. If a step needs more files, split it here first, then write the code.
- Tick a step's boxes as each item lands, and update the status line above when a phase finishes.
- A test that needs the local provider goes in the external test package (`package tarodomain_test`), because `local` imports the core (see Risks: import cycles). Other unit tests may sit in `package tarodomain`.
- Every command in this plan runs inside the dev container. Use the Makefile (`make check`, `make test [RUN=…] [PKG=…]`, `make build`, `make vet`, `make fmt`, `make shell`, `make run CMD="…"`), which runs itself there from the host. Nothing is installed on the host (Decisions).
- If the code has to depart from the spec, add a row to [Go design decisions](#go-design-decisions) in the same step.

### Definition of done (every step)

- [ ] Only the files listed for the step were touched
- [ ] `gofmt -l .` prints nothing
- [ ] `go vet ./...`
- [ ] `staticcheck ./...`
- [ ] `go test -race ./...`
- [ ] `GOOS=js GOARCH=wasm go build ./...`, so everything that runs on Cloudflare Workers still builds for it (Step 0.4)
- [ ] The five commands above pass in every module of the repo: `make check` runs them, inside the dev container (from the host it runs itself there), in each directory that has a `go.mod`
- [ ] Every new exported identifier has a doc comment
- [ ] The root module's `go.mod` still has no `require` line
- [ ] The step's boxes are ticked here

## Goal

1. **`tarodomain`** (the root package): the spec's platform-agnostic parts (§2–23, §25, §28–29), on the standard library only. No database driver, HTTP framework or cloud SDK.
2. **`local`**: the spec's LocalProvider (§24), in memory, for tests and local development.
3. **`tarotest`**: the contract test suites every provider must pass.
4. **`tarohttp`**: a `net/http` handler over the core's HTTP API (§26). A Cloudflare Worker serves the same handler.
5. **`cloudflare`**: the spec's CloudflareProvider (§24.2–24.3) and CloudflareWorker (§26.1), for Go compiled to WebAssembly. D1 stores everything, Queues deliver events in eventual mode, and Cron Triggers run catch-up, saga timeouts and cleanup.
6. **`examples`**: the spec's BankAccount / TransferMoney example, as a library, a command-line scenario, an AWS server, and a Cloudflare Worker.
7. **`postgres` and `sqs`**: optional nested modules for the PostgreSQL provider and AWS SQS event transport. The server deployment uses ECS Fargate, RDS PostgreSQL, and SQS; it does not use the spec's DynamoDB or Lambda design.
8. **`worker`**: a core worker loop that runs sequencing, catch-up, timeouts, and cleanup under provider leases.

## Decisions

- **Every tool lives in a container; the host stays clean (decided 2026-11-17).** Go, staticcheck, make, Node.js and wrangler are installed in one dev image (`Dockerfile.dev`), never on the laptop. The host needs only a container engine with the `docker` CLI, git and an editor. The engine on the dev machine is [Kiri](https://runkiri.com) (the `kiri` Docker context); the repo files stay engine-neutral (a plain `compose.yaml` and the docker CLI), so any engine that speaks the Docker Engine API runs them. The Makefile runs a command, or an interactive shell, in the `dev` service with the repo mounted (`docker compose run`); there is no separate wrapper script (the `./dev` script was folded into the Makefile on 2026-12-04). No dev-container integration (decided 2026-11-17): the editor edits the repo folder on the host, which the container mounts, and every compile, test and lint runs through `make`. CI builds the same image and runs the same commands in it, so there is one definition of the toolchain.
- **The root module depends on the standard library only.** UUIDv7, JSON, hashing, logging (`log/slog`), SQL (`database/sql`) and HTTP (`net/http`) are all there. Code that needs a third-party module (the Cloudflare, PostgreSQL and SQS adapters, and the examples) lives in a nested module with its own `go.mod` and a `replace` directive pointing at the repo root. An application that imports `tarodomain` therefore pulls in nothing else.
- **Two targets: native and `GOOS=js GOARCH=wasm`.** Go has no first-party Workers runtime; a Go Worker is a WebAssembly module started by JavaScript glue. The core, `local`, `tarotest` and `tarohttp` must build for both, and CI checks that on every push. Tests run natively; the wasm target is only built, except for the contract harness, which runs inside workerd (Step 11.8).
- **Workers glue: [`workers-go`](https://github.com/syumai/workers-go), standard Go compiler.** It serves an `http.Handler` as the fetch handler and wraps Queues and Cron Triggers. It calls itself experimental, so the adapter uses a small part of it (`workers.Serve`, `cloudflare.GetBinding`, `queues`, `cron`) and pins its version. Its D1 `database/sql` driver has no transactions and no batch (checked 2026-11-17), so the adapter talks to D1 itself through `syscall/js`. TinyGo is the fallback if the standard compiler's module is too large or too slow to start (Risks).
- **Adapters are separate modules.** A provider implements `Provider` in its own nested module, so its dependencies never reach the core. PostgreSQL and Cloudflare implement storage; SQS is a transport module.
- **Go 1.24 is the minimum**, as `go.mod` already says. The plan uses generics, generic type aliases and `log/slog`. It does not use `testing/synctest`, which is still experimental in 1.24.
- **`context.Context` is the request-scoped storage (§5.5).** Every method that does I/O, raises an event or reads the time takes a `ctx` first. The `ExecutionContext`, the active unit of work, the clock and the saga mailbox travel in it. This replaces the Rust port's task-locals.
- **One flat core package.** Everything in Goal 1 is `package tarodomain` at the repo root, one file per concept. Go forbids import cycles, the builder needs every layer, and users get a single import. The spec's layers (§1.3) are kept by review, not by package boundaries. See Open questions.
- **Generic functions where the spec has generic methods.** Go methods can't have type parameters, so registration is `tarodomain.On(routes, handler)`, `tarodomain.StartsWhen(routes, handler)`, `tarodomain.AddCommand(builder, factory)` and so on.
- **No code generation and no reflection-based dispatch.** Names are declared by methods (`EventName()`, `CommandName()`, `AggregateType()`), so renaming a Go type never orphans stored events. Reflection is used only to reject pointer event types at registration.
- **Errors are one `*tarodomain.Error` type** with a `Code`, working with `errors.Is` and `errors.As` (§22, and the design table).
- **Time is `time.Time` in UTC, cut to milliseconds**, behind an injectable `Clock`. JSON is `encoding/json`; event data, snapshot and saga state are `json.RawMessage` at the storage boundary.
- **Publishing.** A Go module is consumed through its git tags, so there is nothing to publish separately. While the repo is private, consumers set `GOPRIVATE=github.com/Taro-Teknologi-Indonesia/*`. Tags stay `v0.x` until the contract suites pass on every provider and one application runs on the framework.
- **Out of scope:** the spec's DynamoDB and Lambda deployment and the §26.3 template generators, which `examples/cmd/bank-worker` replaces as the template to copy. The AWS deployment in Phase C deliberately uses ECS Fargate, RDS PostgreSQL and SQS; Cloudflare follows it.

## Repository layout

| Path | Module | Contents | Phase |
|---|---|---|---|
| `spec/` | git submodule | The specification, pinned | 0 |
| `*.go` | root | `package tarodomain`: the core framework | 1–9 |
| `local/` | root | In-memory provider | 4 |
| `tarotest/` | root | Contract test suites | 4 |
| `tarohttp/` | root | `net/http` handler | 10 |
| `postgres/` | nested | PostgreSQL provider and migrations | A |
| `sqs/` | nested | AWS SDK for Go v2 SQS event bus and listener | B |
| `worker.go` | root | Leased background worker loop | B |
| `cloudflare/` | nested | Cloudflare provider and Worker entry points: D1, Queues, Cron Triggers | 11 |
| `cloudflare/harness/` | nested (same module) | A Worker that runs the contract suites inside workerd against a local D1 | 11 |
| `examples/` | nested | `bankaccount` (library), `cmd/bank` (scenario), `pgbalances`, `d1balances`, `cmd/bank-server`, and `cmd/bank-worker` | 9, A–C, 11 |

Import direction: `local`, `tarotest`, `tarohttp`, `postgres`, and `sqs` → `tarodomain`; `cloudflare` → `tarodomain` (and `tarohttp`, `tarotest`). The core imports none of them; its external tests (`package tarodomain_test`) import `local` and `tarotest`.

Core file map (root package), following the spec's layers (§1.2–1.3):

```
Kernel        errors.go error_codes.go error_report.go uuid.go clock.go backoff.go sleeper.go
Domain        metadata.go envelope.go execution_context.go value_object.go aggregate_id.go
              event.go serialized_event.go command.go aggregate.go
Persistence   stream_ids.go event_store_adapter.go snapshot_store.go saga_store.go
              idempotency.go dead_letter_store.go lease_store.go unit_of_work.go provider.go
Event bus     event_bus.go in_memory_bus.go
Event sourcing event_registry.go event_store.go
Repository    repository.go event_sourced_repository.go state_repository.go
Command       command_handler.go command_registry.go command_result.go
              concurrency_checker.go pipeline.go dispatcher.go
Projection    projection.go shard_projection.go
Saga          saga_state_machine.go compensation.go process_manager.go
              saga_event_handler.go saga_timeout.go
Catch-up      subscription_manager.go cron_dispatcher.go backpressure.go
Dead letters  retry_policy.go dead_letter_writer.go
Rebuild       projection_rebuilder.go saga_rebuilder.go
Trace, DI     trace.go di.go
Framework     validation.go aggregate_config.go builder.go framework.go http_api.go
```

## Go design decisions

The spec assumes JavaScript in places. These rows are where the Go port deliberately differs. The behaviour stays the same; only the mechanism changes. Rows marked **(Rust)** carry over a fix the Rust or Dart port found necessary; the Rust plan has the full reasoning.

| Spec mechanism | Go replacement | Why |
|---|---|---|
| Class inheritance: `extends AggregateRoot` (§1.1, §5.1) | An aggregate is a struct that embeds `tarodomain.AggregateRoot` and implements `Aggregate`: `AggregateType()`, `AggregateID()`, `Apply(Event) error`. `Raise(ctx, aggregate, event)` is a package function. | Go has no inheritance, and an embedded struct can't call the outer struct's `Apply`, so `Raise` must receive the aggregate. |
| `on[EventName]` dispatch on aggregates (§5.2) | `Apply` is a type switch. Its `default` case returns `tarodomain.MissingEventHandler(event)`. | No reflection. The compiler can't check exhaustiveness, so Step 2.5 adds a test helper that applies every registered event of an aggregate. |
| Event class with frozen fields, `eventName` defaulting to the class name (§2.1) | A plain struct of business fields with `EventName() string` on a value receiver, and optionally `EventVersion() string` (default `"1.0.0"`). The envelope is a separate `EventEnvelope`. Buses and handlers see a `DomainEvent` (envelope plus payload); `Recorded[E]` is the typed view, from `EventAs[E](event)`. | An explicit name survives a rename of the Go type. Events travel by value, so a handler can't change another handler's copy. Slices and maps inside an event are shared: treat them as read-only (Risks). |
| Rehydration without the constructor (§2.1) | `encoding/json` into a new `E`, through factories registered in `EventRegistry` by `RegisterEvent[E](registry)`. | Standard Go serialization. |
| `on[EventName]` dispatch on projections (§12.2) | `Routes(r *ProjectionRoutes)` registers `tarodomain.On(r, p.onMoneyDeposited)`, where a handler is `func(ctx, Recorded[E]) error`. Unknown events are skipped and marked as processed. | No reflection. The route table gives validation (§29) the list of handled events. |
| `startsWhen…` / `continueWhen…` / `compensateWhen…` / `completedWhen…` (§13.1) | `StartsWhen`, `ContinueWhen`, `CompensateWhen`, `CompletedWhen` generic functions on `*SagaRoutes[S]`. Saga handlers are **synchronous and take no `ctx`**: `func(c *SagaCtx[S], e Recorded[E]) ([]Command, error)`. **(Rust)** | Sagas stay pure decision logic, so a rebuild that replays them has no side effects. Without a `ctx` a handler can't do I/O by accident. |
| `ExecutionContext` in pluggable, process-wide context storage (§5.5) | `WithExecutionContext(ctx, ec)` and `ExecutionContextFrom(ctx)`. The active unit of work and the clock use the same mechanism. | Each request has its own `ctx`, which removes the §5.5 caveat about concurrent requests. A goroutine gets the context only if the `ctx` is passed to it (Risks). |
| Events carry `correlationId` and `causationId` (§28.1) | Plus an optional `CommandCausationID`: for an event raised by a command, that command's own causation ID. Omitted from JSON when empty. **(Rust)** | Commands aren't stored, so without it `CorrelationTrace` can't link a command to the event that caused it. |
| `ValueObject<T>`: deep freeze, `equals`, `compareTo`, `with(mutator)` (§2.3) | `NewValueObject[T](value, validate)` returns an immutable `ValueObject[T]` with `Value()`, `Equal` and `With(f)`, which validates again. `Compare` exists only through `cmp.Ordered` helpers. | Unexported fields give immutability. `INCOMPARABLE_VALUE` stays in the code list for completeness. |
| `AggregateId` subclasses (§2.4) | `AggregateID` wraps a `UUID`. `ID[Tag]` is a generic typed ID; a domain declares `type AccountID = tarodomain.ID[accountTag]`. Repositories take the untyped `AggregateID` (`id.Untyped()`). | Mixing two ID types in commands, events and domain methods is a compile error, without code generation. |
| A `FrameworkError` subclass per code (§22) | One `*Error { Code, Category, Message, Context, cause }` with `Unwrap`. `ErrorCode` lists the spec's 54 codes, `SAGA_COMPENSATION_STUCK` among them (domain, not retryable); user codes are made with `NewDomainError("INSUFFICIENT_FUNDS", …)` and its siblings per category. `errors.Is(err, tarodomain.ErrCode(…))` matches on the code. | Idiomatic Go. Callers can match on `Code`, and user code can still add its own. |
| `shouldRetry` for errors outside the hierarchy (§22.1) | Same: any error that isn't an `*Error` is infrastructure and retried. **Departure:** `context.Canceled` and `context.DeadlineExceeded` are never retried and never dead-lettered; retry loops and sleeps return them at once. | In Go, cancellation is how a caller stops work. Retrying or quarantining a cancelled call would be wrong. |
| `toSnapshot()` from own enumerable properties (§5.4) | An optional `Snapshotter` interface: `SnapshotState() (any, error)` and `RestoreSnapshotState(json.RawMessage) error`. Validation fails the build if `SnapshotEvery` applies to an event-sourced aggregate that doesn't implement it, unless that aggregate sets `SnapshotEvery(0)`. **(Rust)** | No reflection over fields, and the global `SnapshotEvery` never silently skips an aggregate. |
| `loadFromHistory(events, snapshotVersion?)` (§5.1) | `LoadFromHistory(aggregate, events)` continues from the current version, which `RestoreSnapshot` sets. **(Rust)** | Only one place sets the version. |
| Snapshot when `newVersion % snapshotEvery == 0` (§6.2) | Snapshot when a save *crosses* a multiple of `SnapshotEvery`. **(Rust)** | A save of several events can jump over the exact multiple. |
| `repo.save()` publishes after the append, and a failure fails the save (§6.2, §11.2) | Inside a unit of work, a publish failure fails the save and the rollback undoes the append. Outside one, the append is already durable, so the failure goes to the repository's `OnPublishError` hook and the save succeeds; catch-up delivers the events. **(Rust)** | §11.2: "If enqueue fails, events are in store — cron catches up." Failing the save would make the caller retry a change that is already stored. |
| `StateRepository<T>` base class (§6.3) | The user implements `StateRepository[A]`: `Load` (returning `(A, bool, error)`), `SaveState`, and optionally `Exists`. The framework's `StateStoredRepository[A]` wraps it with a bus and is the `Repository[A]`. **(Rust)** | One user repository serves both pipelines' buses (§11.3), and the user never handles a bus. |
| `CommandHandler<C, A>` with `aggregateType` and an event bus constructor parameter (§4.1) | `CommandHandler[C]` with only `Handle(ctx, CommandMessage[C]) error`. Repositories come from `RepositoryFor[A](commandContext)`, built on the running pipeline's bus. **(Rust)** | A handler may touch several aggregates or none, and which bus applies depends on the pipeline (§11.3). |
| `CommandDispatcher.resolve` returns a handler (§4.2) | `Resolve` returns the registration. The pipeline creates a fresh handler for each attempt. **(Rust)** | The handler instance depends on the pipeline's bus. |
| `Projection<TDb>` with a `db` property (§12.1) | `Projection` has no type parameter; each projection owns its storage. **(Rust)** | The framework never touches the read model. |
| `CompensationStack` of closures, not persisted (§13.5, §17) | Compensations are defined by name in `Routes` (`DefineCompensation(r, "refund", …)`). A step pushes the name, and the stack of names is saved with the saga state. Factories still run at compensation time. **(Rust)** | `SagaEventHandler` loads the saga from the store for every event, so a stack of closures registered for an earlier event would be empty. |
| `loadStream(streamId, fromVersion?)` and `loadAll(fromEventId?)` (§3.2) | `LoadStream(ctx, streamID, afterVersion, maxCount)` and `LoadAll(ctx, afterEventID, maxCount)`. Both are exclusive. **(Rust)** | A repository that restored a snapshot at version 5 passes 5, and a subscription passes its last seen event. |
| Saga commands get fresh IDs | Each command a saga handler returns gets a deterministic UUIDv7 (§2.2): the timestamp of the event's `OccurredAt`, and the remaining bits from SHA-256 of `"<saga type>/<event id>/<index>"` (`SagaCommandID`). Compensating and late-undo commands use `CompensationCommandID` and `LateStepCommandID`, at the saga's `StartedAt`. **(Rust)** | A redelivered event recreates the same command IDs, and command idempotency skips them. |
| `SagaEventHandler` dispatches before saving (§13.3) | Same, plus a per-saga mailbox carried in the `ctx`. An event for a saga that is still being handled in the same call chain waits until that saga is saved. **(Rust)** | With synchronous delivery, a dispatched command publishes the next event before the saga is saved. |
| Subscription `lastSeen` only moves forward (§18.2) | Adapters order by an append **position**, not by event ID, and refuse to move a cursor back. **(Rust)** | Event IDs don't order events within one millisecond or across servers. |
| Catch-up retries a failing event forever (§18.3) | Same by default. The opt-in `CatchUpMaxAttempts(n)` dead-letters the event after `n` runs. **(Rust)** | A permanently stuck subscription is otherwise invisible. |
| `DeadLetterStore` has `write`, `list`, `get`, `getById`, `delete`, `count`, `deleteOld`; a failed replay leaves the entry "with the new error" (§21.1, §21.2) | Plus `RecordFailure(ctx, id, errorCode, errorMessage)`, which replaces the entry's error and adds one to `Attempts` in place. | The interface has no way to change an entry, and writing a new entry and deleting the old one would change the ID an operator replays by. |
| `loadTimedOut(threshold, { maxCount })` (§19.1) | `LoadTimedOut(ctx, before, SagaQuery{SagaType, Limit})`. **(Rust)** | With one scheduler per saga type (§19.3), filtering after the query would let other types fill the limit. |
| The saga's `processed_events` mark is a plain insert whose key rejects a repeat (§13.3, P10) | `ProcessedEventStore.MarkProcessed` stays idempotent. Inside the one write, the saga handler reads the mark first (`Exists`) and treats a mark as a repeat, writing nothing. Two runs that both pass the read also both save the saga at the version they loaded, so the second save conflicts and its retry finds the mark. Without a unit of work the save and the mark are two writes. | One store contract serves projections and sagas, and the versioned save already decides a race between two runs. |
| `UnitOfWork` `begin` / `commit` / `rollback` (§11.4) | Kept, plus `ExecuteInUnit(ctx, unit, func(ctx) error)`, which puts the unit in the `ctx` it passes to the work. Adapters find it with `ActiveUnit(ctx)` and a type assertion. A nested call, or a strong dispatch inside one, joins the active unit and isn't retried on its own. **(Rust)** | A saga dispatching from inside a strong command has to share its transaction. |
| `Token<T>` / `Container` (§23) | `NewToken[T](name)` and generic functions `Bind`, `BindSingleton`, `BindScoped`, `BindTransient`, `BindInstance`, `Resolve` over a `*Container`. | Type-safe resolution without reflection or casts in user code. |
| `Framework.build() → Promise<Framework>` (§25) | `builder.Build(ctx) (*Framework, error)`. One runtime per process; the provider (for example a `*sql.DB`) is shared. | |
| `fetchHandler` / `queueHandler` / `scheduledHandler` (§25.2, §26) | The core exposes `Dispatch`, `HandleEvents` (queue consumer, taking `QueueMessage{Event, Attempts}`), `RunScheduled` (catch-up, then saga timeouts), `RunCleanup` and `HTTPAPI`, which maps plain request and response structs to the §26.1 routes. `tarohttp` serves `HTTPAPI` as an `http.Handler`, and the Cloudflare adapter connects fetch (through `tarohttp`), queue and scheduled to them. **(Rust)** | The core never imports `net/http` or platform code, and every host shares one route table. |
| TS type helpers `defineEvents`, `ProjectionOf`, `SagaOf` (§29.3) | Not needed: route tables cover them. | |
| A `compensateWhen` handler returns `popCompensation()` (§13.5, §17.1) | The handler only reacts (state, failure reason, extra commands); the saga event handler pops the stack itself, one entry per save, with `SagaInstance.PopCompensation`. Steps are declared in the route table: `r.Steps(...)`, and the step an event reports on is an argument of `ContinueWhen`, `CompensateWhen` and `CompletedWhen`, which gives `stepOf`. | A handler that popped could take several entries in one save, which P7 forbids. A step per route means a step route can't forget its step. |
| `TransactionalDatabase` write-collecting proxy (§11.4) | `cloudflare.UnitOfWork` stages every write and commits them in one `db.batch()`. It also keeps an overlay of the staged events, saga records and idempotency markers, which the D1 adapters read before D1. The local provider copies its tables when a unit begins. **(Rust)** | D1 has no interactive transactions. With the spec's proxy alone, reads inside a unit can't see the unit's own writes, and a strong-mode transfer creates the transfer aggregate and the saga record and reads both again in the same unit. |
| Unit of work reads its own writes (§11.4) | The unit of work contract requires only what the framework reads back inside a unit: a stream's version and events, a saga, idempotency marks. D1 shows no more than that before the commit. **(Rust)** | Snapshots, subscriptions, dead letters and counts are never read back inside a unit, and staging them for reading would copy half of SQL. |
| D1 `loadAll … ORDER BY event_id` (§24.3) | D1 orders by an `AUTOINCREMENT` position column. **(Rust)** | Event IDs don't order events within one millisecond. D1 runs one write at a time, so insert order is commit order. |
| D1 append: `UPDATE streams … WHERE version = expected` inside the batch (§24.3) | The unique `(stream_id, stream_version)` key detects the conflict: a stale writer inserts a version that already exists, so the batch fails and rolls back. A guard statement also fails the batch when the expected version is ahead of the stream. The error becomes `OPTIMISTIC_CONCURRENCY`. **(Rust)** | An `UPDATE` that matches no row isn't an error, so on its own it would let the batch commit. |
| `stream_events` and schema migration tables (§27.1) | `stream_events` is folded into `events` (`stream_id`, `stream_version`, unique together). `subscriptions` adds `last_position`, `failed_event_id` and `failed_attempts`. One extra table, `locks`, holds job leases. The schema is the Rust `tarodomain-cloudflare` crate's, table for table. **(Rust)** | One D1 database can then be served by a Worker of either port. |
| `initialize()` runs D1 migrations; `POST /migrate` (§24.2, §26.1) | The migrations are embedded in the package (`embed`) and tracked in `tarodomain_schema_migrations`. `Initialize` applies any missing ones once per isolate. `POST /migrate` is off unless the app turns it on. **(Rust)** | Deploying needs no separate migration step, and an open migrate endpoint isn't exposed by default. |
| Queue transports and the strong bus on Cloudflare (§10.5, §24.2) | Transport `"queue"` is the queue bus (the default for eventual mode) and `"in_memory"` the in-process bus (the default for strong mode). **(Rust)** | Strong mode must deliver inside the command's unit of work, which a queue can't do. |
| Queue consumer: `message.retry({ delaySeconds })` (§10.5) | Same, with the delay from `RetryPolicy` and the attempt count from the message itself. **(Rust)** | Queues already count attempts, so no extra table is needed. |
| `CloudflareWorker.export → { fetch, queue, scheduled }` (§26.1) | `cloudflare.Serve(framework, options)` registers the queue consumer and the cron task without blocking, then serves the `tarohttp` handler. It is called from the Worker's `main`. | A Go Worker is a `main` package that registers handlers with the glue; there is no export object. |
| JavaScript promises (D1, Queues) | A goroutine that calls D1 parks on a channel until the promise settles (`await` in the adapter), and takes a `ctx`. | Go on `js/wasm` runs every goroutine on one thread, so blocking a goroutine is how it yields to the JavaScript event loop. |

## Phases and steps

### Phase 0: Bootstrap

#### Step 0.1: Repository and spec
Files: `.gitmodules` (plus the spec submodule's gitlink), `.gitignore`, `LICENSE`, `README.md`, `go.mod`, `doc.go`
- [x] `git init` on branch `main`
- [x] Spec added as the `spec/` submodule, pinned to `a9243e3` (v1.0)
- [x] `.gitignore` for build output, local SQLite files and `.env*`
- [x] `LICENSE`: MIT, the same as the spec
- [x] `go.mod` (`github.com/Taro-Teknologi-Indonesia/tarodomain-go`, Go 1.24) and `doc.go`
- [x] Move `spec/` to tag `v2.0.0`: the tag as released again at `d7ecee8`, without the tenant. The first `v2.0.0` and `v2.0.1` were taken back; a clone that fetched them needs `git fetch --tags --force`
- The skeleton's first build is in Step 0.3, once the dev container exists

#### Step 0.2: Plan
Files: `docs/IMPLEMENTATION_PLAN.md`, `README.md`
- [x] This plan
- [x] README status links to it

#### Step 0.3: Dev container
Files: `Dockerfile.dev`, `compose.yaml`, `dev`, `README.md`
- [x] `Dockerfile.dev`: a Debian-based Go image at a pinned version (Debian, not Alpine: the race detector needs cgo and a C compiler, and workerd needs glibc), plus `make`, `git` and a pinned `staticcheck`. Node.js and wrangler are added in Step 11.8, when they are first used
- [x] The image's default Go is the newest stable release; `go.mod` keeps `go 1.24` as the minimum. Go 1.27.4 and staticcheck 2026.2.2, checked 2026-11-17
- [x] `compose.yaml`: one `dev` service built from `Dockerfile.dev`, the repo mounted at `/workspace`, named volumes for the Go module and build caches (so they survive the container and stay off the host), and no published ports yet
- [x] The container runs as a user whose UID and GID match the host's, so files it writes in the mounted repo aren't owned by root. Verify on Kiri
- [x] `dev`: `./dev` opens a shell, `./dev <command>` runs one (`docker compose run --rm dev …`). It uses the active Docker context and names no engine. (Folded into the Makefile on 2026-12-04: `make shell`, `make run CMD=…`.)
- [x] `./dev go build ./...` and `./dev go vet ./...` pass on the skeleton (its first build)
- [x] README: prerequisites (a container engine, git), `./dev`, and that nothing else is installed on the host
- [x] The host has no `go`, `node`, `npm` or `wrangler` on its PATH (true on 2026-11-17)

#### Step 0.4: Tooling and CI
Files: `Makefile`, `.editorconfig`, `.github/workflows/ci.yml`, `README.md`
- [x] `make check`: `gofmt -l`, `go vet`, `staticcheck`, `go test -race` and `GOOS=js GOARCH=wasm go build ./...`, in every directory that has a `go.mod`. Nested modules added later are picked up without editing the Makefile. On the host, where there is no Go, each target runs itself again in the dev container, so `make check` works from either side
- [x] `make test` (tests only) and `make fmt`
- [x] `.editorconfig`: tabs for Go, LF line endings
- [x] CI: checkout with submodules, build the dev image (with layer caching), run `make check` in it. A second job runs the tests on the oldest supported Go (1.24) by overriding the image's Go version build argument (staticcheck is built in its own stage on the newest Go, because 2026.2.2 doesn't build on 1.24)
- [x] README: the development commands
- [ ] CI green on the first push (needs a push; the workflow is untested on GitHub)

### Phase 1: Kernel and errors (§1.3 Kernel, §22)

#### Step 1.1: Error categories and codes
Files: `error_codes.go`, `errors.go`, `errors_test.go`
- [x] `ErrorCategory` (`Domain`, `Concurrency`, `Infrastructure`, `Configuration`) with `Retryable()` and `HTTPStatus()` (400 / 409 / 500 / 500)
- [x] `ErrorCode`: all 51 codes of v1.0's §22.2 as constants (v2.0's two new codes and `COMMAND_ALREADY_PROCESSED`'s move are Step 4.14), with `String()`, `ParseErrorCode` and `Category()`
- [x] `*Error { Code, Category, Message, Context map[string]any }` with `Error()`, `Unwrap()`, `Retryable()`, `HTTPStatus()`, `WithContext(key, value)` and `WithCause(err)`. `With…` return a copy, so a shared error value is never changed
- [x] One constructor per code that carries context, e.g. `OptimisticConcurrency(streamID, expected, actual)`; `NewError(code, message)` for the rest
- [x] User codes: `NewDomainError(code, message)` and one sibling per category
- [x] `ErrCode(code)` as a target for `errors.Is`; `CodeOf(err) (ErrorCode, bool)`; `AsError(err) (*Error, bool)`
- [x] `ShouldRetry(err)`: an `*Error` answers with `Retryable()`; `context.Canceled` and `context.DeadlineExceeded` are `false`; anything else is infrastructure and `true`. `Infrastructure(err)` wraps a foreign error
- [x] Tests: 19 / 3 / 18 / 11 codes per category; the retryable and HTTP status matrix for every code; `String` ↔ `ParseErrorCode` round trip; a custom code keeps its category; `errors.Is` and `errors.As` through a wrapped error; cancellation isn't retried

#### Step 1.2: Error reports
Files: `error_report.go`, `error_report_test.go`
- [x] `ToJSON()`: `code`, `category`, `message`, `retryable`, `httpStatus`, `context`
- [x] `ToHTTPResponse() HTTPErrorResponse{Status, Body}`. `body.error` holds `code`, `category`, `message` and `retryable`, and adds `context` only for 4xx. The cause is never included
- [x] `ToLogEntry()`: level warn for domain errors and error otherwise, with the cause chain. It implements `slog.LogValuer`
- [x] Tests: 4xx includes context, 5xx omits it, the cause never leaks, log levels

#### Step 1.3: UUIDs
Files: `uuid.go`, `uuid_test.go`
- [x] `UUID [16]byte` with `String()` (lower case, hyphenated), `ParseUUID` (any version, case-insensitive, hyphenated form only), `IsV7()`, `IsZero()`, text and JSON marshalling
- [x] `NewUUIDv7()`: 48-bit Unix milliseconds plus random bits from `crypto/rand`
- [x] `DerivedUUIDv7(seed, index, unixMs)`: the timestamp from `unixMs` and the other 74 bits from SHA-256(seed, index). The same input always gives the same ID, and it is still a valid v7
- [x] Tests: version and variant bits, v7 detection, upper and lower case parse equal, other text forms rejected, derived IDs are deterministic, carry their timestamp and depend on every input, JSON round trip

#### Step 1.4: Clock, backoff and sleeper
Files: `clock.go`, `backoff.go`, `sleeper.go`, `clock_test.go`, `backoff_test.go`
- [x] `Clock` interface (`Now() time.Time`), `SystemClock`, and `ManualClock` (set and advance, safe for concurrent use)
- [x] `WithClock(ctx, clock)` and `Now(ctx)`: the clock in the `ctx`, else the system clock, always UTC and cut to milliseconds
- [x] `Backoff { Initial, Multiplier, Max, Jitter }` with `Delay(attempt, random)`: `Initial * Multiplier^attempt`, ±`Jitter`, never more than `Max`. `RandomSource` interface (`Float64()` in [0, 1)), defaulting to `math/rand/v2`
- [x] `Sleeper` interface (`Sleep(ctx, d) error`, returning the context's error if it ends first), `TimerSleeper`, and `RecordingSleeper` for tests
- [x] Tests: 10 → 20 → 40 ms with zero jitter, the cap, jitter within ±10%, the manual clock, the clock in a `ctx`, a cancelled sleep returns at once

### Phase 2: Domain primitives (§2, §5, §5.5, §28)

#### Step 2.1: Metadata, envelopes, ExecutionContext
Files: `metadata.go`, `envelope.go`, `execution_context.go`, `metadata_test.go`, `envelope_test.go`
- [x] `Metadata`: an immutable map from string to a primitive (nil, bool, number, string). `With(key, value)` returns a copy. Serialized as a JSON object in key order; decoding rejects arrays and objects and keeps integers exact (`json.Number`, see Risks)
- [x] `EventEnvelope { ID, CorrelationID, CausationID, CommandCausationID, Metadata, OccurredAt }` and `CommandEnvelope { ID, CorrelationID, CausationID, Metadata, Timestamp }`. Timestamps are cut to whole milliseconds
- [x] Parsing IDs from strings fails with `INVALID_EVENT_ID` / `INVALID_CORRELATION_ID` / `INVALID_CAUSATION_ID`, or the `INVALID_COMMAND_*` codes
- [x] `ExecutionContext { CorrelationID, CausationID, CommandCausationID, Metadata }` with `NewExecutionContext(correlationID)` (a root), `ForCommand`, `ForEvent`, `WithExecutionContext(ctx, ec)` and `ExecutionContextFrom(ctx)`
- [x] Envelope defaults: a new v7 ID; the context's correlation ID or a new root; the context's causation ID or none
- [x] Tests: defaults outside any context, inheritance inside one, the right code for each invalid ID, a derived `ctx` doesn't change its parent, the §28.2 propagation chain

#### Step 2.2: Value objects and aggregate IDs
Files: `value_object.go`, `aggregate_id.go`, `value_object_test.go`, `aggregate_id_test.go`
- [x] `NewValueObject[T](value, validate func(T) (bool, error))`. A `false` becomes `VALUE_OBJECT_INVALID`, an `*Error` passes through, and any other error becomes `VALUE_OBJECT_CONSTRUCTION_FAILED` with the error as its cause
- [x] `ValueObject[T]`: `Value()`, `Equal(other)`, `With(f)` (validates again), JSON marshalling of the inner value
- [x] `AggregateID` over `UUID`: `NewAggregateID()`, `AggregateIDFrom(string)`, `AggregateIDFromV7(string)`, `String()`, JSON as a string. An invalid UUID is `VALUE_OBJECT_INVALID`
- [x] `ID[Tag]`: a typed ID with the same factories (`NewID[Tag]()`, `IDFrom[Tag](string)`) and `Untyped() AggregateID`
- [x] Tests: an invalid value is rejected, a framework error passes through, a foreign error keeps its cause, `With` validates, equality ignores case, the v7-only factory rejects v4, typed ID JSON round trip

#### Step 2.3: Events
Files: `event.go`, `serialized_event.go`, `event_test.go`
- [x] `Event` interface (`EventName() string`) and the optional `VersionedEvent` (`EventVersion() string`); `EventVersionOf(e)` defaults to `"1.0.0"`
- [x] `DomainEvent`: envelope, name, version and payload, with `Payload() Event`. `NewDomainEvent(envelope, payload)` rejects a pointer payload (`INVALID_CONFIGURATION`)
- [x] `Recorded[E] { Envelope, Event E }`, `EventAs[E](DomainEvent) (Recorded[E], bool)` and `EventIs[E](DomainEvent) bool`
- [x] `SerializedEvent` with the §2.1 storage fields (`event_id`, `event_type`, `event_version`, `causation_id`, `correlation_id`, `data`, `metadata`, `occurred_at`) plus `command_causation_id`, typed (`UUID`, `Metadata`, `time.Time`, `json.RawMessage`). `DomainEvent.Serialize()` fails with `SERIALIZATION_ERROR` for a payload without a JSON form
- [x] `FormatTimestamp` / `ParseTimestamp`: the ISO 8601 form with exactly three fractional digits that every store writes
- [x] Tests: field names in the serialized JSON, `EventAs` to the wrong type is `false`, `occurred_at` is ISO 8601 with milliseconds, JSON round trip, a pointer payload is rejected

#### Step 2.4: Commands
Files: `command.go`, `command_test.go`
- [x] `Command` interface (`CommandName() string`)
- [x] `CommandMessage[C] { Envelope CommandEnvelope; Command C }`. `NewCommandMessage(ctx, c)` takes correlation, causation and metadata from the `ctx` and the timestamp from `Now(ctx)`. `WithID`, `WithCorrelationID`, `WithCausationID`, `WithMetadata` return copies
- [x] `AnyCommand`: a type-erased command (`Name`, `Envelope`, `Payload`), from `Erase(message)`; `CommandAs[C](AnyCommand) (CommandMessage[C], bool)`
- [x] `SerializedCommand` with the §2.2 fields (`command_id`, `command_type`, `causation_id`, `correlation_id`, `data`, `metadata`, `timestamp`)
- [x] `AnyCommand.WithDerivedID(seed, index, at)` on top of `DerivedUUIDv7`
- [x] Tests: defaults from the context, the timestamp from the clock in the `ctx`, the `With…` methods, `CommandAs`, serialized shape, derived IDs are stable and carry the event's time

#### Step 2.5: Aggregate root
Files: `aggregate.go`, `aggregate_test.go`
- [x] `AggregateRoot`: version, uncommitted `[]DomainEvent`, and the aggregate's own execution context. Fields are unexported; `Root()` returns the embedded value, so embedding it satisfies the interface
- [x] `Aggregate` interface: `AggregateType() string`, `AggregateID() AggregateID`, `Root() *AggregateRoot`, `Apply(Event) error`
- [x] `Raise(ctx, aggregate, event) error`: apply, version + 1, queue with an envelope from the aggregate's own context, else the one in the `ctx`, else a new root, timed by `Now(ctx)`. A failed `Apply` queues nothing
- [x] On `AggregateRoot`: `Version()`, `CommittedVersion()`, `HasUncommittedChanges()`, `UncommittedChanges()`, `MarkChangesAsCommitted()`
- [x] `LoadFromHistory(aggregate, events)` continues from the current version and refuses to run with uncommitted changes (`INVALID_AGGREGATE_STATE`). `RestoreVersion(aggregate, version)` for state-stored aggregates (§6.3)
- [x] `Snapshotter` interface, `ToSnapshot(aggregate) (SnapshotData, error)` and `RestoreSnapshot(aggregate, data, version)`. A snapshot that doesn't fit is `SERIALIZATION_ERROR`
- [x] `MissingEventHandler(event)` for the `default` case of `Apply`, and `AssertAppliesAll(t, aggregate, events...)`, a test helper that fails if `Apply` rejects any of them
- [x] Tests: version arithmetic, `Raise` inside a context carries its correlation and causation, the aggregate's own context comes first, `Raise` outside one starts a root, the time comes from the clock in the `ctx`, history replay doesn't queue, an unhandled event, snapshot round trip

### Phase 3: Persistence and bus contracts (§3.2, §8–10, §11.4, §12.3, §14, §21.1, §24.1)

#### Step 3.1: Event store adapter contract
Files: `stream_ids.go`, `event_store_adapter.go`, `stream_ids_test.go`
- [x] `EventStoreAdapter` with every §3.2 method, each taking a `ctx`, plus `RecordFailedAttempt(ctx, name, eventID) (int, error)`
- [x] `AppendResult`, `StreamMetadata`, `Subscription { Name, StreamID, LastSeen, CreatedAt, FailedEventID, FailedAttempts }`
- [x] `StreamAll` (`$all`), `StreamForAggregate(type, id)`, `CategoryOf(streamID)` and `ParseStreamID` (§3.1). An aggregate stream ID ends in `-` and a lower-case UUID, so a type may contain hyphens
- [x] Doc comments pin the semantics the contract suites test: versions count from 1, a missing stream has version 0, cross-stream reads come back in global **append** order, deleting a missing row is a no-op, a stale expected version fails with `OPTIMISTIC_CONCURRENCY`, appends are atomic and go only to aggregate streams, an empty append still checks the version, `Subscribe` is idempotent
- [x] Tests: stream ID kinds, including hyphenated types and non-canonical IDs

#### Step 3.2: Snapshot and saga store contracts
Files: `snapshot_store.go`, `saga_store.go`, `saga_store_test.go`
- [x] `SnapshotStoreAdapter` (§8.1), `SnapshotInput`, `Snapshot`. The key is `(source_uuid, source_version)`, and `Save` is an upsert
- [x] `SagaStoreAdapter` (§9.1), `SagaStatus` (`RUNNING`, `COMPENSATING`, `COMPLETED`, `FAILED`, with `IsActive` / `IsTerminal`), `SagaSaveInput`, `SagaRecord`, `SagaQuery { SagaType, Limit }`
- [x] `SagaRecord.Saved`, `Complete`, `Fail` and `IsTimedOut` state the write rules once (`StartedAt` kept, `UpdatedAt` moved, `CompletedAt` set on reaching a terminal status), for the in-memory adapter
- [x] Tests: status text round trip, the timestamp rules, ending a saga only once, the timed-out filter

#### Step 3.3: Idempotency, dead letter and unit of work contracts
Files: `idempotency.go`, `dead_letter_store.go`, `unit_of_work.go`, `unit_of_work_test.go`
- [x] `ProcessedEventStore` (§12.3), `CommandIdempotencyStore` (§14.1) and `ProcessedCommand`. Marking twice keeps the first record
- [x] `DeadLetterStore` (§21.1), `DeadLetterInput`, `DeadLetterEntry`. `Write` returns the new ID; IDs increase in write order and are never reused
- [x] `UnitOfWork`: `Begin(ctx)`, `Commit(ctx)`, `Rollback(ctx)`, `IsActive()`. `ExecuteInUnit(ctx, unit, work)` rolls back on error or panic (and re-panics), and returns the work's error unchanged, with `rollbackError` in its context if the rollback also failed. `ActiveUnit(ctx)`; a nested call joins the unit already in the `ctx`
- [x] Tests (a fake unit): commit and rollback, the error unchanged, a failed begin, commit or rollback, a panic rolls back, a nested call joins and its error rolls back the outer unit

#### Step 3.4: Event bus contracts and InMemoryEventBus
Files: `event_bus.go`, `in_memory_bus.go`, `in_memory_bus_test.go`
- [x] `EventBus` (`Name()`, `PublishAll(ctx, []DomainEvent) error`), `EventHandler` (`Name()`, `Handle(ctx, DomainEvent) error`), `SubscribableEventBus` (`Subscribe(handler) error`, `Unsubscribe(name) bool`)
- [x] `NewInMemoryEventBus(name)`: delivers each event to every handler in subscription order before the next event. A second handler with a taken name is `INVALID_CONFIGURATION`. No lock is held while a handler runs, so a handler may publish to the same bus
- [x] `PublishAll` is fail-fast and returns the handler's error unchanged. `PublishAllWithResults` continues and returns a `Delivery` per handler and event
- [x] Tests (with `-race`): delivery order, fail-fast skips later handlers, with-results collects everything, duplicate names, unsubscribe, a handler publishing to its own bus, concurrent publishes

#### Step 3.5: Provider contract
Files: `provider.go`, `provider_test.go`
- [x] `ConsistencyMode` (`Strong`, `Eventual`; `"strong"` / `"eventual"` as text and in JSON) and `EventBusConfig { Consistency, Transport }`
- [x] `Provider` (§24.1): `ProviderType()`, a `Create…` method for each of the six stores, `CreateEventBus(config) (EventBus, error)` (an unknown transport is `INVALID_CONFIGURATION`), `CreateUnitOfWork() UnitOfWork` (a new unit per call, `nil` if unsupported), and `Initialize(ctx)` (safe to repeat)
- [x] Optional interfaces `ClockProvider` and `SleeperProvider`; the framework falls back to `SystemClock` and `TimerSleeper`
- [x] Tests: consistency text round trip, the fallbacks

### Phase 4: Local provider and contract suites (§24 LocalProvider)

#### Step 4.1: Local package and shared database
Files: `local/doc.go`, `local/database.go`, `local/database_test.go`
- [x] `Database`: tables behind a mutex shared by every adapter of one provider, and an injectable `Clock`. The mutex is held only inside a synchronous closure (`read`, `write`), never across a call that can block
- [x] Writes also take the database's turn (a one-slot channel, so waiting respects `ctx`), which a unit of work holds for its whole life (Step 4.4)
- [x] `Table[T](db, name)`, so an application can keep in-memory read models in the same database and have them roll back with a unit
- [x] Tests: empty default, shared handles, the clock, a write waits for the turn and gives up when its `ctx` ends, a copy of the tables is deep

#### Step 4.2: In-memory event store adapter
Files: `local/event_store.go`, `local/event_store_test.go`
- [x] The expected-version check and the append happen in one `write`. A conflict is `OPTIMISTIC_CONCURRENCY` with the stream, expected and actual versions as context. An ID already stored, or twice in one append, is `EVENT_APPEND_FAILED` and writes nothing
- [x] Cross-stream reads are ordered by append position. An `afterEventID` cursor resolves to its position, falling back to comparing IDs only if that event was deleted
- [x] Category streams and `$all`
- [x] Subscriptions: `Subscribe` is idempotent, `Ack` only moves forward in append order, and `RecordFailedAttempt` counts per event and resets on ack
- [x] Tests: versions and conflicts, empty appends, non-aggregate streams, duplicate IDs, `afterVersion` and `maxCount`, append order across streams with same-millisecond IDs in reverse, the deleted-cursor fallback, correlation, subscriptions

#### Step 4.3: In-memory stores
Files: `local/snapshot_store.go`, `local/saga_store.go`, `local/idempotency.go`, `local/dead_letter.go`, `local/stores_test.go`
- [x] One adapter per contract of Steps 3.2–3.3, each with a table of its own. Timestamps come from the database's clock
- [x] Sagas: `LoadByStatus` ordered by `UpdatedAt`, then type and ID; `LoadTimedOut` filters to active sagas, by type, before the limit
- [x] Dead letters get increasing IDs, never reused after a delete
- [x] Tests: snapshot upsert and per-type reads and deletes; saga timestamps, ending once, list order, filter before limit; idempotent marks keep their first time; dead-letter IDs and the latest entry, `DeleteOld`

#### Step 4.4: Unit of work and LocalProvider
Files (also edited: `local/database.go`, `local/database_test.go` and `local/event_store_test.go`, so a unit is found through `ActiveUnit` instead of a private ctx key): `local/unit_of_work.go`, `local/provider.go`, `local/unit_of_work_test.go`, `local/provider_test.go`
- [x] The unit takes the database's turn and copies the tables on `Begin`. Reads and writes whose `ctx` carries that unit use the copy, so the unit sees its own writes and other goroutines don't. `Commit` swaps the copy in; `Rollback` throws it away
- [x] `Begin` on an active unit and `Commit` on an inactive one are `INVALID_CONFIGURATION`; `Rollback` on an inactive one does nothing
- [x] `local.NewProvider()`, `local.NewProviderWithDatabase(db)` and `Database()`. `CreateEventBus` returns a new `InMemoryEventBus` for both modes; a transport other than `in_memory` is `INVALID_CONFIGURATION`. `ProviderType()` is `"local"`
- [x] Tests (with `-race`): commit and rollback over several tables, others see writes only after commit, a write outside waits, units run one at a time, a unit over another database is ignored, state checks; the provider's shared storage, new units, buses, clock

#### Step 4.5: Testing package and event store contract
Files: `tarotest/doc.go`, `tarotest/t.go` (`T`, `Factory` and `Wrap`, the only file that imports `testing`), `tarotest/fixtures.go`, `tarotest/event_store_contract.go`, and `local/contract_test.go` (started here with this one suite; Step 4.8 completes it)
- [x] Each suite is `func XContract(t tarotest.T, newProvider Factory)`. `tarotest.T` is a small interface (`Helper`, `Logf`, `Errorf`, `Fatalf`, `Skipf`, `Run(name, func(T))`), because the Cloudflare harness runs the suites inside workerd, where there is no `go test` (Step 11.8). `tarotest.Wrap(t *testing.T)` adapts the standard one. `Factory` is `func(ctx) (tarodomain.Provider, error)` returning a provider with empty storage; each case asks it for a fresh one
- [x] The package builds for `js/wasm` and imports `testing` only in the file that holds `Wrap`. If that import bloats or breaks the Worker build, move `Wrap` to a `tarotest/gotest` subpackage and record it here
- [x] Fixtures: fixed times from a documented epoch, event IDs that increase with `n`, a same-millisecond pair that sorts in reverse, aggregate and stream IDs, a serialized event with every optional field set
- [x] Event store contract: versions from 1 and 0 for a missing stream; a stale expected version conflicts (with its context), including two racing appends; an empty append; non-aggregate streams and duplicate IDs fail atomically; events round-trip unchanged; `afterVersion` and `maxCount`; category and `$all` reads; two same-millisecond IDs come back in append order; a cursor whose event was deleted; load by correlation ID; delete stream; subscription create, ack, list, delete and failed attempts

#### Step 4.6: Store contracts
Files: `tarotest/snapshot_contract.go`, `tarotest/saga_store_contract.go`, `tarotest/idempotency_contract.go`, `tarotest/dead_letter_contract.go`, and `local/contract_test.go` (one test per suite)
- [x] The suites never compare with fixed times: they compare with the timestamps the store returned, or with a cut-off long ago or far in the future, and check list order as a property
- [x] Snapshots: the stored fields, upsert, latest (the highest version), at a version, per-type reads, list newest first, `DeleteBefore` keeps the cut-off and returns the count, `DeleteAll`, `Count`
- [x] Sagas: the stored fields and timestamp rules, idempotent `Complete` / `Fail` (also on a missing saga), `LoadByStatus` order and the type filter before the limit, `LoadTimedOut`, `Delete`, `Count`
- [x] Processed events and commands: idempotent marks keep the first record, `Exists` per instance, `Count`, `DeleteByHandler`, the command list order, `DeleteOld` with an exclusive cut-off
- [x] Dead letters: the stored fields, IDs increase and aren't reused, `List` in ID order, `Get` returns the latest, `GetByID`, `Delete`, `Count`, `DeleteOld`

#### Step 4.7: Unit of work and concurrency contracts
Files: `tarotest/unit_of_work_contract.go`, `tarotest/concurrency_contract.go`, and `local/contract_test.go` (one test per suite)
- [x] Unit of work: commit keeps writes; rollback discards the writes of **every** store; the work's error comes back unchanged; reads inside the unit see its writes and readers outside don't; a nested call joins and never begins; a stale append inside a unit rolls back its other writes; two racing units on one stream let exactly one win. A provider without units skips the suite (`t.Skip`)
- [x] Concurrency: four appenders plus a reader looping `LoadAll` with a cursor (IDs deliberately out of append order); the reader sees every event exactly once, in append order. Four writers retrying on conflict lose no update. 16 concurrent readers never fail and agree

#### Step 4.8: Provider contract and the local provider's run
Files: `tarotest/provider_contract.go`, `tarotest/run.go`, `local/contract_test.go`, `README.md`, and `tarotest/run_test.go` (tests of the recorder and the suite list)
- [x] Provider: `ProviderType`, adapters share storage, `Initialize` can run again without losing data, buses (the strong one subscribable, an unknown transport rejected), a new unit per call that hasn't begun
- [x] `tarotest.RunAll(t, newProvider)` runs every suite as a named subtest, so a provider's test file is three lines. `tarotest.Suites()` lists them by name, and `tarotest.NewRecorder()` is a `T` that collects failures, for hosts without `go test`
- [x] The local provider passes every suite, also with its database's clock stopped. Mutations (cursor reads by ID instead of position; a rollback that commits) each fail a suite
- [x] README: package table with status

#### Step 4.9: Versioned saga records and compensation storage
Files (also edited: `saga_store_test.go` and `local/stores_test.go`, which save a saga twice): `saga_store.go`, `local/saga_store.go`, `tarotest/saga_store_contract.go`
- [x] Add `SagaRecord.Version` and `SagaSaveInput.ExpectedVersion`; zero means a new saga (P1). `SagaRecord` no longer embeds `SagaSaveInput`, so a record carries no stale `ExpectedVersion`; `SagaRecord.SaveInput()` returns it with `ExpectedVersion` set to its `Version`
- [x] Persist `SagaRecord.Compensations` and `SagaSaveInput.Compensations` separately from `State`, as step names ordered oldest first (P7).
- [x] Reject stale saves with `OPTIMISTIC_CONCURRENCY` (`SagaVersionConflict`) and `sagaType`, `sagaId`, expected version, and actual version. `SagaRecord.Saved` states the check and returns the conflict. `Complete` and `Fail` increment the version when they change the saga (P1).
- [x] Contract tests prove stale saves conflict without overwriting the winner and every successful save increments once: a stale save, a new saga over an existing one, a versioned save of a missing one, a save after `Fail`, eight racing saves from one version, and compensations round-tripping and popping

#### Step 4.10: Idempotency result storage
Files (also edited: `tarotest/unit_of_work_contract.go` and `local/stores_test.go`, which mark commands): `idempotency.go`, `local/idempotency.go`, `tarotest/idempotency_contract.go`
- [x] `MarkProcessed` stores the result (`json.RawMessage`); add `GetResult(ctx, commandID)` (P5). `ProcessedCommand.Result` carries it in `List`. The result is opaque here; Step 6.1 gives it the §4.2 type. Marking twice keeps the first result
- [x] Contract tests cover result round-trip (compared as JSON, so a JSONB column may reformat it), a command that emits no events (an empty `events` list, not null), and cleanup deleting results with their marks.

#### Steps 4.11 and 4.12: dropped (P6)
Nothing to do: spec v2.0.0 has no tenant, because tenancy belongs to the application, not the framework. The steps keep their numbers so that Step 4.13 keeps its own.

#### Step 4.13: Spec case list
Files: `tarotest/cases.go`, `tarotest/run.go`, `tarotest/cases_test.go`
- [x] Read `spec/cases/cases.json` with `encoding/json` (`ReadCaseList`). The list is read from the working tree at test time, never embedded: the go command leaves submodules out of a module's zip, so an embedded list would break consumers' builds
- [x] A test names its cases by passing their IDs to `t.Run` as its name (several separated by spaces), on a `*testing.T` or a `tarotest.T`, or to a suite's helper that calls `t.Run` (the scan takes the first argument of any call when that string literal holds case IDs and nothing else). A word counts as a case ID only when its area is one of the list's areas
- [x] `RunAll` ends with a `Cases` subtest: it finds the list above the working directory, parses every Go file of the repository (all modules; `spec/`, `testdata` and hidden directories skipped) for those IDs, and fails if a test names a case absent from the list, or a listed case has no test. The Go port offers every `only` scope (`sequencer`, `wake-up-bus`), so every case applies. Inside workerd, with no list to find, it logs and passes
- [x] A case not yet tested is pending, listed in `tarotest/cases.go` under the step that will test it. A pending case that gains a test fails the check until the step takes it out of the list, so the list only shrinks. Every step that tests a listed case names it and removes it from the pending list
- [x] `CheckCases` is the comparison of the spec's `cases/check.py`, exported for hosts that collect IDs another way
- [x] Tests: the real list reads, the repository passes the check, the comparison's four failures, ID detection, the source scan (what counts as a `Run` call, the skipped directories), finding the list upwards. Mutation: removing a pending case fails `local`'s `TestContract/Cases`

#### Step 4.14: Spec v2 error codes
Files: `error_codes.go`, `errors_test.go`, `tarotest/cases.go`
- [x] Add `SAGA_EVENT_EARLY` (concurrency, so retryable; P9, P19) and `SAGA_STEPS_UNDECLARED` (configuration; P9): §22.2 has 53 codes, in its order (20 / 3 / 18 / 12). Their constructors with context come with their first use (Steps 7.4 and 9.2)
- [x] Move `COMMAND_ALREADY_PROCESSED` from concurrency to domain, so it is no longer retryable (P5)
- [x] Tests: the code count per category, both new codes' categories, and `COMMAND_ALREADY_PROCESSED` not retryable
- [x] The tests are named `errors.categories` and `errors.unknown-error-retried`, which leave the pending list (`tarotest/cases.go`, this step's third file)

#### Step 4.15: Load events by ID
Files: `event_store_adapter.go`, `local/event_store.go`, `tarotest/event_store_contract.go`, `tarotest/cases.go`
- [x] `EventStoreAdapter.LoadByIDs(ctx, []UUID) ([]SerializedEvent, error)` (§3.2), for dead-letter replay (§21.2) and the SQS wake-up (§24.4.3). Events come back in the order the IDs were given, one per ID (an ID given twice returns its event twice, which an SQL adapter gets by reordering its rows in Go); an ID with no event is skipped
- [x] Contract tests: the given order (not append order), a missing ID, an empty list, the same ID twice, every field round-trips, a deleted stream's events are gone
- [x] The test is named `event-store.load-by-ids`, which leaves the pending list

#### Step 4.16: Name the cases the existing tests cover
Files: `tarotest/event_store_contract.go`, `tarotest/saga_store_contract.go`, `tarotest/snapshot_contract.go`, `tarotest/idempotency_contract.go`, `tarotest/cases.go`; then `tarotest/dead_letter_contract.go`, `tarotest/unit_of_work_contract.go`, `envelope_test.go`, `aggregate_test.go`, `tarotest/cases.go` (two commits of five files)
- [x] Rename (or wrap in a `t.Run`) the subtests that already test the cases pending for Step 4.16, so each carries its case ID. Read each case's summary first: where an existing test covers less than the summary asks, add what is missing
- [x] `event-store.positions-follow-versions` and `event-store.load-stream-after-event` may need new cases; `unit-of-work.reads-own-writes` needs the saga load inside a unit to return the unit's save and the next save to expect its version
- [x] Take each named case out of the pending list. Stream versions aren't on `SerializedEvent`, so `positions-follow-versions` checks that reads by position give a stream's events in their `LoadStream` order, with IDs sorting against it

#### Step 4.17: Versioned saga fail
Files (also edited: `local/stores_test.go`, which calls `Fail`): `saga_store.go`, `local/saga_store.go`, `tarotest/saga_store_contract.go`, `tarotest/cases.go`
- [x] `SagaStoreAdapter.Fail` takes an expected version (§9.1: `fail(sagaType, sagaId, reason, expectedVersion?)`); zero means unversioned. A versioned fail on a saga at another version is `OPTIMISTIC_CONCURRENCY` and leaves it unchanged (P11; the timeout scheduler of Step 8.4 uses it). Like a versioned save, a missing saga is at version 0, so it conflicts too; at the expected version a saga already terminal is left as it is
- [x] Contract test `saga-store.versioned-fail-conflicts`, out of the pending list

#### Step 4.18: Lease store
Files (also edited: `tarotest/run.go`, which adds the suite to `Suites()`; `tarotest/run_test.go`, which counts the suites; and `local/provider.go`): `lease_store.go`, `local/lease_store.go`, `tarotest/lease_contract.go`, `tarotest/cases.go`
- [x] `LeaseStore` (§24.4.2): `Acquire(ctx, name, holder, ttl) (bool, error)`, `Renew(ctx, name, holder, ttl) (bool, error)`, `Release(ctx, name, holder) error`. The doc comments pin down the rules: `Acquire` succeeds on a free or expired lease, and for the holder already holding it, where it extends the lease; `Renew` returns `false` once another holder has taken the lease; `Release` by anyone but the holder changes nothing. A lease saves duplicate work but is not a lock: each leased job must stay correct when two runs overlap after a lease expires
- [x] An optional `LeaseProvider` interface (`CreateLeaseStore() (LeaseStore, error)`), so `Provider` is unchanged and a provider without leases skips the suite, as the unit of work suite does. Expiry is measured on the provider's clock (`ClockProvider`), so tests can drive it with `ManualClock`
- [x] `local.LeaseStore` in its own table, on the database's clock; `local.Provider` implements `LeaseProvider`
- [x] `LeaseContract` with the five cases, each named by its ID: `leases.acquire-free`, `leases.acquire-held-refused`, `leases.acquire-expired`, `leases.renew-lost`, `leases.release`. It needs a provider whose clock the suite can move; where it can't (no `ClockProvider` with a settable clock), the expiry cases wait out a short TTL instead. Beyond the five: racing acquires (exactly one wins) and argument checks (an empty name or holder, or a TTL that isn't positive, is `INVALID_CONFIGURATION`). A lease is held up to and including its expiry, as the spec's SQL (`expires_at < now`) has it, and `Renew` keeps an expired lease that nobody took
- [x] The five cases leave the pending list

### Phase 5: Event sourcing (§3.3–3.4, §6, §7)

#### Step 5.1: Event registry and upcasters
Files: `event_registry.go`, `event_registry_test.go`
- [x] `RegisterEvent[E](registry)` at the event's version. A pointer or interface type, an empty name or an empty version is `INVALID_CONFIGURATION`; a second registration of the same name is `DUPLICATE_EVENT_REGISTRATION`, naming both Go types
- [x] `RegisterUpcaster(name, from, to, Upcaster)`, where `Upcaster` is `func(json.RawMessage) (json.RawMessage, error)`, in any order relative to `RegisterEvent`. Upcasters apply one step at a time up to the registered version, and stop there even if the chain goes on; a gap, or a stored version newer than the registered one, is `EVENT_VERSION_MISMATCH`. An upcaster from `v` to `v`, a second one from the same version, one that would close a loop, a nil function or an empty argument is `INVALID_CONFIGURATION`
- [x] `Deserialize(SerializedEvent) (DomainEvent, error)`: an unknown type is `UNKNOWN_EVENT_TYPE`, and a JSON failure or an upcaster's error is `SERIALIZATION_ERROR` (the upcaster's error stays the cause)
- [x] `Knows(name, version)` (an empty version matches any), `RegisteredVersion(name)` and `Names()` (alphabetical). Safe for concurrent reads after build
- [x] Tests: the v1.0.0 → v1.1.0 → v1.2.0 chain (upcasters registered out of order), a missing step, a newer stored version, an unknown type, a JSON failure (also after an upcaster), an upcaster error, a duplicate, invalid upcasters

#### Step 5.2: EventStore wrapper
Files: `event_store.go`, `event_store_test.go`
- [x] `EventStore` wraps an adapter and a registry. It refuses to append an event whose type isn't registered (`UNKNOWN_EVENT_TYPE`) or is registered at another version (`EVENT_VERSION_MISMATCH`). Every event is checked and serialized before the adapter is called, so one bad event stores none
- [x] Every load method deserializes through the registry. An unreadable event fails the whole load, with `streamId` (or `correlationId`) added. Subscriptions and raw reads go through `Adapter()`, so catch-up can skip one unreadable event (Step 8.1)
- [x] Tests on the local provider (`package tarodomain_test`): typed round trip with envelopes; `$all`, category and correlation reads; unknown type, old version and unserializable payload refused with nothing stored; events an older build stored upcast on read; two goroutines appending, one conflicting

#### Step 5.3: Repositories
Files (also edited: `tarotest/cases.go`, which takes `repository.snapshot-failure-falls-back` out of the pending list): `repository.go`, `event_sourced_repository.go`, `state_repository.go`, `repository_test.go`
- [x] `Repository[A]`: `Load(ctx, id)` (`AGGREGATE_NOT_FOUND`), `LoadOrNil(ctx, id) (A, bool, error)`, `Save(ctx, aggregate)`, `Exists(ctx, id)`
- [x] `NewEventSourcedRepository(eventStore, bus, factory)`, with options `WithSnapshots(store, every)`, `OnSnapshotError(hook)`, `OnPublishError(hook)`. Load follows §6.2: a snapshot that fails to load or restore goes to the hook and falls back to full replay, and the aggregate gets the execution context of the `ctx`
- [x] Save: append at `CommittedVersion()`, then `PublishAll`, then `MarkChangesAsCommitted`, then snapshot (non-critical) when the save crosses a multiple of `every`. A publish failure fails the save only inside a unit of work (design table)
- [x] `StateRepository[A]` (user-implemented) and `StateStoredRepository[A]`, which wraps it with a bus. `NewStateStoredRepository(aggregateType, state, bus, options...)` takes the type, so `AGGREGATE_NOT_FOUND` can name it without an aggregate; `Exists` uses the optional `StateExister`, else a load. Hooks get an `*Error` (`SNAPSHOT_LOAD_FAILED`, `SNAPSHOT_SAVE_FAILED`, `EVENT_PUBLISH_FAILED`) with the aggregate in its context and the failure as its cause; by default they log a warning with `slog`
- [x] Tests: not found, the published events are the appended ones, the crossing-a-multiple rule, snapshot plus tail replay (a doctored snapshot proves only the tail was replayed), fallback after a snapshot failure, a concurrent save conflicts and keeps its events, a publish failure outside a unit (reported) and inside one (rolled back); state-stored save, load, conflict. Mutations (exact multiple instead of crossing; always swallowing publish errors) each fail a test

### Phase 6: Commands and pipelines (§4, §11, §14, §16)

#### Step 6.1: Handlers, registry and results
Files: `command_handler.go`, `command_registry.go`, `command_result.go`, `command_registry_test.go`
- [x] `CommandHandler[C]`: `Handle(ctx, CommandMessage[C]) error`, and `CommandHandlerFunc[C]`
- [x] `CommandContext`: the pipeline's consistency and event bus. `RepositoryFor[A](commandContext)` for registered aggregates (`AGGREGATE_NOT_REGISTERED` otherwise), through a `RepositoryRegistry` of factories from the pipeline's bus to a `Repository[A]` (`RegisterRepository[A]`; a second one for `A` is `INVALID_CONFIGURATION`)
- [x] `CommandRegistry`: `RegisterCommand[C](registry, factory, options...)` by name, with an optional consistency override (`CommandConsistency`) and handler name for the mark (`CommandHandlerName`, default the command name); a second handler for a command is `INVALID_CONFIGURATION`. `Resolve` returns a `CommandRegistration`, whose `Handle` makes a fresh handler per call; `Deserialize(SerializedCommand) (AnyCommand, error)` (§4.3). An unknown command is `COMMAND_HANDLER_NOT_REGISTERED`, and data that doesn't fit is `COMMAND_VALIDATION`
- [x] `CommandDispatchResult { Status (CommandProcessed | CommandDuplicate, the spec's `processed` / `duplicate`), CommandID, Events []EventRef }` and `BatchDispatchResult { Outcomes, Skipped }` (`Skipped` holds the IDs of the commands not run)
- [x] Give `CommandDispatchResult` a stored representation containing the command ID and each event's ID, type, stream, and version; store it with the idempotency mark and return it for duplicates (P5). `Stored().Encode()` writes it; `DuplicateOf(commandID, stored)` answers a repeat
- [x] Tests: registration, duplicate, unknown command, deserialize, a pointer command type is rejected

#### Step 6.2: ConcurrencyChecker
Files: `concurrency_checker.go`, `concurrency_checker_test.go`
- [x] `Check(expected, actual, streamID)`, `WithRetry(ctx, op)`, `ComputeDelay(attempt)` (attempt counts from 0, like `Backoff.Delay`)
- [x] Defaults: 3 retries after 10 / 20 / 40 ms, ±10% jitter, capped at 1 s. Only `OPTIMISTIC_CONCURRENCY` is retried (`IsConcurrencyConflict`; never a cancellation), and the last conflict comes back unchanged. An `OnConcurrencyRetry` hook; options `ConcurrencyRetries`, `ConcurrencyBackoff`, `ConcurrencyRandom`. The sleeper is a required argument (`NewConcurrencyChecker` panics on nil)
- [x] Inside an active unit of work `WithRetry` runs the operation once and returns its error unchanged (§11.5, P16), so only the outermost call retries
- [x] Tests with `RecordingSleeper`: the delays, giving up after 3 retries, domain and infrastructure errors aren't retried, zero retries, the hook, a cancelled `ctx` stops the loop, a nested `WithRetry` inside a unit hands its conflict to the outer one

#### Step 6.3: Pipelines and dispatcher
Files (also edited: `unit_of_work.go` for `AfterCommit`, with its test in `unit_of_work_test.go`; `repository.go`, `event_sourced_repository.go` and `state_repository.go` for `RecordSavedEvents`): `pipeline.go`, `dispatcher.go`
- [x] One `CommandPipeline` type for both modes (§11.1–11.2), built by `NewCommandPipeline(PipelineConfig{Consistency, Bus, Commands, Repositories, Idempotency, NewUnit, Checker, OnPublishError})`. Strong: retry → unit of work → idempotency check → execution context for the command → fresh handler → `Handle` → mark processed, all in one unit (strong without `NewUnit` is `INVALID_CONFIGURATION`). Eventual: the same, in a unit when `NewUnit` gives one, so append and mark commit together (P3); without one, two writes (§A). Inside an active unit it joins and doesn't retry on its own. The idempotency check runs inside the unit, so a nested command sees marks written earlier in the same unit
- [x] The eventual bus is wrapped per attempt so that, inside a unit, `PublishAll` schedules the publish with `AfterCommit(ctx, fn)` (new in `unit_of_work.go`: `ExecuteInUnit` runs the scheduled functions after the outermost commit and drops them on rollback). A failed publish after the commit goes to `OnPublishError` (default: a slog warning); catch-up delivers. Outside a unit begun by `ExecuteInUnit` it publishes at once
- [x] A command already processed returns `Duplicate` without running the handler. Idempotency is checked again on every attempt
- [x] `Events` in the result come from a recorder in the `ctx`, fresh for each attempt (a failed attempt reports nothing) and for each nested command (its events aren't the outer command's): the repositories call the exported `RecordSavedEvents(ctx, streamID, before, events)` after each append, which hand-written repositories can call too. This replaces the bus wrapper, which can't know streams and versions. A duplicate restores the first dispatch result, including events (P5)
- [x] Mark races (§11.2, §14.1): `MarkProcessed` keeps the first mark, so the pipeline reads the mark back; one that isn't its own result, or `COMMAND_ALREADY_PROCESSED` from the store or the commit, rolls the attempt back and answers `Duplicate` from the stored result. A nested command's repeat goes up unchanged, and the outer command answers with it only if its own ID is marked
- [x] `CommandDispatcher`: `NewCommandDispatcher(defaultMode, strong, eventual)` (the default mode's pipeline is required; both pipelines share one registry); routes by the registration's consistency, else the default (§11.3); `Dispatch(ctx, command)`, `DispatchAll(ctx, commands, continueOnError)`, `CanDispatch`, `Resolve` (registration and pipeline)
- [x] A command dispatched inside an active unit joins it without beginning, committing, or rolling back its own unit (P15). Every strong command's mark, nested or not, is written in the same unit as its events (P17).
- [x] No retry happens inside an active unit: conflicts in nested commands or versioned saga saves propagate to the outermost retry, which reruns the whole attempt (P16).
- [x] In an active unit, a saga handler saves its saga and idempotency mark before dispatching follow-up commands, and same-transaction reads observe that save (P18). The pipeline side holds (a nested dispatch reads through the unit, and the local unit reads its own writes); the saga side landed in Step 7.4
- Behaviour tests come with Step 6.4

#### Step 6.4: Pipeline tests
Files (also edited: `tarotest/cases.go`, which takes the step's twelve cases out of the pending list): `bank_fixture_test.go`, `pipeline_test.go`
- [x] Shared fixture domain (`package tarodomain_test`): a small bank (account aggregate, `OpenAccount` and `Deposit`) and a harness that wires the local provider, a strong bus with a read model, a failing-on-demand eventual bus, both pipelines and the dispatcher. The read model's write is a processed-event mark in the provider's database, so it commits with the command; a hand-written two-step saga stands in for Phase 7's; an idempotency wrapper hides a check, or fails or crashes a mark. A conflict is a rival save of the same account between the attempt's load and its save
- [x] A forced conflict is retried and then succeeds, in both modes; giving up after 3 retries; a domain error isn't retried (`pipeline.retry-on-conflict`, `pipeline.no-retry-on-domain-error`)
- [x] Strong mode: a failing projection rolls back the events, the projection's own write and the idempotency record, and the same command runs once the projection recovers (`pipeline.strong-all-or-nothing`)
- [x] A duplicate command ID is a no-op in both modes (`pipeline.repeat-answers-duplicate`); a mark that loses the race rolls back and answers duplicate (`pipeline.mark-race-is-duplicate`). The local database runs one unit at a time, so the race is staged by hiding the second run's check, as if it checked before the first run committed
- [x] Eventual mode: the append survives a failing bus, and the result still reports the stored events; nothing is sent inside the unit or for a rolled-back attempt (`pipeline.eventual-publish-after-commit`); a failed mark leaves no append (`pipeline.eventual-one-write`). `replay.p3-crash-between-append-and-mark` runs its three variants, a crash being a panic in the bus (after the commit) or in the mark (before it); the handler runs once. One catch-up pass then delivers the stored event (added with Step 8.1)
- [x] A duplicate returns the original result, including the first attempt's events (`replay.p5-retry-after-lost-answer`)
- [x] A two-step strong saga finishes in one dispatch; same-unit reads see the first versioned save (P18)
- [x] The three `NestedStrong` scenarios as contract cases (`pipeline.nested-joins-unit-of-work`, `pipeline.nested-conflict-reruns-outer`, `pipeline.nested-mark-in-unit`; P15–P17). Their replay cases (`replay.p15`–`p17`, and `p18`) stay pending for Step 8.7, with the real saga handler
- [x] A consistency override routes a command to the other pipeline; an unknown command has no handler; `DispatchAll` with and without `continueOnError`
- [x] Mutations (no unit of work in strong mode; no idempotency check) each fail tests

### Phase 7: Projections and sagas (§12, §13, §17)

#### Step 7.1: Projections
Files: `projection.go`, `shard_projection.go`, `projection_test.go`
- [x] `Projection` interface: `Name()`, `Routes(*ProjectionRoutes)`, and optional `InstanceID(DomainEvent) string`, `OnRebuildStart(ctx)`, `OnRebuildComplete(ctx)`
- [x] `On(routes, handler)` for `func(ctx, Recorded[E]) error`. A second route for the same event is `INVALID_CONFIGURATION`, reported by `NewProjectionHandler`
- [x] `ProjectionHandler` implements `EventHandler` (§12.1): skip if processed; route by name; an unknown event is marked processed and reported to an `OnUnhandled` hook; a failed event is not marked
- [x] `ShardProjection`: FNV-1a 32-bit (`hash/fnv`) of the shard key modulo the shard count. The handler is named `<name>-shard-<i>` and records events under the projection name with the shard as instance (§12.3)
- [x] Tests (on a fake `ProcessedEventStore`): a redelivered event is skipped, an unknown event is marked and reported, a failed event isn't marked and runs again, a duplicate route, FNV-1a reference vectors, each event is handled by exactly its shard, zero shards is rejected

#### Step 7.2: Saga state machine and compensations
Files: `saga_state_machine.go`, `compensation.go`, `saga_state_machine_test.go`, `compensation_test.go`
- [x] `SagaState` (`SagaInitial`, `SagaStateRunning`, … mapping to `SagaStatus`), `HandlerKind` (`HandlerStartsWhen`, …, since the bare names belong to Step 7.3's generic functions), and `Transition(from, kind) (SagaTransition, error)`, whose `Late` field marks held (P13) and undone (P14) late steps, for every §13.2 row. `Compensating` + `startsWhen`, which the table leaves out, is `INVALID_SAGA_TRANSITION`
- [x] `CompensationStack`: a stack of names with `Push`, `Pop` and `TakeAll` (LIFO), `Peek`, `Len` and `Names` (oldest first), serializable as a JSON array. `Pop` returns a `CompensationEntry` with the entry's position, for P8's IDs. The factories live in the route table and run at compensation time
- [x] Tests: every state × kind cell, LIFO order, JSON round trip
- [x] While `Compensating`, `continueWhen` registers that step's compensation and dispatches no forward command; `completedWhen` does not complete the saga (P13). The table side is `Transition`'s `LateHeld`; the handler side is `SagaInstance.Handle` (Step 7.3)

#### Step 7.3: Process manager
Files (also edited: `uuid.go`, whose `DerivedUUIDv7` now hashes the text `"<seed>/<index>"` so the spec's test vectors hold; `tarotest/cases.go`, which takes the step's four cases out of the pending list): `process_manager.go`, `process_manager_test.go`
- [x] `ProcessManager[S]` interface: `SagaType() string` and `Routes(*SagaRoutes[S])`. `S` is the JSON-serializable state
- [x] `StartsWhen`, `ContinueWhen`, `CompensateWhen`, `CompletedWhen` and `DefineCompensation` on `*SagaRoutes[S]`, plus `r.Steps(...)` and `r.EarlyEventWindow(d)` (default 15 minutes), pulled forward from Step 7.4. The step routes take the step they report on, which gives `stepOf`. Priority is completed > compensate > continue > starts. `NewSagaDefinition` rejects a duplicate handler (same kind and event), one event on two steps, and a saga without `StartsWhen` (`INVALID_CONFIGURATION`), and missing or unknown steps (`SAGA_STEPS_UNDECLARED`; `SagaTimeout` needs none). Wiring that into the build is Step 9.2
- [x] `SagaCtx[S]`: the state (`c.State`), `RegisterCompensation(name)` (an unknown name fails the handling with `INVALID_CONFIGURATION`), `Compensations()` and `SetFailureReason`. It has no `PopCompensation`: the framework pops (design table), so the plan's `CompensationCommands()` / `PopCompensation()` on the context became `SagaInstance.PopCompensation(cause)`
- [x] `SagaInstance[S]` (from `SagaDefinition.New` or `Restore`): saga ID, state, status, current step, failure reason, compensations, version, started-at. `Handle(DomainEvent) ([]AnyCommand, error)` follows §13.1 and leaves the saga unchanged on an error: the commands carry the saga ID as correlation, the event as cause, its metadata, and its `OccurredAt` as timestamp, with IDs from `SagaCommandID`. A late step held (P13) keeps the registered entry and returns no commands; a late step undone (P14) returns only its compensation's commands and changes nothing
- [x] `ToSaveInput()` and `Restore(SagaRecord)` store the state as `S`'s JSON and the compensation names apart, in `SagaSaveInput.Compensations`, as §9.2 says (not inside the state, as the Rust port does)
- [x] Restore retains the record version and `ToSaveInput` passes it as `ExpectedVersion` (P1). `MarkSaved` moves it on after a save
- [x] Save the compensation stack with the saga as oldest-first step names; pop and save one entry at a time, and mark the saga `FAILED` in the same save when the stack empties (P7). `PopCompensation` fails the saga when the pop empties the stack or the stack was empty; the failure reason is set when compensation begins
- [x] Derive compensation command IDs from saga type, saga ID, stack-entry position, and step name, not from the handled event (P8)
- [x] Tests: the three §2.2 vectors (`ids.saga-command-vector`, `ids.compensation-command-vector`, `ids.late-step-command-vector`), derived IDs and envelope (`ids.saga-command-id-replaced`), the state machine through `Handle`, a save/restore round trip, compensation one entry at a time and resumed, late steps held and undone, priority, definition checks

#### Step 7.4: Saga event handler
Files: `saga_event_handler.go`
- [x] `NewSagaEventHandler(definition, SagaEventHandlerConfig{Sagas, Processed, DeadLetters, Dispatch, NewUnit, Checker})`, named after the saga type; `DispatchSagaCommandsThrough(dispatcher)` and `DiscardSagaCommands` are the two dispatches. Only a `RUNNING` saga has early events: once compensating or failed, a later step's event is a late step (P13, P14). The `SagaTimeout` claim (P12) lands with Step 8.4
- [x] The §13.3 flow, steps 1–9. Commands go through a `SagaCommandDispatch` function, so the rebuilder can pass one that discards them
- [x] An event for a completed or failed saga is recorded and skipped, not an error. An event a running saga has no handler for is skipped without saving, so it doesn't push back the timeout
- [x] Per-saga mailbox carried in the `ctx` (design table). Events that wait in the mailbox are dropped if the saga's handling fails: the failure reaches the publisher, which retries or leaves them to catch-up
- [x] On a version-conflict save, reload and handle the event through `ConcurrencyChecker`; in strong mode propagate the conflict to the enclosing command for its whole-unit retry (P1).
- [x] Require each saga type to declare its steps and `stepOf` (declared in the route table since Step 7.3). An event for a step after the next expected one returns retryable `SAGA_EVENT_EARLY`, writes nothing, and is not marked. Build validation reports `SAGA_STEPS_UNDECLARED` if declared steps or handled-event mappings are missing (P9).
- [x] An early event older than `earlyEventWindow` (15 minutes by default, measured from `OccurredAt`) is dead-lettered with `SAGA_EVENT_EARLY` and acknowledged but left unmarked; catch-up can later replay it after the saga advances (P19).
- [x] Save the saga and processed-event mark as one write; a duplicate mark key means acknowledge as a repeat (P10).
- [x] For a `Failed` saga, a late `continueWhen` or `completedWhen` event dispatches only that step's compensation; the saga remains failed. Derive undo command IDs as `<sagaType>/<sagaId>/late/<stepName>/<index>` and match the spec test vector (P14).
- Behaviour tests come with Step 7.5

#### Step 7.5: Projection and saga tests
Files (also edited: `tarotest/cases.go`, which takes the step's cases, and `replay.p1` and `replay.p2` from Step 8.7, out of the pending list): `bank_fixture_test.go`, `transfer_fixture_test.go`, `projection_integration_test.go`, `saga_test.go`
- [x] Fixtures: the bank gains `Withdraw` (raising `WithdrawalRejected` when funds are short), `CloseAccount` (a deposit to a closed account raises `DepositRejected`) and `AdjustBalance`, which compensations use; `transfer_fixture_test.go` has the `MoneyTransfer` aggregate and `TransferSaga` (debit, credit, confirm; a flagged transfer is rejected at confirm); the harness wires the saga on the strong bus, delivers queued events to it in eventual mode, and has a crash switch that fails a saga dispatch after its commands commit
- [x] Projections: a redelivered event is skipped, an unknown event is marked, a failing handler is not marked, shards split deterministically
- [x] TransferSaga end to end in both modes: happy path; one- and two-step compensation in reverse order; a rejected first step; a redelivered event is skipped; a crash between the withdrawal commit and the saga save moves the money only once; a strong-mode rollback of the whole saga
- [x] Every transition of §13.2 through the handler (`saga.state-machine`), and the other saga cases on a rig: one `SagaEventHandler` on the local provider's stores behind spies, with a manual clock and a dispatch that only records
- [x] Replay `replay.p1-two-events-one-saga` and `replay.p2-crash-after-dispatch` in both consistency modes (P1, P2). In strong mode the P2 crash rolls back the starting event too, so the rerun's commands are new, and the money still moves once
- [x] Mutation: without the mailbox, the strong-mode TransferSaga tests fail

### Phase 8: Catch-up and operations (§18–21, §28.3)

#### Step 8.1: Subscriptions and cron dispatcher
Files (also edited: `tarotest/cases.go`, which takes the step's four cases, and `replay.p4-commit-out-of-id-order` from Step 8.7, out of the pending list; `pipeline_test.go`, whose P3 replay gains its catch-up pass): `subscription_manager.go`, `cron_dispatcher.go`, `catch_up_test.go`
- [x] `SubscriptionManager` (§18.2), including `GetLagReport(countLimit)`. `Register` of a name on another stream is `INVALID_CONFIGURATION`
- [x] `CronDispatcher`: `Register(handler, stream)`, `CatchUp(ctx, name) CatchUpResult { Processed, DeadLettered, HasMore, Failed }`, `RunAll(ctx)`. `HasMore` is exact (it reads one event past the batch)
- [x] It reads raw events and deserializes them one at a time, so an unreadable event is dead-lettered instead of blocking the batch
- [x] A retryable error stops the subscription until the next run and counts an attempt. A non-retryable one is dead-lettered and the cursor moves past it. A failed dead-letter write stops the run, so the cursor stays put. A cancelled `ctx` stops the run without counting an attempt
- [x] Options: units of work (each event's handler and cursor move commit together), `MaxAttempts(n)`, `BatchSize(n)` (default 100). They are `CatchUpUnitsOfWork(newUnit)`, `CatchUpMaxAttempts(n)` and `CatchUpBatchSize(n)`, so the names stay free for the retry policy and the rebuilders. A retryable stop is reported in `CatchUpResult` (`Failed`, `FailedEventID`, `Err`), not returned; the returned error is for a pass that couldn't go on
- [x] Tests on the local provider: batches and `HasMore`, a category stream, a retryable stop and resume, a non-retryable skip, `MaxAttempts`, an unreadable event, units of work, lag report, cancellation. Mutations (unreadable events left to their category; no unit of work) each fail a test. The position test also replays `replay.p4-commit-out-of-id-order`

#### Step 8.2: Backpressure
Files: `backpressure.go`, `backpressure_test.go`
- [x] `BackpressureController` (§18.4): one batch from each subscription in turn (name order), a time budget (default 25 s), an event budget (default 10 000), passes per subscription (default 100), a throttle after batches that leave more, and an `OnProgress` callback. The options are `BackpressureMaxDuration`, `BackpressureMaxEvents`, `BackpressureMaxPasses`, `BackpressureThrottle` (default none), `BackpressureSleeper` and `OnBackpressureProgress`. Time is read from the `ctx`'s clock (`Now`). The budgets are checked between batches, so a run can pass them by one batch
- [x] Progress reports the batch, the run's events, elapsed time and rate, and the subscriptions still in the rotation. The remaining events of the batch's subscription are counted only with `BackpressureCountRemaining(limit)`, since that costs a read per batch
- [x] A subscription leaves the rotation when it catches up, fails or reaches its pass limit. `StopReason`: `Completed`, `TimeBudget`, `EventBudget`, `PassLimit`, plus `Cancelled` for a cancelled `ctx`. A subscription whose `CatchUp` returns an error leaves with the error in its line, and `Run` returns the joined errors
- [x] Tests with `ManualClock` and `RecordingSleeper`: each budget stops the run, round-robin order, the pass limit and resuming, the throttle, progress, a failing subscription leaves the rotation, an erroring pass, cancellation. Mutations (no pass limit; draining one subscription before the next) each fail a test

#### Step 8.3: Retry policy and dead-letter writer
Files: `retry_policy.go`, `dead_letter_writer.go`, `retry_policy_test.go`, `dead_letter_writer_test.go`
- [x] `RetryPolicy` (§21.3): 3 retries after 100 / 200 / 400 ms with ±10% jitter, only for retryable errors. `Run` also returns the attempt count. Options: `RetryLimit`, `RetryBackoff`, `RetryRandom`, `RetrySleeper` (default `TimerSleeper`) and `OnRetry`. Like `ConcurrencyChecker.WithRetry`, it runs the operation once inside an active unit of work (P16)
- [x] `DeadLetterWriter.ExecuteWithRetry` (§21.2) dead-letters after the last attempt, or at once for a non-retryable error, and returns the operation's error. If the dead-letter write also fails, it returns a `DEAD_LETTER` error with `originalError` in its context, so the caller doesn't ack
- [x] The cron dispatcher (Step 8.1) keeps its own dead-letter path: its write and the cursor move past the event commit together in one unit of work, which the writer doesn't do, so `cron_dispatcher.go` is unchanged
- [x] Tests: the delays, a non-retryable error returned at once, success after a transient failure, jitter bounds, cancellation is neither retried nor dead-lettered; the writer's entries, a failed write. Mutations (cancellation dead-lettered; retrying inside a unit) each fail a test

#### Step 8.4: Saga timeouts

Files: `saga_timeout.go`, `saga_timeout_test.go`, `saga_event_handler.go`, `process_manager.go` (the compensation window), `error_codes.go` (with its count in `errors_test.go`). More than five, because P20 (spec S2.19) landed in this step; `tarotest/cases.go` and `tarotest/cases_test.go` follow the v2.1.1 case list

- [x] `SagaTimeout` event (`SagaType`, `SagaID`, `LastStep`, and `SagaVersion`, which spec v2 adds for the claim) with the saga ID as correlation ID, and its ID and timestamp derived from the saga's type, ID and `UpdatedAt` (`SagaTimeoutEventID`: `"<sagaType>/<sagaId>/timeout/<updatedAt ms>"`, index 0, at `UpdatedAt`; `NewSagaTimeoutEvent(record)`), so a run that is retried dispatches the same command IDs. It is never stored, so it isn't registered
- [x] `SagaTimeoutScheduler[S]`, one per saga type with its own timeout (§19.3): `Run(ctx) TimeoutRun { Examined, Handled, Failed, Stuck, RetryLater, Dropped }`, with options `SagaTimeoutBatchSize(n)` (default 100) and `OnSagaTimeoutError` (default `slog`). `Dropped` counts the sagas that moved on after the query (a conflict, or an ended saga). A `RUNNING` saga with a `CompensateWhen` route for `SagaTimeout` gets the event through its handler; a `RUNNING` one without is failed with the reason `"timeout"`, a versioned `Fail` with the query's version, its stack left unrun (P1, P11)
- [x] Save a `RUNNING` saga as `COMPENSATING` before dispatching or popping compensation entries. A conflict drops it from this run (P12). In `SagaEventHandler`, a `SagaTimeout` skips the mark and the conflict retry; a saga not at `SagaVersion` is a conflict
- [x] A timed-out `COMPENSATING` saga resumes while `now − UpdatedAt` is under the saga type's compensation window: `r.CompensationWindow(d)`, default the longer of 24 hours and 2 × timeout (P20); `NewSagaTimeoutScheduler` refuses a window no longer than the timeout (`INVALID_CONFIGURATION`), and Step 9.2's build check reports it too. The handler resumes its stack from the version the query read, with no claim and without `compensateWhenSagaTimeout`, whether or not the saga type has that route, so the saga is saved only when an entry pops (§19.1 steps 2.2–2.5, §13.3)
- [x] A retryable error leaves the saga for the next run. Past the window, or on a non-retryable error, the scheduler reloads the saga; if it is still active it fails it with reason `compensation-stuck` at the reloaded version, keeps the unrun steps in `Compensations`, and writes a `SAGA_COMPENSATION_STUCK` dead letter in the same unit of work: the saga type as handler, `SagaTimeout` as event type, the `SagaTimeout`'s ID (a new one when the handler wasn't called), the error, and a `SagaCompensationStuck { sagaType, sagaId, steps }` payload. A conflict, or a saga that has ended, writes nothing (P20). The unit of work is required: `NewSagaTimeoutScheduler` refuses a handler without `NewUnit`, and a give-up that gets no unit writes nothing and reports `INVALID_CONFIGURATION`, so a crash can't leave a saga failed without its dead letter. `Run` itself refuses an active unit of work (`INVALID_CONFIGURATION`): it goes on after a saga fails, so a shared unit would commit a pop saved before its dispatch failed (P18)
- [x] `SagaEventHandler.ReplayCompensationStuck(ctx, entry)` (§21.2): runs the steps still on the stack, newest first, a versioned pop each, with the commands' IDs from their entries (P8); the saga stays `FAILED`. The entry is deleted on success and stays on failure. `DeadLetterWriter.Replay(id)`, which routes an entry to it, is Step 8.8
- [x] Tests on the saga rig, named for the v2.1.1 cases `timeout.resumes-compensating`, `timeout.resume-saves-only-on-pop`, `timeout.compensating-without-handler-resumed`, `timeout.gives-up-past-window`, `timeout.gives-up-on-fatal-error` and `timeout.give-up-leaves-moved-saga`; `ReplayCompensationStuck` on its own; giving up as one unit of work (a failing dead-letter write rolls the fail back; no unit, no write); also the event's envelope and ID, the claim first, a claim conflict, no route on a running saga, a retryable error, the window setting, cancellation during a handling, `Run` refusing an active unit, no mark for a `SagaTimeout`. `saga.compensation-window` is pending for Step 9.2 (it names `build()`), `replay.p20-stuck-compensation` for Step 8.7, and `dead-letters.replay-compensation-stuck` for Step 8.8 (it names `replay(id)` and the new error). The TransferSaga behaviour tests are in Step 8.7. Mutations (no claim; a claim on resume; give up at the query's version) each fail tests
- [x] Pin `spec/` to v2.1.1 (`57073db`; v2.1.0 at `f06f05d` brought S2.19, P20), and move the header's spec version and commit with it

#### Step 8.5: Rebuilders
Files: `projection_rebuilder.go`, `saga_rebuilder.go`, `cron_dispatcher.go`, `projection.go`
- [ ] `ProjectionRebuilder` (§20.1): `Rebuild`, `RebuildAll`, `RebuildShards`, with `RebuildOptions { ContinueOnError, ResetIdempotency, CallHooks, BatchSize, MaxPasses }`. By default a failing event stops the rebuild. Under `ContinueOnError` the cursor moves past the failed event without a dead letter and it is listed in `Skipped`
- [ ] `SagaRebuilder` (§20.2): `RebuildInstance`, `RebuildType` (finds sagas by scanning the raw log for their start events), `RebuildAll`, with a dispatch that discards commands
- [ ] Small additions to `cron_dispatcher.go` (a batch size per call) and `projection.go` (a fixed instance for a shard)
- [ ] Limits, in doc comments: `SagaTimeout` events aren't stored, so a timed-out saga comes back in the state its last stored event left it in
- [ ] Saga rebuild saves use the loaded record version (P1).

#### Step 8.6: Correlation trace
Files: `trace.go`, `trace_test.go`
- [ ] `CorrelationTrace.Trace` (raw events, so an unreadable one still shows), `BuildTree` and `FormatTree` (§28.3)
- [ ] The tree infers command nodes between events through `CausationID` and `CommandCausationID`. `BuildTree` returns a `CausationTree { Roots }`, since independent commands under one correlation ID have several roots. Cyclic data from a bad store doesn't loop
- [ ] Tests: a single chain, several roots, the saga chain, a cycle, the text form

#### Step 8.7: Operations tests
Files: `rebuild_test.go`, `timeout_integration_test.go`, `catch_up_test.go`, `transfer_fixture_test.go`
- [ ] A projection rebuilt in place, or fresh from the store, matches the live one after a transfer saga, in both modes; also shards, `RebuildAll`, `ContinueOnError`, `BatchSize` and `MaxPasses`, and no replay without `ResetIdempotency`
- [ ] A timed-out saga compensates (the refund runs), and resumes when it times out again; it gives up past the window or on a non-retryable error, with the unrun steps kept and a dead letter written; one without a timeout handler is failed; a crash while saving the compensating saga, followed by a retry, refunds only once
- [ ] A handler that keeps failing is dead-lettered after `MaxAttempts`
- [ ] Replay `replay.p20-stuck-compensation`: a compensation that keeps failing; every finished step is compensated or named in a `SAGA_COMPENSATION_STUCK` dead letter, the saga is `FAILED` once, and no resume saves the saga without popping an entry (`Timeout_bug_drop`, `Timeout_bug_reclaim`)
- [ ] Sagas are rebuilt as they were (completed, compensating) without new events or money moving
- [ ] The transfer saga traces as a single chain from the root command to `TransferCompleted`, in both modes
- [ ] Fixtures: `TransferSaga` gains a `SagaTimeout` route, and a `QuietSaga` has none
- [ ] Mutations (a compensating saga failed instead of resumed; no idempotency reset on rebuild) each fail tests

#### Step 8.8: Dead-letter replay

Files: `dead_letter_writer.go`, `dead_letter_replay_test.go`, `dead_letter_store.go`, `local/dead_letter.go`, `tarotest/dead_letter_contract.go`

- [ ] `DeadLetterStore.RecordFailure(ctx, id, errorCode, errorMessage)` (design table): replaces the entry's error code and message and adds one to `Attempts`, keeping its ID, event and `CreatedAt`. A missing ID is a no-op, as for `Delete`. The local provider implements it; the PostgreSQL and D1 adapters get it with their dead-letter stores (Steps A.5 and 11.5), through the contract
- [ ] `DeadLetterWriter.Replay(ctx, id)` (§21.2): loads the entry, loads its event from the event store by ID (`LoadByIDs`), deserializes it through the `EventRegistry`, and hands it to the handler named in the entry, as the queue consumer would. The writer takes the handlers it can route to by name
- [ ] A `SAGA_COMPENSATION_STUCK` entry has no stored event: it goes to the named saga handler's `ReplayCompensationStuck` (Step 8.4, P20)
- [ ] On success the entry is deleted; on failure it stays, with the new error (`RecordFailure`), in the same unit of work as the replay's writes when there is one. An unknown handler name is `INVALID_CONFIGURATION`, and a missing entry or event is reported, not skipped
- [ ] A handler's idempotency applies as usual, so replaying an event the handler has since marked is a repeat (§14.2); an early saga event dead-lettered after its window (P19) is handled once the step before it is saved
- [ ] Tests (`dead-letters.replay`, `dead-letters.replay-compensation-stuck`): a replayed projection event, a repeat, a failing replay keeps the entry under its ID with the new error and one more attempt, a stuck compensation routed to the saga handler, an unknown handler. The dead-letter contract gains `RecordFailure`: the error replaced, `Attempts` up by one, ID and `CreatedAt` kept, a missing ID a no-op

### Phase 9: DI, builder, validation, runtime and HTTP API (§23, §25, §26.1, §29)

#### Step 9.1: DI container
Files: `di.go`, `di_test.go`
- [ ] `Token[T]` and `Container` with `Bind`, `BindSingleton`, `BindTransient`, `BindScoped`, `BindInstance`, `Resolve`, `ResolveOrNone`, `Has` and `CreateScope` (§23.2)
- [ ] A singleton is created with the container it was bound on; scoped and transient values with the container they are resolved from
- [ ] `MISSING_DEPENDENCY`; `CIRCULAR_DEPENDENCY` with the path, detected across scopes
- [ ] No lock is held while a factory runs; a singleton raced by two goroutines keeps the first result
- [ ] Tests (with `-race`): every lifetime, singleton owner vs. scope, later bindings seen by scopes, interface-typed tokens, cycle path, a failed factory isn't cached

#### Step 9.2: Validation
Files: `validation.go`, `validation_test.go`
- [ ] `FrameworkValidator` (§29.1) reports every error at once in one `INVALID_CONFIGURATION`: duplicate aggregates, commands, sagas or projections; a state aggregate without a repository; a saga without `StartsWhen`; a projection that routes no event; a non-positive timeout; a handler for an unregistered event; `SnapshotEvery` on an aggregate that isn't a `Snapshotter`
- [ ] Return `SAGA_STEPS_UNDECLARED` when a saga has no declared steps or a handled event is missing from `stepOf` (P9).
- [ ] A saga type's compensation window no longer than its timeout is `INVALID_CONFIGURATION` (§13.1, §29.1, P20; `saga.compensation-window`)
- [ ] Warnings go to a callback: a saga that never completes, a `SagaTimeout` handler without a timeout
- [ ] `DispatchGuard` (§29.2): `ValidateCommand`, `ValidateEvent`, and `ValidateProjectionDispatch` in `Skip`, `Warn` or `Strict` mode (`MISSING_EVENT_HANDLER`)
- [ ] Tests: each rule alone, several problems reported together, the three guard modes

#### Step 9.3: Builder
Files: `builder.go`, `aggregate_config.go`
- [ ] The §25.1 DSL: `NewBuilder()`, `UseProvider`, `Consistency(mode, transport)`, `SnapshotEvery`, `Validation(mode)`, `SkipValidation`, plus `OnWarning` (default `slog`), `Concurrency`, `Clock`, `Sleeper`, `CatchUpBatchSize`, `CatchUpMaxAttempts`
- [ ] Generic registration functions: `AddAggregate[A](b, factory, options...)` with `EventSourced()`, `StateStored(repositoryFactory)`, `WithSnapshotEvery(n)` and `WithEvents(prototypes...)`; `AddEvent[E](b)`; `AddUpcaster`; `AddCommand[C](b, handlerFactory, options...)`; `AddProjection(b, factory)`; `AddSaga[S](b, factory, SagaOptions{Timeout})`; the `Bind…` functions on `b.DI()`
- [ ] Registration errors are collected and returned by `Build`, so calls can be chained without checking each one
- [ ] The default consistency is **strong** (a provider always has the stores it needs; eventual needs a queue)
- `Build` is in `framework.go` (Step 9.4)

#### Step 9.4: Runtime
Files: `framework.go`, `framework_test.go`
- [ ] `Build(ctx) (*Framework, error)`: initializes the provider and wires two buses, two repositories per aggregate, two pipelines, projections and sagas on the strong bus, the cron dispatcher, the timeout schedulers, and a container with the framework and provider bound
- [ ] `Dispatch`, `DispatchAll`, `HandleEvents(ctx, []QueueMessage)` (§10.5, with an `Ack` / `Retry{Delay}` / `DeadLettered` outcome per message), `RunCatchUp`, `RunTimeouts`, `RunScheduled` (both), `ConsistencyFor[C](f)`, and accessors for `DI`, `EventStore`, both buses, `Commands` and `Cron` (§25.2)
- [ ] `RunCleanup(ctx)`: deletes processed commands older than 7 days, and processed events and dead letters older than 30 (§14, §21). `Migrate(ctx)` runs `Provider.Initialize` again
- [ ] Cleanup also removes stored command results with their processed-command marks (P5).
- [ ] A provider without a unit of work, when any command needs strong consistency, or any saga has a timeout (its scheduler gives up in one unit of work, Step 8.4), is `INVALID_CONFIGURATION`
- [ ] Projections and sagas also register with the cron dispatcher, so catch-up delivers what the queue didn't. Every call runs with the framework's clock in its `ctx`
- [ ] Tests: strong and eventual flow, queue consumer retry and dead letter, catch-up without double counting, cleanup with a manual clock, validation, no unit of work, strict projections

#### Step 9.5: HTTP API
Files: `http_api.go`, `http_api_test.go`
- [ ] `NewHTTPAPI(framework)` handles a plain `HTTPRequest { Method, Path, Headers, Body }` and returns `HTTPResponse { Status, Headers, Body }`. It doesn't import `net/http`
- [ ] The §26.1 routes: `POST /commands/{name}` (JSON body through `CommandRegistry.Deserialize`; `x-request-id` becomes the correlation ID and `x-command-id` the command ID), `GET /health`, `POST /migrate` (off unless `AllowMigrate(true)`)
- [ ] Errors are rendered with `ToHTTPResponse` (§22.3). An unknown route or command is 404, and a wrong method is 405
- [ ] Tests on the local provider: a dispatch, a retried request is `duplicate`, a domain error with its context, an infrastructure error without it, migrate off by default
- [ ] Repeating `x-command-id` returns 200 with `"status": "duplicate"` and the original response fields (P5).

#### Step 9.6: Bank example, domain
Files: `examples/go.mod`, `examples/bankaccount/account.go`, `examples/bankaccount/transfer.go`, `examples/bankaccount/account_test.go`
- [ ] A nested module (`…/tarodomain-go/examples`) with a `replace` directive to the repo root; `make check` picks it up
- [ ] `BankAccount` (open, deposit, withdraw, which raises `WithdrawalRejected` when funds are short) and `MoneyTransfer` (request, complete, fail), with typed IDs, commands and handlers
- [ ] A custom domain error code (`INSUFFICIENT_FUNDS`), plus `INVALID_AMOUNT` and `ACCOUNT_ALREADY_EXISTS`
- [ ] Events carry their account ID, because an event doesn't know its stream and a projection needs the key
- [ ] Tests: the aggregates' rules, and `AssertAppliesAll` on both

#### Step 9.7: Bank example, saga, projection and scenario
Files: `examples/bankaccount/saga.go`, `examples/bankaccount/projection.go`, `examples/bankaccount/register.go`, `examples/bankaccount/bank_test.go`, `examples/cmd/bank/main.go`
- [ ] `TransferSaga` with a `refund` compensation and a `SagaTimeout` handler; `BalanceProjection` over a small `BalanceStore` interface with idempotent upserts and increments (§14.3) and an in-memory implementation
- [ ] `Register(builder, store)` registers everything; the caller picks the provider and mode
- [ ] `go run ./cmd/bank` runs the spec scenario: open, deposit, transfer saga, projection query, correlation trace
- [ ] Tests in both modes, including a failed transfer, a projection rebuild and the timeout refund

### Phase 10: HTTP adapter (§26)

#### Step 10.1: `net/http` handler
Files: `tarohttp/handler.go`, `tarohttp/handler_test.go`
- [ ] `tarohttp.Handler(framework) http.Handler` (and `HandlerFor(api)`, to allow `POST /migrate`): converts the request and response, so the routes, the `x-request-id` handling and the error rendering stay in the core. The request's `Context()` is passed through, so a client disconnect cancels the dispatch
- [ ] Request bodies over 1 MiB are `413` and non-UTF-8 bodies `400`, in the core's error shape
- [ ] Builds for `js/wasm`: the Cloudflare adapter serves this handler
- [ ] Tests with `net/http/httptest`

### Phase A: PostgreSQL provider, `postgres`

Port the Rust `crates/tarodomain-sqlx` provider to a nested Go module using pgx. The root module remains dependency-free.

#### Step A.1: Module and statement layer
Files: `postgres/go.mod`, `postgres/doc.go`, `postgres/db.go`, `postgres/db_test.go`, `compose.yaml`
- [ ] Create a nested module using the current pgx/v5 release and a `replace` directive to the root module.
- [ ] Make `DB` the only component that executes SQL; carry the active transaction in `ctx`, following the local unit-of-work API.
- [ ] Add PostgreSQL 16 to `compose.yaml` on a non-default host port. Integration tests skip with a clear message when `DATABASE_URL` is unset.

#### Step A.2: Schema and migrations
Files: `postgres/migrate.go`, `postgres/migrations/0001_init.sql`, `postgres/migrations/0002_saga_version_result.sql`, `postgres/schema_test.go`
- [ ] Copy the spec's `schema/postgres/` SQL files, embed them, and track applied migrations in `tarodomain_schema_migrations` (Schema).
- [ ] Make repeated and concurrent migration safe using a PostgreSQL advisory lock.
- [ ] Compare the live schema with `spec/schema/columns.json` in a schema test.

#### Step A.3: Unit of work and event store
Files: `postgres/unit_of_work.go`, `postgres/event_store.go`, `postgres/event_store_test.go`
- [ ] Insert unsequenced events with empty positions and guard appends with the stream version, matching Rust's `append_in_transaction`.
- [ ] Read streams by position and expose only sequenced events; order correlation reads by `seq`.
- [ ] Run after-commit callbacks only after a successful transaction commit.

#### Step A.4: Global event sequencer
Files: `postgres/sequencer.go`, `postgres/sequencer_test.go`
- [ ] Port Rust's sequencer: in a separate transaction, claim positions from the event-position counter with compare-and-set, then assign positions to committed events in `seq` order (P4).
- [ ] Test `replay.p4-late-commit`: an earlier transaction commits after a later one, and catch-up still delivers both in order (P4).
- [ ] Mutation check: assigning positions during insert must fail the test.

#### Step A.5: Remaining PostgreSQL stores
Files: `postgres/saga_store.go`, `postgres/idempotency.go`, `postgres/snapshot_store.go`, `postgres/dead_letter.go`
- [ ] Apply version-guarded saga saves (P1) and persist processed-command results (P5).
- [ ] Use idempotent writes with `ON CONFLICT` (§14.3).

#### Step A.6: Provider and contract run
Files: `postgres/lease.go`, `postgres/provider.go`, `postgres/contract_test.go`, `.github/workflows/ci.yml`
- [ ] Implement `LeaseStore` (Step 4.18) in `tarodomain_locks`, storing holder and `expires_at` in Unix milliseconds; the provider implements `LeaseProvider`, so `RunAll` runs the lease contract.
- [ ] Add `postgres.NewProvider(pool, options)`: strong bus is in memory; eventual bus is pluggable (Phase B).
- [ ] Pass `tarotest.RunAll` on PostgreSQL 16, and run it in CI with a PostgreSQL service.

### Phase B: Worker and SQS

#### Step B.1: Leased worker loop
Files: `worker.go`, `worker_test.go`
- [ ] The core worker runs the sequencer when supported, catch-up, and timeouts on an interval and when woken; it runs cleanup daily. Each job requires a lease from the provider's `LeaseStore` (Step 4.18); a provider without `LeaseProvider` can't run the worker, which is `INVALID_CONFIGURATION`.
- [ ] Log failed jobs and retry them next round; stop cleanly when the worker context ends.
- [ ] With `ManualClock`, prove two workers never run the same job concurrently and a wake-up starts catch-up early.

#### Step B.2: SQS module
Files: `sqs/go.mod`, `sqs/doc.go`, `sqs/bus.go`, `sqs/listener.go`, `sqs/sqs_test.go`
- [ ] Use AWS SDK for Go v2. The bus publishes to an SQS FIFO queue after commit, using correlation ID as `MessageGroupId` and the first event ID as the deduplication ID. Messages only wake the worker.
- [ ] Long-poll in the listener and call `Worker.Wake()`.
- [ ] Test with ElasticMQ (added to compose in Step C.1; until then tests skip). A lost notification must be recovered by scheduled catch-up.

#### Step B.3: PostgreSQL read model for the example
Files: `examples/go.mod`, `examples/pgbalances/store.go`, `examples/pgbalances/store_test.go`
- [ ] Add `postgres` and `sqs` module replacements to `examples/go.mod`.
- [ ] Implement `BalanceStore` writes through the provider DB using upserts and increments, never read-then-write (§14.3).

#### Step B.4: Bank server
Files: `examples/cmd/bank-server/main.go`, `examples/cmd/bank-server/routes.go`
- [ ] Support `TARODOMAIN_ROLE=api|worker|migrate` and Rust-server-compatible settings: `DATABASE_URL` (or RDS secret JSON), `QUEUE_URL`, `CONSISTENCY`, and `PORT`.
- [ ] Serve `GET /health`, `GET /balances/{accountId}`, and `GET /trace/{correlationId}` alongside the `tarohttp` handler.
- [ ] Stop cleanly on `SIGTERM`.

### Phase C: AWS deployment

AWS means ECS Fargate, RDS PostgreSQL, and SQS; it does not mean the spec's DynamoDB and Lambda deployment.
This phase is gated on the Rust port's AWS run completing.

#### Step C.1: Image and local run
Files: `examples/cmd/bank-server/Dockerfile`, `.dockerignore`, `compose.yaml`
- [ ] Build a static `linux/arm64` binary into a small non-root image; add a contract-test target (AWS Step W6.1).
- [ ] Run PostgreSQL, ElasticMQ, and the image as migrate, API, and worker services in `compose.yaml`.
- [ ] Pass the spec conformance runner locally in strong and eventual modes.

#### Step C.2: CI and deployment
Files: `.github/workflows/ci.yml`, `.github/workflows/deploy-aws.yml`, `docs/AWS.md`
- [ ] Run the conformance runner against compose in CI.
- [ ] Deploy by calling the AWS repository's reusable workflow (AWS Step W5.1), on a tag or manually.
- [ ] Completion gate G3: nightly Go conformance passes on AWS and contract suites pass on RDS.

### Phase 11: Cloudflare provider, `cloudflare` (§24.2–24.3, §26.1, §27.2)

Node.js and wrangler join the dev image in Step 11.8. Every D1 adapter step is tested natively on SQLite through the backend of Step 11.2, and Step 11.8 runs the same suites on D1 itself. Files named `*_js.go` carry `//go:build js && wasm`; everything else also builds natively, so `go test` covers the adapter's logic.

#### Step 11.1: Module and platform glue
Files: `cloudflare/go.mod`, `cloudflare/doc.go`, `cloudflare/await_js.go`, `cloudflare/values.go`, `cloudflare/values_test.go`
- [ ] A nested module (`…/tarodomain-go/cloudflare`) with a `replace` directive to the repo root, requiring `workers-go` at a pinned version. Check its current release and Go requirement when adding it (v0.36.0 on pkg.go.dev was already not the latest on 2026-11-17)
- [ ] `await(ctx, promise)`: parks the goroutine until a JavaScript promise settles, returns a rejected promise as an infrastructure error, and releases its `js.Func` callbacks
- [ ] `values.go`: the conversions between Go values and what D1 binds and returns (text, integers, floats, NULL), as pure functions over `any`, so they are tested natively; `await_js.go` holds only the `syscall/js` part
- [ ] The module builds natively and for `js/wasm`

#### Step 11.2: Statement layer
Files: `cloudflare/backend.go`, `cloudflare/d1.go`, `cloudflare/d1_backend_js.go`, `cloudflare/internal/sqlitetest/backend.go`, `cloudflare/d1_scan_test.go`
- [ ] `Backend` interface (`Run`, `All`, `Batch`) over `Statement { SQL, Args }`, with two implementations: the D1 binding through `syscall/js` (`prepare` / `bind` / `run` / `all` / `batch`), and SQLite through `database/sql` for native tests, where `Batch` is one transaction. The SQLite driver is a pure-Go one, imported only by `internal/sqlitetest`, so a Worker build never links it; check its current version when adding it
- [ ] `DB` is the only code that runs statements. Reads run at once. Writes run at once outside a unit of work and are staged inside one (§11.4)
- [ ] Multi-row inserts are split to fit D1's bound-parameter limit per statement. Check the current limits in Cloudflare's documentation here
- [ ] A constraint violation in a batch comes back as a typed error the adapters can map
- [ ] Source-scan test: no other file in the package calls a backend

#### Step 11.3a: Schema
Files: `cloudflare/migrate.go`, `cloudflare/migrations/0001_init.sql`, `cloudflare/migrations/0002_saga_version_result.sql`, `cloudflare/schema_test.go`
- [ ] Copy the spec's `schema/d1/` SQL files, replacing the Rust migration source; compare with `spec/schema/columns.json` (Schema).
- [ ] Keep `tarodomain_schema_migrations`; make repeated and concurrent migration safe.
- [ ] Verify the migrated schema against the spec's column manifest.
- [ ] Expose `Tables` and `ClearAll` for the contract harness.

#### Step 11.3b: Unit of work
Files: `cloudflare/unit_of_work.go`, `cloudflare/overlay.go`, `cloudflare/unit_of_work_test.go`
- [ ] `UnitOfWork`: `Begin`, `Commit` (every staged statement in one `Batch`), `Rollback` (drops them), a nested unit joins, after-commit callbacks that run only after a successful commit
- [ ] The overlay: staged events per stream, staged saga records, and staged processed-event and processed-command markers, readable by the adapters until the unit ends (design table)
- [ ] A constraint violation at commit is `OPTIMISTIC_CONCURRENCY` (with the stream and both versions) when another writer appended to a stream the unit appended to
- [ ] Tests on SQLite: commit, rollback, reads through the overlay, a conflict at commit, and after-commit callbacks

#### Step 11.4: D1 event store adapter
Files: `cloudflare/event_store.go`, `cloudflare/rows.go`, `cloudflare/event_store_test.go`
- [ ] Append in one batch, or staged in the active unit: a guard statement, the events with their stream versions, and the stream row. A conflict is `OPTIMISTIC_CONCURRENCY` with the stream, the expected version and the actual one (read again)
- [ ] Stream, category and `$all` reads ordered by position. An `afterEventID` cursor resolves to its position, or to an ID comparison if its event was deleted
- [ ] Inside a unit, stream reads, cross-stream reads, correlation reads and stream versions include the overlay's staged events
- [ ] Subscriptions: idempotent subscribe, ack only moves forward (one `UPDATE`, in append order), `RecordFailedAttempt`
- [ ] `rows.go`: typed column readers shared by every adapter
- [ ] Tests on SQLite

#### Step 11.5: Other D1 adapters
Files: `cloudflare/snapshot_store.go`, `cloudflare/saga_store.go`, `cloudflare/idempotency.go`, `cloudflare/dead_letter.go`
- [ ] Idempotent writes with `ON CONFLICT DO NOTHING` / `DO UPDATE` (§14.3)
- [ ] Inside a unit, saga loads and idempotency checks read the overlay first
- [ ] Version-guard saga saves, staged in the unit and checked at commit (P1), and persist stored results with marks (P5).
- [ ] Deletes return their counts, and `DeadLetterStore.Write` its ID. A dead letter written inside a unit is staged and returns `0`, because its ID isn't known before the commit
- [ ] The same semantics as the in-memory adapters, checked by the contract suites in Step 11.6

#### Step 11.6: Queue event bus and provider
Files: `cloudflare/queue_bus.go`, `cloudflare/queue_js.go`, `cloudflare/provider.go`, `cloudflare/provider_js.go`, `cloudflare/contract_test.go`
- [ ] `QueueEventBus`: `PublishAll` sends the serialized events as JSON text in batches of 100 through an `EventQueue` interface (`workers-go`'s producer in `queue_js.go`, a recording queue in tests). Inside a unit of work it sends from an after-commit callback, so a rolled-back batch never reaches the queue. An event over the queue's message size limit is logged and left to the cron catch-up. A failed send is logged, not returned (§11.2)
- [ ] Eventual mode also uses a unit of work, committing append and processed-command mark together before enqueueing (P3).
- [ ] `cloudflare.NewProvider(Bindings{D1, Queue})` (`provider_js.go`; the binding names, the queue optional) and `NewProviderWithBackend(backend, queue)` for native tests. `ProviderType()` is `"cloudflare"`; the eventual bus is the queue bus and the strong bus an `InMemoryEventBus`; eventual without a queue binding is `INVALID_CONFIGURATION`
- [ ] `Initialize` applies missing migrations once per provider (a Worker keeps its provider for the isolate)
- [ ] `provider.DB()` gives applications the same `DB`, so read-model writes join the unit's batch in strong mode
- [ ] `contract_test.go`: every contract suite passes on SQLite (`tarotest.RunAll`)

#### Step 11.7: Worker entry points
Files: `cloudflare/worker.go`, `cloudflare/worker_js.go`, `cloudflare/lease.go`, `cloudflare/worker_test.go`
- [ ] `cloudflare.Serve(framework, provider, options)` (`worker_js.go`): registers the queue consumer and the cron task without blocking, then serves the `tarohttp` handler through `workers.Serve` (design table)
- [ ] Queue: runs `HandleEvents` on the batch, then per message `Ack`, or `Retry` with the delay from `RetryPolicy` and the message's attempt count (whole seconds, at least one). A non-retryable error was already dead-lettered by `HandleEvents`, so its message is acknowledged; a body that isn't an event is logged and acknowledged (§10.5)
- [ ] Scheduled: the cron expression picks `RunScheduled` (catch-up, then timeouts) or `RunCleanup` (`CleanupCron`, daily at 03:00 UTC by default). Each job holds a lease from the D1 `LeaseStore` (Step 4.18) in `tarodomain_locks` (5 minutes at most), so an overlapping run skips. `lease.go` implements it, and the provider implements `LeaseProvider`, so the harness runs the lease contract
- [ ] `worker.go` holds the pure parts (outcome → ack or retry, cron selection), tested natively: a held lease skipping a run, a garbage message (lease expiry and takeover are the lease contract's)
- [ ] The backpressure time budget stays the core's 25 s default; check it against the Workers CPU limits for Cron Triggers when implementing

#### Step 11.8: Contract harness in workerd
Files: `cloudflare/harness/main.go`, `cloudflare/harness/wrangler.toml`, `cloudflare/harness/package.json`, `scripts/cloudflare-contract.sh`, `Dockerfile.dev`
- [ ] A Worker (`main` package, `js/wasm` only) with `POST /suites/{name}`: it empties the local D1 (`ClearAll`, before each case), runs one `tarotest` suite against the Cloudflare provider with a `tarotest.NewRecorder()`, and answers 200, or 500 with the failures as JSON
- [ ] `wrangler.toml` and `package.json` follow `workers-go`'s standard Go template for the build (compile to wasm, copy the runtime assets); copy them from the template at the pinned version
- [ ] `scripts/cloudflare-contract.sh` builds the harness, starts `wrangler dev` (local mode, no Cloudflare account needed), calls every suite, and exits non-zero on any failure
- [ ] `Dockerfile.dev` gains a pinned Node.js LTS and wrangler (installed in the image, with npm's cache in a named volume). `node_modules` must not land in the mounted repo from the host's point of view as root-owned files; check after the first install
- [ ] Every suite passes on D1 itself, run as `make run CMD=scripts/cloudflare-contract.sh`, confirming the SQLite runs of Step 11.6. workerd and the local D1 run inside the container; no Cloudflare account is needed

#### Step 11.9: Example read model on D1
Files: `examples/go.mod`, `examples/d1balances/store.go`, `examples/d1balances/store_test.go`
- [ ] The examples module adds the `cloudflare` module (a second `replace` directive)
- [ ] A D1 `BalanceStore` that writes through `provider.DB()` with upserts and increments (`balance = balance + ?`, §14.3), never read-then-write
- [ ] Tests natively on SQLite, including a strong-mode run in which the projection commits with the events and rolls back with them

#### Step 11.10: Example worker
Files: `examples/cmd/bank-worker/main.go`, `examples/cmd/bank-worker/wrangler.toml`, `examples/cmd/bank-worker/package.json`, `examples/cmd/bank-worker/README.md`, `compose.yaml`
- [ ] The bank domain behind `cloudflare.Serve`, with the D1 balance store. The framework is built once per isolate (`sync.Once`); `GET /balances` shows the read model; a `CONSISTENCY` variable picks strong or eventual
- [ ] `wrangler.toml`: the D1 binding, the queue as producer and consumer (with a Cloudflare dead-letter queue as a last resort), and two cron triggers (catch-up every minute, cleanup daily). It is the template to copy
- [ ] README: `npx wrangler dev`, a curl walkthrough in which an eventual deposit reaches the projection through the queue, and deploying (`wrangler d1 create`, `wrangler queues create`, `wrangler deploy`)
- [ ] `compose.yaml` (this step's fifth file) publishes the dev service's port 8787 on the host's loopback only, and the walkthrough starts `wrangler dev --ip 0.0.0.0` in the container, so curl on the host reaches it
- [ ] Deploying needs Cloudflare credentials: `CLOUDFLARE_API_TOKEN` is passed into the container from the host's environment and never written to the repo or the image
- [ ] Run the walkthrough under `wrangler dev`
- [ ] Record in the README: the wasm module's size, its startup time and the CPU time of one dispatch, against the Workers limits (Risks: Go on Workers). If any is too close, try TinyGo and record the result

#### Step 11.11: Workers CI
Files: `.github/workflows/ci.yml`, `README.md`
- [ ] A `workers` job: the dev image, then `scripts/cloudflare-contract.sh` in it
- [ ] README: package table status, and a Cloudflare development section
- [ ] CI green

### Phase 12: Documentation

#### Step 12.1: Guides
Files: `README.md`, `docs/GETTING_STARTED.md`, `docs/CLOUDFLARE.md`, `example_test.go`, `doc.go`
- [ ] Getting started: define events, an aggregate, commands, a projection and a saga; build; dispatch
- [ ] Cloudflare: bindings, migrations, strong and eventual mode on D1 and Queues, read models through `provider.DB()`, cron schedules, D1 and Workers limits, building and deploying a Go Worker
- [ ] Writing another adapter: implement `Provider` in a nested module and pass `tarotest.RunAll`
- [ ] Using the module from another repository: `go get` at a tag, and `GOPRIVATE` while the repo is private
- [ ] `example_test.go`: a package example that `go test` compiles and runs, so the guide's core snippet can't rot
- [ ] README: package table, verification status, what is not verified
- [ ] Tag `v0.1.0` only after Gate G5: walk every adopting team through the release.
- [ ] `go doc` output reads well for the root package: the package comment maps the files to the spec's layers

## Risks

### Everything depends on the dev container

No tool is installed on the host, so until Step 0.3 is done nothing can be compiled, and the skeleton of Step 0.1 never has been. Three things to watch. Kiri is pre-1.0; the repo depends only on the Docker Engine API, so another engine runs the same files after a `docker context use`. Bind-mounted source can be slow on macOS, and the Go caches must stay in named volumes, not in the mount. And `wrangler dev` inside a container has to listen on all interfaces and have its port published, or the host can't reach it (Step 11.10); workerd also needs a glibc image, which is why the base is Debian. The engine reported `linux/amd64` on 2026-11-17; if the laptop is Apple Silicon, check that the Go and workerd binaries in the image run natively and not under emulation.

### Go on Workers is not a first-party target

Cloudflare supports JavaScript, TypeScript, Python and Rust directly; Go runs as WebAssembly behind community glue (`workers-go`), which describes itself as experimental and its D1 package as alpha. Three things follow. The glue's API may change, so the adapter pins a version and keeps its use of it in the `*_js.go` files. A Go wasm module carries the Go runtime, so its size, its start-up (Workers allow one second) and its CPU time per request (10 ms on the Free plan, far more on Paid) have to be measured, not assumed: Step 11.10 records them, and TinyGo is the fallback. And the Go garbage collector lives inside the isolate's 128 MB. Limits as read from Cloudflare's documentation on 2026-11-17; check them again when implementing.

### D1 has no interactive transactions (Steps 11.2–11.6)

D1 can't hold a transaction open across awaits; only one `batch` is atomic. So the unit of work stages every write and sends them in one batch at commit, and anything read inside the unit sees the database as it was before the unit began. **Resolution (from the Rust port):** the overlay covers what the framework reads back inside a unit: stream events and versions, saga records, and idempotency markers. Read models are the application's: on D1 they must write through `provider.DB()`, so their writes join the batch, and use upserts and increments instead of read-then-write. The unit of work contract and the strong-mode transfer saga on D1 both cover it.

### D1 limits

D1 limits bound parameters per statement, statements per batch, queries per Worker invocation and response size, and those limits differ by plan and change over time. A strong-mode chain (a saga dispatching several commands) produces one large batch. **Resolution:** split multi-row inserts (Step 11.2), add a contract test with a large append, and check the current limits when implementing Phase 11. Strong mode on D1 suits short chains; long sagas should run eventual.

### The contract suites must run without `go test`

Inside workerd there is no test binary, so the suites can't depend on `*testing.T`. **Resolution:** the `tarotest.T` interface (Step 4.5). It has to be settled in Phase 4, long before the harness uses it in Step 11.8; changing it later means touching every suite.

### A `ctx` that outlives its unit of work

The unit of work travels in the `ctx`. A goroutine started inside a dispatch that keeps the `ctx` will stage writes on a unit after it committed, and those writes are lost. **Rule:** the framework never starts a goroutine inside a dispatch. A provider returns a clear `INVALID_CONFIGURATION` error when a write arrives on a finished unit, and the doc comment on `ExecuteInUnit` says to detach (`context.WithoutCancel` plus a fresh unit) for background work.

### A write that forgets the unit of work

An adapter that runs a write on the backend directly, instead of through `DB`, writes at once instead of joining the batch, so a rollback leaves it behind. **Resolution (from the Rust port):** one way in (`cloudflare/d1.go`, Step 11.2), a source-scan test that enforces it, and the unit of work contract's rollback test, which covers the writes of every store.

### No exhaustiveness check on `Apply`

A Rust `match` over the event enum fails to compile when an event is missing; a Go type switch doesn't. A forgotten case shows up as `MISSING_EVENT_HANDLER` when the event is raised or replayed. **Mitigation:** `AssertAppliesAll` (Step 2.5), which a domain's tests call with every event of the aggregate. A build-time check that applies each event listed in `WithEvents` to a fresh aggregate would catch more, but it breaks aggregates whose `Apply` assumes earlier events, so it is not planned.

### Events are values, but slices and maps are shared

Passing an event by value copies its fields, not what its slices and maps point to. A handler that appends to an event's slice can change what the next handler sees. **Rule:** event fields are read-only after `Raise`; the doc comment on `Event` says so, and the bank example uses only scalar fields.

### Numbers through `encoding/json`

Decoding into `any` turns every number into `float64`, which loses precision above 2^53. Metadata and error context decode with `json.Number`; event data is decoded into the event's own struct, so its integer fields are exact. Money in the examples is an integer of minor units.

### Import cycles

`local` and `tarotest` import the core, so a test in `package tarodomain` can't import them. **Rule:** tests that need a provider are in `package tarodomain_test`. The shared bank fixture is therefore also in the external test package.

### One large package

The core will be around 55 source files in one package. Unexported helpers are visible across layers, so nothing but review stops the domain files from calling persistence code. If that becomes a problem, the layers can move under `internal/` with the root package re-exporting them; doing it later doesn't change the public API.

### UUIDv7 order within one millisecond

Two UUIDv7s from the same millisecond can sort either way, and other servers' clocks disagree. On Workers the clock only advances after I/O, so every ID from one stretch of computation shares a millisecond. Nothing relies on that order: per-stream order comes from the stream version and global order from the append position. Step 4.5 has a contract test with two same-millisecond IDs that sort in reverse.

## Resolved questions

Decided on 2026-11-17:

1. **Adapters.** Platform providers live in separate modules. Implement PostgreSQL first (Phase A), then the core worker and SQS transport (Phase B), then the AWS deployment on ECS Fargate, RDS PostgreSQL, and SQS (Phase C); Cloudflare follows in Phase 11. The AWS deployment does not use DynamoDB or Lambda.
2. **Package layout.** One flat `tarodomain` package for the core. If the layering needs the compiler's help later, the layers can move under `internal/` without changing the public API (Risks: one large package).
3. **Schema.** The D1 schema is the Rust port's, table for table, so one database can be served by either port.
4. **Compiler.** Standard Go for the Worker, with TinyGo as the measured fallback (Step 11.10).
5. **Tooling.** All tools run in the dev container on Kiri; the host has only a container engine, git and an editor.

No open questions right now.
