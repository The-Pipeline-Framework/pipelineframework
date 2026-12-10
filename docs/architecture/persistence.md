# Persistence Plugin

Persistence stores pipeline data without changing the flow itself. In practical terms, this gives developers saved application records they can query later from downstream APIs, reports, or user interfaces.

This is one of the central state capabilities in The Pipeline Framework (TPF). Business functions remain focused on typed domain transformations, while the persistence plugin stores the resulting snapshots in a way that fits reactive execution, backpressure, and durable recovery cleanly.

::: tip Runtime Scope
The current persistence implementation is Quarkus/Mutiny-oriented. Spring Boot applications integrate as ADR-0094 foreign function hosts rather than hosting the Quarkus persistence plugin; see [Spring Support Status](/develop/spring-support). For the broader state map, see [State Model](/architecture/state-model).
:::

## What it does

- Observes stream elements at declared aspect positions (typically `AFTER_STEP`) and persists them
- Maps canonical v3 domain types to dedicated persistence `@Entity` representations when configured
- Returns the original canonical element downstream unchanged, only after the write commits
- Selects the configured persistence provider at runtime and validates provider compatibility at compile time

If you are looking for the broader value story behind persistence plus caching, start with [State, Replay, and Queryable Data](/value/state-replay-and-queryable-data) and [Cache vs Persistence](/architecture/caching/cache-vs-persistence).

Persistence pairs naturally with the [JPA Query Connector](/architecture/jpa-query-connector/). The query connector captures read-side facts before a decision; the persistence plugin stores the resulting business outputs as durable application records. Together they keep both sides of state explicit without turning business steps into session or repository plumbing.

## Provider landscape

The foundational `persistence-plugin` ships three providers behind the portable `PersistenceProvider<T>` SPI:

| Provider | Execution model | Default parallelism hints | Native batch writes (`supportsBatch()`) | Best fit |
| --- | --- | --- | --- | --- |
| `StatelessReactivePersistenceProvider` *(default, [ADR-0095](/decisions/0095-quarkus-data-stateless-persistence-driver), [ADR-0099](/decisions/0099-demand-driven-intra-execution-persistence-batching))* | Hibernate Reactive 5 `Mutiny.StatelessSession` (with `@PrePersist`/`@PreUpdate` callbacks) | `RELAXED`, `SAFE` | `true` (`insertMultiple` / `upsertMultiple`) | Default for TPF pipelines persisting flat, self-contained snapshots |
| `ReactivePanachePersistenceProvider` *(opt-in)* | Managed Hibernate Reactive `Mutiny.Session` via Panache | `STRICT_ADVISED`, `UNSAFE` | `false` (single-item) | Entity graphs that genuinely rely on JPA cascades, dirty-checking, `@EntityListeners`, or lazy relationships |
| `VThreadPersistenceProvider` | Blocking Jakarta Persistence `EntityManager` offloaded from the event loop | `RELAXED`, `SAFE` | `true` (single `@Transactional` flush/clear) | Blocking JDBC or virtual-thread deployments |

```mermaid
flowchart LR
    OUT["Pipeline Step Output\n(AFTER_STEP persistence aspect)"] --> SEL{"persistence.provider.class\n(-Apersistence.provider.class)"}
    SEL -->|"Default (Unconfigured)"| STAT["StatelessReactivePersistenceProvider\nMutiny.StatelessSession\nRELAXED + SAFE, insertMultiple/upsertMultiple"]
    SEL -->|"Managed JPA Opt-In"| PAN["ReactivePanachePersistenceProvider\nManaged Mutiny.Session\nSingle-item, JPA cascades"]
    SEL -->|"Blocking / Virtual Threads"| VT["VThreadPersistenceProvider\nEntityManager offloaded\nRELAXED + SAFE, flushed batch tx"]
    STAT --> DB[("Relational Database\n(PostgreSQL)")]
    PAN --> DB
    VT --> DB
```

To lock a provider in production (or opt in to managed Panache), keep both configuration surfaces aligned:

- runtime property: `persistence.provider.class=<fqcn>`
- build-time annotation processor option: `-Apersistence.provider.class=<fqcn>`

By default (whenever `-Apersistence.provider.class` and aspect `providerClass` are unset or select `StatelessReactivePersistenceProvider`), the compiler validates every targeted persistence `@Entity` on the compilation classpath at build time. Entities declaring `@OneToMany`, `@ManyToMany`, `@ElementCollection`, `@EntityListeners`, `@PostPersist`, `@PostUpdate`, or `@OneToOne` / `@ManyToOne` with non-empty `cascade` or `fetch = LAZY` fail compilation early rather than failing subtly at runtime (`@PrePersist` and `@PreUpdate` callbacks are supported and invoked in superclass-first order).

## Demand-driven intra-execution batching

Early reactive JPA designs bound every single `INSERT` to its own transaction and Vert.x duplicated context to keep Panache's context-bound `Mutiny.Session` safe across threads. With `StatelessReactivePersistenceProvider` and `VThreadPersistenceProvider`, TPF lifts that single-row bottleneck on streaming (`Multi`) boundaries using **demand-driven ("coalesce-while-busy") batching** ([ADR-0099](/decisions/0099-demand-driven-intra-execution-persistence-batching)).

Instead of buffering for a fixed count or waiting on a flush timer, `DemandDrivenBatchOperator` obeys two simple rules:

1. **Zero timer stall:** When idle, the first arriving item starts a database transaction immediately. A single-item stream or low-traffic REST flow pays zero batching delay.
2. **Coalesce while busy, strictly bounded by downstream demand:** While a database transaction is in flight, items that arrive from upstream accumulate up to `min(persistence.batch.max-size, outstandingDownstreamDemand)` and commit together in the very next single transaction (`insertMultiple` / `upsertMultiple` on one Vert.x duplicated context).

```mermaid
flowchart TD
    UP["Upstream Multi\n(intra-execution stream)"] -->|"request <= min(batch.max-size, downstream demand)"| OP["DemandDrivenBatchOperator\n(no timers, no over-prefetch)"]
    OP -->|"1 Vert.x context + 1 DB transaction"| TX["persistBatch(representations)"]
    TX -->|"Commit OK"| EMIT["Emit original canonical items downstream\n(durability before emission)"]
    TX -->|"Transient DB error"| RETRY["Propagate retryable failure\n(TPF retry handles it)"]
    TX -->|"Duplicate key + policy=upsert"| UPS["persistOrUpdateBatch(representations)\n(single stateless upsert tx)"]
    UPS -->|"Commit OK"| EMIT
    UPS -->|"Non-transient error"| FALL["Per-item fallback on failing chunk only"]
    TX -->|"Duplicate key (ignore/fail)\nor non-transient constraint error"| FALL
    FALL -->|"Valid rows persist;\nignore skips dup;\nfail wraps NonRetryableException"| EMIT
```

Key invariants of this model:

- **Durability before emission:** No item in a batch is emitted to the next step until its database transaction commit is confirmed. If the process crashes before the database commits the transaction, the database rolls back and none of those items have moved downstream. If the process crashes while a commit request is already in flight or after commit is confirmed but before downstream emission, the database may still have committed the rows without downstream acknowledgement, so recovery can re-encounter already-committed rows; pair batched persistence with an idempotent `persistence.duplicate-key` policy (`ignore` or `upsert`).
- **Exact conflict and rejection isolation:** On a duplicate key under `persistence.duplicate-key=upsert`, the batch retries once via `persistOrUpdateBatch`. On `ignore`, only the failing chunk falls back to per-item persistence so valid sibling rows still commit while duplicates are skipped. On `fail` (or any non-duplicate constraint failure), per-item fallback commits rows before the first failing item and then terminates the stream at that item without writing later rows.
- **Zero change to managed Panache behaviour:** `ReactivePanachePersistenceProvider.supportsBatch()` returns `false`, so managed JPA entity graphs remain strictly single-item.

### Rollbacks, conflicts, and race conditions

A natural question when moving from one-transaction-per-row to batched writes is: *if `r1` and `r2` share a batch transaction and `r2` fails, doesn't rolling back the batch lose `r1`?*

No — rollback of the batch attempt is followed immediately by scoped recovery before anything is emitted downstream:

1. **Batch rollback without premature emission:** When `insertMultiple([r1, r2, r3])` fails on `r2` (for example due to a duplicate key from a concurrent pod or a constraint violation), PostgreSQL rolls back the entire transaction. None of `[r1, r2, r3]` has been committed or emitted downstream.
2. **Automatic chunk isolation (`PersistenceService`):**
   - **Duplicate key + `persistence.duplicate-key=upsert`:** Retries the rolled-back chunk once via `persistOrUpdateBatch([r1, r2, r3])`. If that fails non-transiently (for instance, a non-duplicate constraint error or two items in the same batch sharing the same primary key under PostgreSQL `ON CONFLICT DO UPDATE`), it falls back to per-item sequential execution below.
   - **Duplicate key (`ignore` / `fail`) or non-transient constraint error:** Replays only the failing chunk sequentially, one transaction per item:
     - `r1` commits in its own transaction.
     - Under `ignore`, duplicate `r2` is ignored and `r3` commits in its own transaction, emitting `[r1, r2, r3]`.
     - Under `fail` (or any non-duplicate constraint error), `r2` fails with `NonRetryableException`, and `DemandDrivenBatchOperator` emits the already-committed `r1` downstream *before* terminating the stream with `r2`'s error (`r3` is never inserted).
   - **Transient database error (connection reset, deadlock, serialisation timeout):** The chunk retries under the step's configured retry policy. Deadlocks and pre-commit failures roll back cleanly, whereas a connection reset *after* commit (before confirmation reaches the client) leaves the outcome uncertain — the database may have committed the batch without client acknowledgement. Recovery must therefore be idempotent (pair batched persistence with `persistence.duplicate-key=ignore` or `upsert` and deterministic entity IDs).

The resulting database state and downstream stream under `ignore` and `fail` match single-item sequential execution, while colliding chunks pay one rolled-back batch plus per-item fallback rather than slowing down clean chunks.

For **same-key ordering and concurrent races**:

- **Within one intra-execution stream (`Multi`):** When batching is active, `DemandDrivenBatchOperator` executes **one batch in flight at a time in arrival order** — it never overlaps two batches for the same stream. If `r1` and `r2` in the same chunk target the same primary key, rollback + per-item fallback executes `r1` then `r2` strictly in order.
- **When batching is disabled (`persistence.batch.enabled=false` or `max-size=1`):** Because `StatelessReactivePersistenceProvider` and `VThreadPersistenceProvider` declare `OrderingRequirement.RELAXED`, `pipeline.parallelism=AUTO` and `PARALLEL` execute single-row writes concurrently. If your domain mutates the same primary key in arrival order and you disable batching, set `pipeline.parallelism=SEQUENTIAL` — `persistence.ordering=STRICT_ADVISED` preserves order under `pipeline.parallelism=AUTO` but allows concurrent writes under `PARALLEL`, while `STRICT_REQUIRED` requires `pipeline.parallelism=SEQUENTIAL` and fails under `AUTO` or `PARALLEL`.
- **Across concurrent pods (`UPSERT`):** Concurrent pods racing on the same key follow last-write-wins semantics; a batch rollback + `upsertMultiple` retry widens the write window for sibling rows by one round-trip, which is equivalent to concurrent single-row upserts unless optimistic locking or domain-level sequencing is used.

### Startup configuration guardrails

`PersistenceConfigurationGuard` validates persistence configuration eagerly at Quarkus startup so configuration mistakes fail fast or surface immediately in boot logs:

- **Fail-fast at boot (`IllegalStateException`):** unknown `persistence.duplicate-key` values (must be `fail`, `ignore`, or `upsert`), `persistence.batch.max-size < 1`, `persistence.vertx-context-timeout-seconds < 1`, unknown `persistence.ordering` values, or an unresolvable `persistence.provider.class`.
- **Startup warnings (`WARN`):**
  - Batching active (`batch.enabled=true`, `batch.max-size > 1`) with `persistence.duplicate-key=fail` — warns that a crash during an in-flight commit or before downstream emission will fail redrive on already-committed rows unless `ignore` or `upsert` is used with deterministic entity IDs.
  - Batching disabled on a `RELAXED` provider without an explicit `persistence.ordering` override under `pipeline.parallelism=AUTO` or `PARALLEL` (suppressed under `SEQUENTIAL`) — warns that single-row writes may execute concurrently out of arrival order.
- **Startup info (`INFO`):** `persistence.batch.enabled=true` with `persistence.batch.max-size > 1` paired with a non-batching provider (`ReactivePanachePersistenceProvider`) notes that single-item transactions remain active.

## Backpressure, Await boundaries, and durable execution

A persistence batch is intentionally **not** a durable execution unit and **not** an [Await unit](/decisions/0007-await-owns-durable-suspension). Keeping these three boundaries separate prevents subtle backpressure deadlocks and cross-execution state leaks:

| Unit | Semantic owner | Boundary role |
| --- | --- | --- |
| **Page** (`paging.maxRecords`) | `PipelinePagingPlan` / `PipelineExecutionService` | Coarse durable execution and checkpointing boundary |
| **Await unit & interaction** (`AwaitUnitRecord`, `AwaitInteractionRecord`) | `AwaitCoordinator` / `AwaitAdmissionCoordinator` | External correlation, idempotency, provider-facing pending budget, and timeouts |
| **Persistence batch** | `PersistenceService` / `DemandDrivenBatchOperator` | Purely intra-execution, non-durable write coalescing; never crosses an `ExecutionRecord` or `AwaitUnitRecord` boundary |

```mermaid
flowchart LR
    P["Page\n(paging.maxRecords)"] --> PRE["Pre-Await Multi Stream"]
    PRE --> B1["Persistence Batch\nBounded by AwaitAdmissionCoordinator demand"]
    B1 -->|"commit before dispatch"| AW["Await Boundary\n(AwaitUnitRecord + Admission Budget)"]
    AW -->|"Live handoff\n(single-process Multi)"| B2["Post-Await Multi\n(intra-execution batching available)"]
    AW -->|"Durable HA continuation\n(scalar Uni per interaction)"| U2["Scalar Child Execution\n(runs unary StepOneToOne;\nno cross-execution buffer)"]
```

Why both sides of an `await:` boundary behave cleanly under this design:

- **Before `await:`:** For eligible `QUEUE_ASYNC` `ONE_TO_ONE` endpoint Awaits with `pipeline.await-admission.enabled=true`, the persistence aspect sits on an intra-page `Multi` feeding directly into `AwaitAdmissionCoordinator`. Because `DemandDrivenBatchOperator` never requests more from upstream than `min(persistence.batch.max-size, outstandingDownstreamDemand)`, it cannot over-prefetch past the provider admission budget or burst unbudgeted items into admission. For durable-only Await adapters or when admission coordination is disabled, batching remains strictly bounded by downstream Reactive Streams demand.
- **After `await:` in live handoff:** When a single-process runtime keeps a live `Multi` open across the await boundary, post-await persistence observes a live intra-execution stream and coalesces concurrent completions naturally.
- **After `await:` in durable HA / distributed `QUEUE_ASYNC`:** `ItemizedAwaitContinuationFlow` dispatches each completed `AwaitInteractionRecord` as a scalar child `ExecutionRecord` (`Uni`, not `Multi`). `PipelineStepExecutor` routes scalar `Uni` inputs straight to unary `StepOneToOne`, never through a shared cross-execution buffer. Putting a cross-execution buffer inside `persistence-plugin` would couple the failure fate, `QueueAsyncExecutionLease`, `ItemRejectRouter`, and OpenTelemetry trace context of unrelated child executions. If distributed post-await HA continuations ever require batching, that responsibility belongs to chunked continuation dispatch in `ItemizedAwaitContinuationFlow`, not the persistence plugin.

For a conversation exploring these trade-offs in depth, see [Why not just batch every database write across the whole service?](/architecture/coffee-machine/keep-it-sane-in-production/batch-writes-without-breaking-boundaries). For how TPF's immutable dataflow and PostgreSQL MVCC avoid ordinary reader/writer lock blocking when separate frontends or `Query` steps read alongside batched writes — and when to isolate pools or I/O — see [Reads, writes, and contention](/architecture/data-architecture/read-write-contention).

## Parallelism and ordering guidance

Provider thread safety and domain write ordering are distinct concerns:

- `ReactivePanachePersistenceProvider` declares `ThreadSafety.UNSAFE` and `OrderingRequirement.STRICT_ADVISED` because Panache binds a stateful `Mutiny.Session` to a Vert.x duplicated context. At the step boundary, `PersistenceService` isolates each call for an `UNSAFE` reactive provider onto a fresh duplicated Vert.x context whenever Vert.x is available, while preserving `STRICT_ADVISED` so `pipeline.parallelism=AUTO` still runs sequentially unless `PARALLEL` overrides it.
- `StatelessReactivePersistenceProvider` and `VThreadPersistenceProvider` declare `ThreadSafety.SAFE` and `OrderingRequirement.RELAXED`, allowing `pipeline.parallelism=AUTO` to run flat snapshot persistence without forcing sequential execution. Even when batching is disabled, concurrent single-row stateless transactions allow PostgreSQL's WAL group commit to amortise `fsync` overhead safely.
- When a specific workload genuinely requires strict write ordering (for example, sequential mutations against the same primary key), override ordering explicitly with `persistence.ordering=STRICT_ADVISED` or `persistence.ordering=STRICT_REQUIRED` without changing providers.
- Generated local side-effect client steps implement `ParallelismHints` and delegate `orderingRequirement()` and `threadSafety()` to the injected `PersistenceService` at runtime, keeping runtime enforcement aligned with the selected provider and `persistence.ordering`.

## Module layout and configuring the aspect

The persistence plugin is split into two parts:

1. **Plugin library:** the released `org.pipelineframework:persistence-plugin` artefact owned by `pipelineframework-runtime`.
2. **Service host module:** for example, `persistence-svc` (in modular/HA layouts) or `monolith-svc` (in monolith layouts), which depends on your `common` module (domain types and mappers), `persistence-plugin`, and the Quarkus PostgreSQL datasource extension(s).

Declare the persistence plugin in `pipeline.tpl` and attach it where records should be persisted with `and persist`:

```tpl
plugin persist = org.pipelineframework.plugin.persistence.PersistenceService

pipeline of PricedOrder: main and persist
  validate RawOrder and persist
  price ValidatedOrder and persist
```

The framework expands this into side-effect steps that observe the stream. Attaching `and persist` on a step runs `AFTER_STEP` (observing that step's output); attaching `and persist` on the `pipeline of ...` header runs `BEFORE_STEP` on pipeline ingress (capturing the first input boundary).

`AFTER_STEP` observes the output of a step (equivalently the next step's `BEFORE_STEP`). A single position therefore captures every interior boundary except one cap: `AFTER_STEP` misses the initial input boundary, and `BEFORE_STEP` misses the final output boundary. Attach `and persist` to both the pipeline header and the steps when you need both caps.

See [Using plugins](/develop/using-plugins) for step-by-step setup, [Persistence Configuration](/develop/configuration/all-settings#persistence-configuration) for every runtime property, and [Await Boundary Operations](/operate/await-boundaries#persistence-batching-around-await-boundaries) for operational recovery guidance.
