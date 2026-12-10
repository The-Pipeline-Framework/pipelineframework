---
title: Default stateless persistence, demand-driven intra-execution batching, and stream side-effect contracts
status: accepted
---

# ADR-0099: Default stateless persistence, demand-driven intra-execution batching, and stream side-effect contracts

> [!NOTE]
> **Partially superseded by [ADR-0100](./0100-compile-time-sql-snapshot-persistence.md):**
> The core execution architecture in this record — strict separation of Pages, Await units, and
> persistence write batches, `ReactiveStreamSideEffectService<T>`, `DemandDrivenBatchOperator`,
> relaxed parallelism defaults, and startup configuration guardrails — remains active doctrine.
> Its Hibernate-backed persistence providers (`StatelessReactivePersistenceProvider`,
> `ReactivePanachePersistenceProvider`, `VThreadPersistenceProvider`), JPA entity validator
> (`StatelessPersistenceEntityValidator`), and insert-first duplicate-key dispatch clauses
> (retrying `upsert` after a failed `INSERT` and always falling back per item on `ignore`) are
> superseded by [ADR-0100](./0100-compile-time-sql-snapshot-persistence.md), which replaces ORM
> persistence with compile-time-generated SQL snapshot persistence
> (`ReactiveSqlPersistenceProvider` and `JdbcSqlPersistenceProvider`) and dispatches native
> primary-key-targeted `ignore` / `upsert` statements directly on the first round-trip where supported.

## Context

[ADR-0095](./0095-quarkus-data-stateless-persistence-driver.md) introduced
`StatelessReactivePersistenceProvider` backed by Hibernate Reactive 5 `Mutiny.StatelessSession`,
removing first-level persistence context retention and dirty-checking on high-throughput streams
while initially keeping managed `ReactivePanachePersistenceProvider` as the default.

However, four historical design constraints — originally forced by Hibernate Reactive Panache's
context-bound stateful `Mutiny.Session` — remained baked into the persistence contract and runtime
defaults:

1. **Managed Panache as the default reactive driver:** Leaving `ReactivePanachePersistenceProvider`
   as the default forced every standard TPF pipeline persisting flat immutable snapshots onto a
   context-bound stateful `Mutiny.Session` (`STRICT_ADVISED`, single-item writes) unless operators
   manually configured `persistence.provider.class`.
2. **Single-entity SPI and unary side-effect wiring:** `PersistenceProvider<T>` only exposed
   single-entity `persist(T)` and `persistOrUpdate(T)`, and the compiler always emitted local
   persistence side-effect steps as unary `StepOneToOne`. Even on a 1,000-record `ONE_TO_MANY` page,
   every row allocated a separate Vert.x duplicated context, Mutiny emitter, lifecycle lock, timeout
   timer, and database transaction commit (`fsync`).
3. **Legacy ordering conservatism and compile/runtime hint drift:** Both
   `StatelessReactivePersistenceProvider` and `VThreadPersistenceProvider` still inherited
   `OrderingRequirement.STRICT_ADVISED` from `ReactivePanachePersistenceProvider`, causing
   `pipeline.parallelism=AUTO` to run flat snapshot persistence sequentially. Meanwhile,
   `LocalClientStepRenderer` stamped static compile-time `@ParallelismHint` values without
   delegating to the runtime `ParallelismHints` of the injected `PersistenceService`.
4. **Boundary collision hazard with Await and durable execution:** Naive fixed-count or timer-based
   batching (or a shared cross-execution coalescing buffer inside `persistence-plugin`) would break
   Reactive Streams backpressure against `AwaitAdmissionCoordinator`, stall low-volume or scalar
   flows, and conflate independent durable executions, leases, rejection routing, and telemetry spans
   — particularly after an `await:` boundary where `ItemizedAwaitContinuationFlow` dispatches each
   completed `AwaitInteractionRecord` as a scalar child `ExecutionRecord` (`Uni`, not `Multi`).

## Decision

TPF promotes `StatelessReactivePersistenceProvider` to the **default reactive persistence
provider** (with `ReactivePanachePersistenceProvider` retained as an explicit managed-JPA opt-in),
separates **execution paging**, **Await units**, and **persistence write batches** into distinct
layers, introduces a dedicated `ReactiveStreamSideEffectService<T>` contract, and adds
**demand-driven ("coalesce-while-busy") intra-execution persistence batching** alongside relaxed
parallelism defaults and default-on compile-time stateless entity validation.

```mermaid
flowchart LR
    PAGE["Page\n(paging.maxRecords)\nCoarse durable execution unit"] --> PRE["Pre-Await Multi Stream"]
    PRE --> PB["Persistence Write Batch\n(intra-execution, demand-driven)\n<= min(batch.max-size, downstream demand)"]
    PB -->|"commit before emit"| AWAIT["Await Unit & Interactions\n(AwaitCoordinator + AwaitAdmissionCoordinator)\nExternal correlation & provider budget"]
    AWAIT -->|"Live handoff (Multi)"| POSTM["Post-Await Multi\n(can batch intra-execution)"]
    AWAIT -->|"Durable HA continuation (scalar Uni)"| POSTU["Scalar Child Execution\n(runs unary StepOneToOne;\nnever cross-execution buffered)"]
```

### 1. Keep the three units strictly separate

| Unit | Semantic Owner | Role |
| --- | --- | --- |
| **Page** (`paging.maxRecords`) | `PipelinePagingPlan` / `PipelineExecutionService` | Coarse durable execution and checkpointing boundary |
| **Await unit & interaction** (`AwaitUnitRecord`, `AwaitInteractionRecord`) | `AwaitCoordinator` / `AwaitAdmissionCoordinator` | External correlation, idempotency, provider-facing pending budget, and timeouts |
| **Persistence write batch** | `PersistenceService` / `DemandDrivenBatchOperator` | Purely intra-execution, non-durable commit coalescing; never crosses an `ExecutionRecord` or `AwaitUnitRecord` boundary |

- Cross-execution coalescing **does not belong in `persistence-plugin`**. Batching independent child
  `ExecutionRecord`s in a shared plugin buffer would couple unrelated failure fates,
  `QueueAsyncExecutionLease` ownership, `ItemRejectRouter` isolation, and OpenTelemetry spans.
- If distributed post-await HA continuations ever require batching, the semantic owner is chunked
  continuation dispatch in `ItemizedAwaitContinuationFlow` (grouping completed interactions of one
  `AwaitUnitRecord` into a single `Multi` continuation chunk), not a plugin-level buffer. That
  capability remains explicitly deferred.

### 2. Extend the portable persistence SPI and side-effect step contracts

- **`pipelineframework-contracts` (`runtime-spi`):** `PersistenceProvider<T>` adds backward-compatible
  `default` methods `supportsBatch()` (default `false`), `persistBatch(List<T>)`, and
  `persistOrUpdateBatch(List<T>)`.
- **`pipelineframework-contracts` (`runtime-api`):** `ReactiveSideEffectService<T>` remains minimal
  (unary `Uni<T> process(T)` plus its existing default sequential `process(Multi<T>)`). A new
  dedicated sub-interface `ReactiveStreamSideEffectService<T> extends ReactiveSideEffectService<T>`
  declares stream-optimised side-effect services with abstract `Multi<T> process(Multi<T>)` and
  `default boolean supportsStreamExecution()` (default `true`, overridable by config- or
  provider-gated services such as `PersistenceService`).
- **`pipelineframework-runtime` (`runtime`):** `StepSideEffect<I>` adds `default boolean supportsStreamExecution()`
  and `default Multi<I> applyStream(Multi<I>)`. `PipelineStepExecutor` invokes `applyStream` when:
  1. the step implements `StepSideEffect` and `supportsStreamExecution()` returns `true`;
  2. `recoverOnFailure()` is `false` and the step does not require unary cache handling (non-`CacheReadBypass` steps with active cache reads or `REQUIRE_CACHE`); and
  3. the current pipeline payload is an intra-execution `Multi` (scalar `Uni` inputs, including
     durable itemised Await child continuations, stay on unary `StepOneToOne`).

  When the pipeline has a compiled `StepBranchingDescriptor`, `BranchAwareStreamSideEffect`
  routes applicable items through `applyStream` while forwarding skipped items directly with exact
  `BranchExecutionTracker` provenance, skip telemetry, and strict Reactive Streams backpressure.

  `PipelineParallelismPolicyResolver.shouldParallelize(...)` continues to enforce `ThreadSafety.UNSAFE`
  and `OrderingRequirement.STRICT_REQUIRED` fail-fast rules before stream execution starts.

### 3. Demand-driven ("coalesce-while-busy") intra-execution batching

- `PersistenceService.process(Multi<T>)` activates `DemandDrivenBatchOperator` when
  `persistence.batch.enabled=true` (default), `persistence.batch.max-size > 1` (default `64`), and
  the active provider reports `supportsBatch() == true`.
- `DemandDrivenBatchOperator` uses no flush timers and never requests more from upstream than
  `min(batch.max-size, outstandingDownstreamDemand)`:
  - single-item or sparse streams commit immediately on arrival with zero timer wait;
  - items arriving while a database batch transaction is in flight coalesce up to `batch.max-size`
    and commit together in the next single transaction (`StatelessSession.insertMultiple` /
    `upsertMultiple` or a single flushed/cleared `@Transactional` JDBC batch in
    `VThreadPersistenceProvider`);
  - items are emitted downstream only after their batch transaction commits
    (**durability-before-emission**); and
  - downstream `AwaitAdmissionCoordinator` backpressure bounds upstream demand directly.
- **Failure and duplicate-key handling:**
  - Transient database errors propagate unchanged so TPF retry handles them.
  - Duplicate-key errors under `persistence.duplicate-key=upsert` retry the batch once with
    `persistOrUpdateBatch(...)`, falling back per item only if that fails non-transiently.
  - Duplicate-key errors under `ignore` or `fail`, and non-transient constraint failures, fall back
    to per-item `process(T)` for the failing chunk only, preserving exact ignore, rejection, and
    `NonRetryableException` behaviour without discarding valid sibling rows.
- `ReactivePanachePersistenceProvider` retains `supportsBatch() == false` so managed JPA entity
  graphs keep unchanged single-item semantics.

### 4. Stateless reactive default, honest parallelism hints, and compile-time validation

- **`StatelessReactivePersistenceProvider` is the default reactive provider** when
  `persistence.provider.class` is unset (superseding the opt-in-only default in
  [ADR-0095](./0095-quarkus-data-stateless-persistence-driver.md)). It invokes JPA `@PrePersist`
  and `@PreUpdate` entity lifecycle callbacks in superclass-first order before stateless inserts
  and upserts so existing deterministic-ID and validation callbacks continue to work identically.
  `ReactivePanachePersistenceProvider` remains available as an explicit opt-in via
  `persistence.provider.class=org.pipelineframework.plugin.persistence.provider.ReactivePanachePersistenceProvider`
  (and `-Apersistence.provider.class=...`) for applications that require managed JPA cascades,
  lazy proxies, `@EntityListeners`, or `@PostPersist`/`@PostUpdate` callbacks.
- `StatelessReactivePersistenceProvider` and `VThreadPersistenceProvider` declare
  `@ParallelismHint(ordering = OrderingRequirement.RELAXED, threadSafety = ThreadSafety.SAFE)`.
  `ReactivePanachePersistenceProvider` remains `STRICT_ADVISED` / `UNSAFE` due to its context-bound
  stateful `Mutiny.Session`; `PersistenceManager` unwraps CDI client proxies and interceptor
  subclasses when inspecting provider `@ParallelismHint` annotations, and `PersistenceService`
  isolates reactive calls for `UNSAFE` providers onto dedicated duplicated Vert.x contexts when
  Vert.x is available (keeping `AUTO` sequential via `STRICT_ADVISED` while preserving compatibility
  with existing `PARALLEL` monolith configurations).
- Applications whose persistence writes genuinely depend on row insert/update order can override
  ordering explicitly via `persistence.ordering=STRICT_ADVISED|STRICT_REQUIRED|RELAXED` without
  changing providers.
- Generated local side-effect client steps (`LocalClientStepRenderer`) implement `ParallelismHints`
  and `StepSideEffect<T>`, delegating `orderingRequirement()`, `threadSafety()`,
  `supportsStreamExecution()`, and `applyStream(Multi<T>)` to `ReactiveStreamSideEffectService<T>`
  implementations at runtime.
- Generated v3 persistence side-effect beans (`SideEffectBeanService`) override
  `PersistenceService.toPersistenceRepresentation(T)` so single-item and batched paths share the
  same representation mapper while emitting original canonical domain values downstream.
- `StatelessPersistenceEntityValidator` in `pipelineframework-compiler` runs **by default** whenever
  `-Apersistence.provider.class` (or aspect `providerClass`) is unset or selects
  `StatelessReactivePersistenceProvider`, failing compilation early for any targeted persistence
  `@Entity` declaring `@OneToMany`, `@ManyToMany`, `@ElementCollection`, `@EntityListeners`,
  `@PostPersist`, `@PostUpdate`, or `@OneToOne` / `@ManyToOne` with non-empty `cascade` or
  `fetch = LAZY`.

## Rationale

- **Solves the real transaction/context overhead by default:** Promoting
  `StatelessReactivePersistenceProvider` to the default reactive provider with single-transaction
  `StatelessSession.insertMultiple` batching reduces database transaction commits, WAL `fsync`
  round-trips, and Vert.x duplicated context allocations by up to `batch.max-size`× out of the box
  without changing business code or compromising durability before downstream emission.
- **Keeps `ReactiveSideEffectService<T>` minimal:** Splitting `ReactiveStreamSideEffectService<T>`
  keeps ordinary unary side-effect services free of stream capability methods while preserving
  dynamic opt-out for multi-provider services like `PersistenceService`.
- **Preserves Reactive Streams backpressure by construction:** Demand-driven coalescing cannot
  over-prefetch past `AwaitAdmissionCoordinator` and adds zero timer latency on single-item flows.
- **Respects durable execution authority ([ADR-0008](./0008-separate-state-and-replay-authorities.md)):**
  Keeping batching strictly intra-execution avoids a competing cross-execution state buffer inside
  the persistence plugin.
- **Shifts JPA incompatibility left to compile time:** Validating stateless snapshot entities in
  JSR-269 by default catches unsupported cascades, lazy proxies, `@EntityListeners`, and
  post-persist and post-update callbacks during the build while `@PrePersist`/`@PreUpdate` callbacks
  run natively on the stateless provider.

## Consequences

- **`pipelineframework-contracts`:** Additive, backward-compatible `supportsBatch`, `persistBatch`,
  and `persistOrUpdateBatch` on `PersistenceProvider<T>`, and the new
  `ReactiveStreamSideEffectService<T>` sub-interface of `ReactiveSideEffectService<T>`.
- **`pipelineframework-compiler`:** Local side-effect client steps delegate `ParallelismHints` and
  `StepSideEffect` stream execution to `ReactiveStreamSideEffectService<T>`; v3 persistence
  side-effect beans expose `toPersistenceRepresentation(T)`; `StatelessPersistenceEntityValidator`
  runs by default and rejects incompatible managed-JPA features unless a managed provider is
  explicitly selected.
- **`pipelineframework-runtime`:** `StatelessReactivePersistenceProvider` is the default reactive
  provider (with `@PrePersist`/`@PreUpdate` callback invocation and native batching),
  `ReactivePanachePersistenceProvider` is opt-in, `PersistenceService` implements
  `ReactiveStreamSideEffectService<T>`, `StepSideEffect` stream dispatch runs in
  `PipelineStepExecutor`, and new configuration keys `persistence.batch.enabled`,
  `persistence.batch.max-size`, and `persistence.ordering` govern batching and ordering.
- **`pipelineframework`:** Updated architecture, Coffee Machine, developer, configuration,
  operational, and glossary documentation.
