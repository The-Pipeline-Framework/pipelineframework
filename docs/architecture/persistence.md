# Persistence Plugin

Persistence stores pipeline data without changing the flow itself. In practical terms, this gives developers saved application records they can query later from downstream APIs, reports, or user interfaces.

This is one of the central state capabilities in The Pipeline Framework (TPF). Business functions remain focused on typed domain transformations, while the persistence plugin stores the resulting snapshots in a way that fits reactive execution, backpressure, and durable recovery cleanly.

::: tip Runtime Scope
The current persistence implementation is Quarkus/Mutiny-oriented. Spring Boot applications integrate as ADR-0094 foreign function hosts rather than hosting the Quarkus persistence plugin; see [Spring Support Status](/develop/spring-support). For the broader state map, see [State Model](/architecture/state-model).
:::

## What it does

- Observes stream elements at declared aspect positions (typically `AFTER_STEP`) and persists them
- Persists canonical immutable Java `record`s directly — or optional dedicated snapshot representations when configured — using compile-time-generated adapters (`SnapshotSqlAdapter<T>` for SQL or `SnapshotDocumentAdapter<T>` for MongoDB and DynamoDB) with zero ORM runtime
- Returns the original canonical element downstream unchanged, only after the write commits
- Keeps core `persistence-plugin` database-free while database-specific driver plugins (`persistence-sql-plugin`, `persistence-mongodb-plugin`, and `persistence-dynamodb-plugin`) supply reactive/JDBC SQL, reactive MongoDB, or non-blocking AWS DynamoDB providers and validate snapshot mappings, keys, TTL fields, and codecs at compile time

If you are looking for the broader value story behind persistence plus caching, start with [State, Replay, and Queryable Data](/value/state-replay-and-queryable-data) and [Cache vs Persistence](/architecture/caching/cache-vs-persistence).

Persistence pairs naturally with external [Query](/develop/connectors/catalogue) connectors. Query connectors capture read-side facts from existing databases or external systems (including MongoDB via `query-mongodb-connector`, AWS DynamoDB via `query-dynamodb-connector`, and legacy JPA schemas via optional `query-jpa` / `query-hibernate-reactive` connectors); the persistence plugin stores the resulting business outputs as durable application snapshots without pulling Hibernate or JPA into TPF core.

## Provider landscape

Core `persistence-plugin` owns the database-free persistence orchestration (`PersistenceService`, `PersistenceManager`, `DemandDrivenBatchOperator`, `SnapshotDocumentAdapterRegistry`, and configuration guards), while companion driver plugins implement the portable `PersistenceProvider<T>` SPI ([ADR-0100](/decisions/0100-compile-time-sql-snapshot-persistence), [ADR-0104](/decisions/0104-mongodb-snapshot-persistence-and-query-connector), [ADR-0105](/decisions/0105-dynamodb-snapshot-persistence-and-query-connector)):

| Plugin & Provider | Execution model | Default parallelism hints | Native batch & conflict support | Best fit |
| --- | --- | --- | --- | --- |
| `persistence-sql-plugin`: `ReactiveSqlPersistenceProvider` *(default SQL on Quarkus)* | Vert.x Mutiny `Pool` (`quarkus-reactive-pg-client`, `executeBatch`) | `RELAXED`, `SAFE` | `INSERT`, `ON CONFLICT ("<pk>") DO NOTHING`, `ON CONFLICT ("<pk>") DO UPDATE` | Default for Quarkus reactive pipelines persisting relational snapshots |
| `persistence-sql-plugin`: `JdbcSqlPersistenceProvider` *(portable / Virtual Threads / H2)* | Standard `javax.sql.DataSource` + `PreparedStatement.addBatch()`, automatically offloaded off Vert.x event-loop threads (`Context.isOnEventLoopThread()`) | `RELAXED`, `SAFE` | Dialect-driven `INSERT`, native PK-targeted ignore (PostgreSQL), native PK-targeted upsert (PostgreSQL/H2); plain `INSERT` + per-item fallback where a dialect lacks PK-only conflict targeting (MySQL, H2 `ignore`) | Embedded H2 apps, virtual-thread Quarkus deployments, and portable JDBC runtimes (no `quarkus-reactive-pg-client` required) |
| `persistence-mongodb-plugin`: `MongoPersistenceProvider` *(NoSQL document store)* | Quarkus `ReactiveMongoClient` (`quarkus-mongodb-client`, ordered `bulkWrite` / `insertMany`) | `RELAXED`, `SAFE` | Ordered `insertMany` (`fail` with partial-batch prefix reporting), atomic `_id`-targeted `$setOnInsert` upsert (`ignore`), atomic `replaceOne` upsert (`upsert`) | Quarkus reactive pipelines persisting nested canonical records directly as BSON documents in MongoDB |
| `persistence-dynamodb-plugin`: `DynamoDbPersistenceProvider` *(AWS DynamoDB)* | AWS SDK v2 `DynamoDbAsyncClient` (`quarkus-amazon-dynamodb`, conditional `PutItem` and 25-item `BatchWriteItem`) | `RELAXED`, `SAFE` | Ordered conditional `PutItem` (`fail` with exact committed prefix reporting), first-write-wins bounded-concurrent conditional `PutItem` (`ignore`), 25-item chunked `BatchWriteItem` with unprocessed-item backoff (`upsert`), plus `@SnapshotTtl` epoch-seconds TTL | AWS-native and serverless Quarkus pipelines persisting canonical records in single-table or per-entity DynamoDB tables |

```mermaid
flowchart LR
    REC["Canonical Immutable Record\n(direct or mappings.persistence)"] --> COMP["pipelineframework-compiler\n(Build Time)"]
    COMP --> SQL_ADP["SnapshotSqlAdapter<T>\n+ META-INF/pipeline/sql/*.sql"]
    COMP --> DOC_ADP["SnapshotDocumentAdapter<T>\n(Zero-reflection DocumentSink binder)"]
    SQL_ADP --> CORE["persistence-plugin\n(DB-free core)"]
    DOC_ADP --> CORE
    CORE -->|"persistence-sql-plugin"| RX["ReactiveSqlPersistenceProvider\n/ JdbcSqlPersistenceProvider"]
    CORE -->|"persistence-mongodb-plugin"| MDB_P["MongoPersistenceProvider\n(ReactiveMongoClient)"]
    CORE -->|"persistence-dynamodb-plugin"| DDB_P["DynamoDbPersistenceProvider\n(DynamoDbAsyncClient)"]
    RX --> DB[("Relational Database\n(PostgreSQL / MySQL / H2)")]
    MDB_P --> MDB[("MongoDB")]
    DDB_P --> DDB[("Amazon DynamoDB")]
```

To pin a specific provider in production, set `persistence.provider.class=<fqcn>` (and keep `-Apersistence.provider.class=<fqcn>` or `-Apersistence.backend=sql|document|both` aligned when configuring build-time options).

At build time, `pipelineframework-compiler` selects the matching backend (`PersistenceBackendSelector`) and inspects every targeted persistence type:

1. **SQL (`persistence-sql-plugin`):** `SnapshotSqlValidator` validates the schema and generates a CDI `@ApplicationScoped` `SnapshotSqlAdapter<T>` bean plus deterministic SQL DDL under `META-INF/pipeline/sql/<table_name>.sql` for Flyway, Liquibase, or opt-in dev/test bootstrap (`persistence.schema.auto-create=true`).
2. **Document / NoSQL (`persistence-mongodb-plugin`, `persistence-dynamodb-plugin`):** `SnapshotDocumentValidator` validates keys, `@SnapshotTtl` fields, nested structures, cycles, and `DocumentCodec<T, S>` bindings and generates a zero-reflection `@ApplicationScoped` `SnapshotDocumentAdapter<T>` bean that maps keys, preserves nested records/collections/maps, emits TTL epoch seconds, and omits absent `Optional<T>` fields per [ADR-0016](/decisions/0016-field-presence-nullability-and-compatibility).

Types that lack a resolvable primary key, declare unsupported field types without a registered `ColumnCodec<T, S>` or `DocumentCodec<T, S>`, or produce conflicting field names fail compilation early rather than failing at runtime.

## Demand-driven intra-execution batching

Early reactive ORM designs bound every single `INSERT` to its own transaction and Vert.x duplicated context to keep a managed session safe across threads. With compile-time snapshot persistence (`ReactiveSqlPersistenceProvider`, `JdbcSqlPersistenceProvider`, `MongoPersistenceProvider`, and `DynamoDbPersistenceProvider`), TPF lifts that single-row bottleneck on streaming (`Multi`) boundaries using **demand-driven ("coalesce-while-busy") batching** ([ADR-0099](/decisions/0099-demand-driven-intra-execution-persistence-batching), [ADR-0100](/decisions/0100-compile-time-sql-snapshot-persistence), [ADR-0104](/decisions/0104-mongodb-snapshot-persistence-and-query-connector), [ADR-0105](/decisions/0105-dynamodb-snapshot-persistence-and-query-connector)).

Instead of buffering for a fixed count or waiting on a flush timer, `DemandDrivenBatchOperator` obeys two simple rules:

1. **Zero timer stall:** When idle, the first arriving item starts a write immediately. A single-item stream or low-traffic REST flow pays zero batching delay.
2. **Coalesce while busy, strictly bounded by downstream demand:** While a write is in flight, items that arrive from upstream accumulate up to `min(persistence.batch.max-size, outstandingDownstreamDemand)` and execute together in the next batch (a single SQL transaction via `Pool.withTransaction(...executeBatch)` / JDBC `PreparedStatement.executeBatch()`, an ordered MongoDB `insertMany` / `bulkWrite`, or DynamoDB ordered conditional `PutItem` / 25-item `BatchWriteItem` chunks).

```mermaid
flowchart TD
    UP["Upstream Multi\n(intra-execution stream)"] -->|"request <= min(batch.max-size, downstream demand)"| OP["DemandDrivenBatchOperator\n(no timers, no over-prefetch)"]
    OP -->|"policy=ignore + native ignore"| IGN["persistBatchIgnore\n(ON CONFLICT (pk) DO NOTHING)"]
    OP -->|"policy=upsert + native upsert"| UPS["persistOrUpdateBatch\n(ON CONFLICT (pk) DO UPDATE)"]
    OP -->|"policy=fail or non-native dialect"| TX["persistBatch\n(plain INSERT batch)"]
    IGN -->|"Commit OK"| EMIT["Emit original canonical items downstream\n(durability before emission)"]
    UPS -->|"Commit OK"| EMIT
    TX -->|"Commit OK"| EMIT
    IGN -->|"Transient DB error"| RETRY["Propagate retryable failure\n(TPF retry handles it)"]
    UPS -->|"Transient DB error"| RETRY
    TX -->|"Transient DB error"| RETRY
    IGN -->|"Non-PK constraint error"| FALL["Per-item fallback on failing chunk only"]
    UPS -->|"Non-transient error"| FALL
    TX -->|"Duplicate key (ignore/fail)\nor non-transient constraint error"| FALL
    FALL -->|"Valid rows persist;\nignore skips dup;\nfail wraps NonRetryableException"| EMIT
```

Key invariants of this model:

- **Durability before emission:** No item in a batch is emitted to the next step until its database transaction commit is confirmed. If the process crashes before the database commits the transaction, the database rolls back and none of those items have moved downstream. If the process crashes while a commit request is already in flight or after commit is confirmed but before downstream emission, the database may still have committed the rows without downstream acknowledgement, so recovery can re-encounter already-committed rows; pair batched persistence with an idempotent `persistence.duplicate-key` policy (`ignore` or `upsert`) and deterministic snapshot IDs.
- **Native conflict SQL without rollback cascades:** When `persistence.duplicate-key=ignore` runs against a dialect with safe primary-key-targeted ignore (PostgreSQL `ON CONFLICT ("<pk>") DO NOTHING`), `PersistenceService` invokes `persistBatchIgnore` directly — redriving already-committed batches in a single transaction without rolling back or falling back per item, while still failing and isolating non-primary-key constraint violations (`NOT NULL`, `CHECK`, foreign-key, or secondary unique constraints). When `persistence.duplicate-key=upsert` runs against a primary-key-targeted upsert dialect (PostgreSQL `ON CONFLICT ("<pk>") DO UPDATE` or H2 `MERGE INTO ... KEY ("<pk>")`), `PersistenceService` invokes `persistOrUpdateBatch` directly on the first round-trip. Because MySQL's `ON DUPLICATE KEY UPDATE` triggers on any unique index rather than exclusively on the primary key, `MySqlDialect` declines both primary-key-only native shortcuts and falls back safely to plain `INSERT` + per-item isolation.
- **Exact conflict and rejection isolation:** On dialects without native primary-key-only ignore (MySQL and H2), on `fail`, or on any non-primary-key constraint failure, only the failing chunk falls back to per-item persistence so valid sibling rows commit under `ignore`, whereas under `fail` (or any non-duplicate constraint error) rows before the first failing item commit before the stream terminates at that item without writing later rows.

### Rollbacks, conflicts, and race conditions

A natural question when moving from one-write-per-row to batched writes is: *if `r1` and `r2` share a batch and `r2` fails, what happens to `r1`?*

- **Relational SQL (`persistence-sql-plugin`):** Each batch executes inside one SQL transaction. When a batch write (`executeBatch([r1, r2, r3])`) fails on `r2`, the database rolls back the entire transaction so none of `[r1, r2, r3]` has committed or moved downstream, and `PersistenceService` automatically isolates the failing chunk per item.
- **NoSQL partial-commit reporting (`persistence-mongodb-plugin` and `persistence-dynamodb-plugin`):** Document and DynamoDB batch writes do not wrap an arbitrary batch in one multi-item rollback transaction. Instead, ordered `fail` batches (`MongoPersistenceProvider` ordered `insertMany`, `DynamoDbPersistenceProvider` ordered conditional `PutItem`) and sequential DynamoDB 25-item `BatchWriteItem` chunks surface `PartialBatchPersistenceException` carrying the **exact confirmed committed prefix** (`0..k-1`), allowing `DemandDrivenBatchOperator` to emit already-committed prefix items downstream before terminating with the failure (without ever emitting unconfirmed items). Pair batched persistence with `persistence.duplicate-key=ignore` or `upsert` and deterministic snapshot IDs for idempotent recovery.

For SQL batches, rollback of the batch attempt is followed immediately by scoped recovery before anything is emitted downstream:

1. **Batch rollback without premature emission:** When a batch write (`executeBatch([r1, r2, r3])`) fails on `r2` (for example due to a duplicate key under `fail`, a non-native dialect, or a constraint violation), the database rolls back the entire transaction. None of `[r1, r2, r3]` has been committed or emitted downstream.
2. **Automatic chunk isolation (`PersistenceService`):**
   - **Native `ignore` (`persistence.duplicate-key=ignore` on PostgreSQL):** Primary-key duplicates are skipped atomically inside the batch (`ON CONFLICT ("<pk>") DO NOTHING`) with zero rollback and zero fallback. Non-primary-key constraint violations (including secondary `UNIQUE` indexes returning SQLSTATE `23505`) still abort the batch and fall back per item below; because native `persistIgnore` already handled primary-key conflicts at the database, per-item recovery propagates those remaining violations rather than ignoring them, committing any valid prefix before the first failing row and then terminating the stream at that failing row without inserting later rows.
   - **Native `upsert` (`persistence.duplicate-key=upsert` on PostgreSQL / H2):** Executes `persistOrUpdateBatch([r1, r2, r3])` directly on the first round-trip (PostgreSQL `ON CONFLICT ("<pk>") DO UPDATE`; H2 `MERGE INTO ... KEY ("<pk>")`). If that fails non-transiently (for instance, a secondary `UNIQUE` or `CHECK` violation, or two items in the same batch sharing the same primary key under PostgreSQL `ON CONFLICT DO UPDATE`), it falls back to per-item sequential execution below, committing the valid prefix and failing at any secondary unique or non-duplicate constraint error. On MySQL, `upsert` runs plain `INSERT` first and falls back per item on a duplicate conflict so only positively identified primary-key conflicts (`PRIMARY`, error `1062` / SQLSTATE `23000`) invoke single-row `ON DUPLICATE KEY UPDATE`, while secondary `UNIQUE` index conflicts (including localised messages) fail closed and leave existing rows unchanged. (Note that MySQL's `ON DUPLICATE KEY UPDATE` has no `ON CONFLICT (pk)` clause, so if a concurrent transaction deletes the PK row and moves its secondary unique value onto another row between the failed `INSERT` and `ON DUPLICATE KEY UPDATE`, MySQL can match the secondary index; prefer PostgreSQL when tables combine secondary unique indexes with concurrent deletes and upserts.)
   - **Duplicate key (`ignore` on non-native dialects / `fail`) or non-transient constraint error:** Replays only the failing chunk sequentially, one transaction per item:
     - `r1` commits in its own transaction.
     - Under `ignore`, primary-key duplicate `r2` is ignored and `r3` commits in its own transaction, emitting `[r1, r2, r3]` (secondary `UNIQUE` constraint violations still fail at `r2` as non-PK constraint errors).
     - Under `fail` (or any non-duplicate constraint error), `r2` fails with `NonRetryableException`, and `DemandDrivenBatchOperator` emits the already-committed `r1` downstream *before* terminating the stream with `r2`'s error (`r3` is never inserted).
   - **Transient database error (connection reset, deadlock, serialisation timeout):** The chunk retries under the step's configured retry policy. Deadlocks and pre-commit failures roll back cleanly, whereas a connection reset *after* commit (before confirmation reaches the client) leaves the outcome uncertain — the database may have committed the batch without client acknowledgement. Recovery must therefore be idempotent (pair batched persistence with `persistence.duplicate-key=ignore` or `upsert` and deterministic snapshot IDs).

The resulting database state and downstream stream under `ignore` and `fail` match single-item sequential execution, while colliding chunks pay one rolled-back batch plus per-item fallback rather than slowing down clean chunks.

For **same-key ordering and concurrent races**:

- **Within one intra-execution stream (`Multi`):** When batching is active, `DemandDrivenBatchOperator` executes **one batch in flight at a time in arrival order** — it never overlaps two batches for the same stream. If `r1` and `r2` in the same chunk target the same primary key, rollback + per-item fallback executes `r1` then `r2` strictly in order.
- **When batching is disabled (`persistence.batch.enabled=false` or `max-size=1`):** Because `ReactiveSqlPersistenceProvider` and `JdbcSqlPersistenceProvider` declare `OrderingRequirement.RELAXED`, `pipeline.parallelism=AUTO` and `PARALLEL` execute single-row writes concurrently. If your domain mutates the same primary key in arrival order and you disable batching, set `pipeline.parallelism=SEQUENTIAL` — `persistence.ordering=STRICT_ADVISED` preserves order under `pipeline.parallelism=AUTO` but allows concurrent writes under `PARALLEL`, while `STRICT_REQUIRED` requires `pipeline.parallelism=SEQUENTIAL` and fails under `AUTO` or `PARALLEL`.
- **Across concurrent pods (`UPSERT`):** Concurrent pods racing on the same key follow last-write-wins semantics; a batch rollback + per-item retry widens the write window for sibling rows by one round-trip, which is equivalent to concurrent single-row upserts unless optimistic locking or domain-level sequencing is used.

### Startup configuration guardrails

`PersistenceConfigurationGuard` validates persistence configuration eagerly at Quarkus startup so configuration mistakes fail fast or surface immediately in boot logs:

- **Fail-fast at boot (`IllegalStateException`):** unknown `persistence.duplicate-key` values (must be `fail`, `ignore`, or `upsert`), unknown `persistence.sql.dialect` values in `persistence-sql-plugin` (must be `postgresql`, `mysql`, or `h2`), missing MongoDB database configuration in `persistence-mongodb-plugin` (`persistence.mongodb.database` / `quarkus.mongodb.database`), `persistence.batch.max-size < 1`, `persistence.vertx-context-timeout-seconds < 1`, unknown `persistence.ordering` values, or an unresolvable `persistence.provider.class`.
- **Startup warnings (`WARN`):**
  - Batching active (`batch.enabled=true`, `batch.max-size > 1`) with `persistence.duplicate-key=fail` — warns that a crash during an in-flight commit or before downstream emission will fail redrive on already-committed rows unless `ignore` or `upsert` is used with deterministic snapshot IDs.
  - Batching disabled on a `RELAXED` provider without an explicit `persistence.ordering` override under `pipeline.parallelism=AUTO` or `PARALLEL` (suppressed under `SEQUENTIAL`) — warns that single-row writes may execute concurrently out of arrival order.
- **Startup info (`INFO`):** `persistence.batch.enabled=true` with `persistence.batch.max-size > 1` paired with a custom non-batching provider (`supportsBatch() == false`) notes that single-item transactions remain active.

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

- `ReactiveSqlPersistenceProvider` and `JdbcSqlPersistenceProvider` declare `ThreadSafety.SAFE` and `OrderingRequirement.RELAXED`, allowing `pipeline.parallelism=AUTO` to run flat snapshot persistence without forcing sequential execution and without allocating a fresh duplicated Vert.x context per call. Even when batching is disabled, concurrent single-row transactions allow PostgreSQL's WAL group commit to amortise `fsync` overhead safely.
- Custom `PersistenceProvider` implementations that declare `ThreadSafety.UNSAFE` are automatically isolated onto a fresh duplicated Vert.x context per operation whenever Vert.x is available.
- When a specific workload genuinely requires strict write ordering (for example, sequential mutations against the same primary key), override ordering explicitly with `persistence.ordering=STRICT_ADVISED` or `persistence.ordering=STRICT_REQUIRED` without changing providers.
- Generated local side-effect client steps implement `ParallelismHints` and delegate `orderingRequirement()` and `threadSafety()` to the injected `PersistenceService` at runtime, keeping runtime enforcement aligned with the selected provider and `persistence.ordering`.

## Module layout and configuring the aspect

The persistence plugin is split into three composable pieces:

1. **Core plugin library:** the database-free `org.pipelineframework:persistence-plugin` artefact owned by `pipelineframework-runtime`.
2. **Driver plugin library:** `org.pipelineframework:persistence-sql-plugin` (reactive PostgreSQL/MySQL and JDBC SQL providers), `org.pipelineframework:persistence-mongodb-plugin` (reactive MongoDB document provider), or `org.pipelineframework:persistence-dynamodb-plugin` (non-blocking AWS DynamoDB provider), all version-managed by `pipelineframework-bom`.
3. **Service host module:** for example, `persistence-svc` (in modular/HA layouts) or `monolith-svc` (in monolith layouts), which depends on your `common` module (domain types and mappers), `persistence-plugin`, the chosen driver plugin, and its matching Quarkus client extension (`quarkus-reactive-pg-client`, `quarkus-jdbc-*`, `quarkus-mongodb-client`, or `quarkus-amazon-dynamodb`).

Declare the persistence plugin in `pipeline.tpl` and attach it where records should be persisted with `and persist`:

```tpl
plugin persist = org.pipelineframework.plugin.persistence.PersistenceService

pipeline of PricedOrder: main and persist
  validate RawOrder and persist
  price ValidatedOrder and persist
```

The framework expands this into side-effect steps that observe the stream. Attaching `and persist` on a step runs `AFTER_STEP` (observing that step's output); attaching `and persist` on the `pipeline of ...` header runs `BEFORE_STEP` on pipeline ingress (capturing the first input boundary).

`AFTER_STEP` observes the output of a step (equivalently the next step's `BEFORE_STEP`). A single position therefore captures every interior boundary except one cap: `AFTER_STEP` misses the initial input boundary, and `BEFORE_STEP` misses the final output boundary. Attach `and persist` to both the pipeline header and the steps when you need both caps.

See [Persistence Development & Migration](/develop/persistence) for authoring, codecs, DDL, and Hibernate/JPA migration, [Using plugins](/develop/using-plugins) for aspect wiring, [Persistence Configuration](/develop/configuration/all-settings#persistence-configuration) for every runtime property, and [Persistence Operations](/operate/persistence) alongside [Await Boundary Operations](/operate/await-boundaries) for monitoring and operational recovery guidance.
