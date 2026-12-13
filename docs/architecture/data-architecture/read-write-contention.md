# Reads, writes, and why mixed-load contention rarely happens

When engineers see high-throughput persistence numbers — particularly zero-ORM batched SQL snapshot inserts — a fair question follows almost immediately:

> *"That is fine for a pure write benchmark, but what happens under a realistic mixed read and write workload?"*

In a conventional ORM-centric application, mixed read/write contention is real and hard to tune away. In a well-designed TPF application, the data architecture removes most of the causes before a query ever reaches PostgreSQL.

## Why mixed read/write contention happens in stateful-ORM services

Traditional layered services often mix reading, business logic, and mutation inside the same shared database tables and session lifecycle:

- **Mid-flow re-fetching:** a service passes an identifier through several layers, and each layer calls `repository.findById(...)` to reconstruct state it already knew earlier.
- **Implicit lazy loading:** traversing an entity association fires hidden `SELECT` statements inside an open persistence context, coupling read timing to transaction duration.
- **In-place mutation of hot rows:** multiple requests read and `UPDATE` the same aggregate rows concurrently, creating row-lock queues, optimistic-lock retries, and dead-tuple churn.
- **Long-lived transactions:** keeping an ORM session open while running business rules or calling external services holds database locks and pins MVCC snapshot horizons.

Under that design, reads and writes continuously fight over the same sessions, connections, and mutable rows.

## How TPF changes the workload shape

TPF separates **carrying known facts**, **observing fresh state**, and **persisting execution history** into distinct architectural roles:

```mermaid
flowchart TD
    subgraph ORM["Conventional stateful-ORM service"]
        direction LR
        R1["Request"] --> S1["Open JPA Session"]
        S1 <-->|"re-fetch & lazy SELECTs"| HOT[("Shared mutable rows")]
        S1 -->|"in-place UPDATE locks"| HOT
    end

    subgraph TPF["TPF immutable dataflow"]
        direction LR
        IN["Input"] --> STEP["Pure steps\n(carry typed facts forward)"]
        STEP -->|"explicit Query\n(only when fresh state needed)"| READ[("Read model / cache /\nQuery store")]
        STEP -->|"compiled SQL batch INSERT\n(immutable snapshot)"| SNAP[("Append-only snapshot tables")]
        UI["Separate frontend / API"] -->|"MVCC SELECT\n(no writer locks)"| SNAP
    end
```

Four architectural properties eliminate most ORM-style read/write interference:

1. **Known facts travel with the pipeline.** If an earlier step already knows a customer's address or payment metadata, downstream steps receive it in their typed input rather than querying the database again. See [Data coupling](/architecture/data-architecture/carry-data-computation).
2. **Persistence records immutable snapshots.** `PersistenceService` writes flat, execution-scoped snapshot records with `INSERT` rather than mutating shared aggregate graphs in place (configuring `persistence.duplicate-key=ignore` or `upsert` with deterministic IDs keeps redrives idempotent).
3. **Fresh reads are explicit `Query` boundaries.** When a step genuinely needs current external or database state, it declares a `Query`. That lookup is decoupled from the write side effect and can be tuned independently with read models, caching, parameterised SQL queries, or dedicated query stores. See [Query and Command](/architecture/data-architecture/query-command).
4. **External waits never hold database transactions open.** `await:` boundaries and `Command` effects execute outside persistence transactions, so slow downstream providers never pin database sessions or locks.

## What happens when a separate frontend reads while a pipeline writes

Suppose a pipeline is ingesting and persisting a high-volume stream of records while a separate web frontend, operator dashboard, or API is querying those same tables concurrently.

What are the odds of readers and writers blocking each other on PostgreSQL?

```mermaid
flowchart LR
    PIPE["Pipeline execution\n(1 stream, SQL batch <= 64)"] -->|"short INSERT tx\nup to 98% fewer commits"| PG[("PostgreSQL (MVCC)")]
    FE["Frontend / API readers\n(concurrent SELECTs)"] -->|"snapshot read\nnever blocked by INSERT"| PG
    PG -->|"lower WAL fsync & CPU\nmore headroom for reads"| HEAD["Predictable read latency"]
```

In practice, lock-level blockage between readers and writers is effectively zero — and zero-ORM batched SQL writes improve concurrency for readers compared with single-row writes:

- **PostgreSQL MVCC isolates readers from writers.** Under Multi-Version Concurrency Control, ordinary snapshot `SELECT` queries never block `INSERT`s, and `INSERT`s never block them (unlike locking reads such as `SELECT ... FOR UPDATE`). A reader sees a consistent snapshot without waiting on an in-flight persistence batch.
- **Transactions stay very short.** Coalescing up to `persistence.batch.max-size` rows into a single compiled SQL batch transaction — via `ReactiveSqlPersistenceProvider` (Vert.x `Pool.executeBatch`) or `JdbcSqlPersistenceProvider` (`PreparedStatement.executeBatch`), with zero ORM session layer and native `ON CONFLICT` handling on PostgreSQL — keeps each commit brief (around `4 ms` per 64-row batch on the measured Vert.x `Pool.executeBatch` path in unthrottled PostgreSQL 17 profiling). Short transactions let MVCC snapshot horizons advance promptly and keep autovacuum predictable.
- **Append-only snapshots avoid hot-row lock queues.** Because each execution persists immutable snapshot rows rather than repeatedly executing in-place `UPDATE`s on the same mutable record, there is no row-lock contention and minimal dead-tuple / vacuum churn.
- **Fewer commits leave *more* headroom for reads.** On sustained `Multi` streams approaching full 64-row batches, reducing PostgreSQL commits by up to 98% dramatically lowers WAL `fsync` traffic, lock-manager churn, and database CPU — leaving more shared capacity available for concurrent `Query` steps and external readers than one-transaction-per-row persistence ever did (sparse streams and scalar inputs still commit individually without waiting).

## Where real contention can still happen

Eliminating ORM session contention does not mean physical database resources are infinite. Three operational boundaries still matter under heavy load:

| Contention surface | Why it happens | How to handle it |
| --- | --- | --- |
| **Connection pool or I/O saturation** | A large write burst sharing the exact same datasource pool or disk bandwidth with latency-sensitive frontend queries can starve readers of connections or I/O. | Isolate read and write connection pools, or route read-heavy frontends and `Query` projections to a PostgreSQL read replica when replica lag is acceptable. |
| **Concurrent `UPSERT` writers on the same key** | MVCC prevents reader/writer blocking, not *writer/writer* blocking. Two pods executing `UPSERT` against the same primary key concurrently still serialise on PostgreSQL's row lock. | Prefer append-only snapshot keys where possible, partition work by key, or add optimistic versioning if concurrent mutations to one key are expected. See [Rollbacks, conflicts, and race conditions](/architecture/persistence#rollbacks-conflicts-and-race-conditions). |
| **Over-indexed snapshot tables** | Every secondary index must be maintained on every `INSERT`, increasing write amplification and WAL volume. | Keep snapshot tables lean and index only the lookup patterns your queries and frontends actually execute. |

## Summary comparison

| Concern | Conventional stateful ORM | TPF immutable dataflow + zero-ORM SQL batching |
| --- | --- | --- |
| **Intra-flow reads** | Repeated `findById` calls and lazy proxy loads | Known facts carried forward in typed pipeline values |
| **Fresh lookups** | Interleaved inside the same mutable session | Explicit `Query` boundaries tuned independently |
| **Write shape** | In-place `UPDATE`s across shared entity graphs | Append-only immutable snapshots in short compiled SQL batches |
| **Reader vs. writer locks** | Shared sessions, long transactions, hot-row locks | PostgreSQL MVCC isolates `SELECT` from short batched `INSERT`s |
| **Where to tune** | Session flushing, fetch joins, lock timeouts | Read/write pool isolation, replicas, lean indexes |

## Related reading

- [Persistence Plugin Architecture](/architecture/persistence) — zero-ORM SQL snapshot providers, demand-driven batching, rollback isolation, and startup guardrails.
- [Persistence (Develop)](/develop/persistence) — snapshot authoring, reactive vs JDBC providers, schema management, and Hibernate migration.
- [Persistence Operations](/operate/persistence) — connection pool budgeting, read-replica isolation, metrics, and redrive recovery.
- [ADR-0100: Compile-time SQL snapshot persistence without ORM](/decisions/0100-compile-time-sql-snapshot-persistence) — why core persistence dropped Hibernate in favour of compile-time SQL adapters.
- [Data coupling](/architecture/data-architecture/carry-data-computation) — why carrying known facts beats mid-flow database lookups.
- [Query and Command](/architecture/data-architecture/query-command) — separating fresh observations from external effects.
- [Coffee Machine: Will JPA become a forbidden relic?](/architecture/coffee-machine/bring-your-existing-app/jpa-is-not-a-crime) — keeping JPA where it fits without making an open session the co-author of the flow.
- [Coffee Machine: Why not just batch every database write across the whole service?](/architecture/coffee-machine/keep-it-sane-in-production/batch-writes-without-breaking-boundaries) — keeping pages, Await units, and persistence batches distinct.
