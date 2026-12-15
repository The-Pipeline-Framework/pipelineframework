# Persistence Operations

Operating TPF's zero-ORM SQL snapshot persistence ([ADR-0100](/decisions/0100-compile-time-sql-snapshot-persistence), [ADR-0099](/decisions/0099-demand-driven-intra-execution-persistence-batching)) focuses on four areas: startup configuration verification, explicit schema migration discipline, connection-pool sizing relative to pipeline concurrency, and database-level batching telemetry.

For the architectural model, see [Persistence Plugin](/architecture/persistence). For authoring and migrating from Hibernate/JPA, see [Persistence Development](/develop/persistence).

```mermaid
flowchart LR
    BOOT["Startup\nPersistenceConfigurationGuard"] -->|"Fail-fast invalid config\nor WARN risky policy"| RUN["Steady-State Execution\nDemandDrivenBatchOperator"]
    RUN --> STEP["TPF Step Telemetry\ntpf.step.duration / inflight / reject"]
    RUN --> DB["Database & Pool Telemetry\nxact_commit, xact_rollback,\npool acquire, WAL / locks"]
    STEP --> TRIAGE{"Anomaly?"}
    DB --> TRIAGE
    TRIAGE -->|"High rollback ratio"| DUP["Check duplicate-key policy,\ndialect fallback, or bad rows"]
    TRIAGE -->|"High acquire wait"| POOL["Tune pool max-size vs\nmax-concurrency & batch size"]
    TRIAGE -->|"Missing table / column"| MIG["Apply Flyway / Liquibase\nMETA-INF/pipeline/sql/*.sql"]
```

## Startup configuration guardrails

`PersistenceConfigurationGuard` runs eagerly during Quarkus startup so misconfigurations fail fast in CI or staging rather than surfacing mid-incident:

| Startup signal | Condition | Operator action |
| --- | --- | --- |
| **Boot failure (`IllegalStateException`)** | Unknown `persistence.duplicate-key`, unknown `persistence.sql.dialect`, `persistence.batch.max-size < 1`, `persistence.vertx-context-timeout-seconds < 1`, unknown `persistence.ordering`, or unresolvable `persistence.provider.class` | Fix configuration before deploying; rolling pods will not pass startup. |
| **`WARN` at boot** | `persistence.batch.enabled=true` (`max-size > 1`) paired with `persistence.duplicate-key=fail` | Switch to `persistence.duplicate-key=ignore` or `upsert` with deterministic snapshot IDs unless partial-redrive failures on in-flight commit crashes are intentionally desired. |
| **`WARN` at boot** | Batching disabled (`batch.enabled=false` or `max-size=1`) on a `RELAXED` provider without an explicit `persistence.ordering` override under `pipeline.parallelism=AUTO` or `PARALLEL` | Confirm single-row concurrent writes are safe for your schema; set `pipeline.parallelism=SEQUENTIAL` if same-key arrival order matters. |
| **`INFO` at boot** | `persistence.batch.enabled=true` (`max-size > 1`) with a custom provider reporting `supportsBatch() == false` | Expected only when using a custom single-item `PersistenceProvider`; otherwise check `persistence.provider.class`. |

Alert on unexpected startup `WARN` lines in production deployments so configuration drift is caught during canary rollout.

## Schema lifecycle in production

Keep `persistence.schema.auto-create=false` (the default) in production:

1. Build-time DDL emitted to `META-INF/pipeline/sql/<table_name>.sql` is deterministic and idempotent (`CREATE TABLE IF NOT EXISTS`), making it the baseline for your Flyway or Liquibase migration scripts.
2. Add read-side secondary indexes, retention partitioning, and `ALTER TABLE` evolution steps in your migration scripts rather than relying on runtime DDL.
3. Run additive schema migrations **before** rolling out pods that write new snapshot columns so mixed-version pods during a rolling deployment never hit `column does not exist` errors.

::: warning Rolling upgrades with schema changes
Because `SnapshotSqlAdapter<T>` binds every declared column in positional `INSERT` statements, adding a non-null column without a default breaks older pods still writing the previous record version. Follow expand-and-contract migrations: add nullable or defaulted columns first, roll out the new application pods, backfill and verify any historical `NULL` rows, and only then tighten `NOT NULL` constraints in a later migration.
:::

## Provider and connection-pool sizing

### Reactive SQL (`ReactiveSqlPersistenceProvider`)

`ReactiveSqlPersistenceProvider` runs non-blocking batches over `io.vertx.mutiny.sqlclient.Pool` (`quarkus-reactive-pg-client`):

- **One in-flight batch per stream:** For each active `Multi` stream, `DemandDrivenBatchOperator` keeps at most one database transaction in flight at a time, coalescing up to `min(persistence.batch.max-size, outstandingDownstreamDemand)` items (default `64`).
- **Sizing the reactive pool (`quarkus.datasource.reactive.max-size`):** Size each pod's pool to match concurrent pipeline executions (or concurrent scalar `Uni` continuations in `QUEUE_ASYNC` post-await fan-out) rather than total record count, and always budget `pods × max-size + other clients` well below the database's `max_connections` (or PgBouncer pool limit). Under batched `Multi` streams, a modest per-pod pool (`10`–`30` connections, scaled to your replica count) saturates PostgreSQL WAL throughput without exhausting database connections.
- **Avoiding over-prefetch around `await:`:** Keep `persistence.batch.max-size` less than or equal to the downstream `pipeline.max-concurrency` / `AwaitAdmissionCoordinator` pending budget so batches commit cleanly without holding unnecessary memory.

### JDBC (`JdbcSqlPersistenceProvider`)

`JdbcSqlPersistenceProvider` executes `PreparedStatement.addBatch()` / `executeBatch()` on a standard `javax.sql.DataSource`, automatically offloading calls from Vert.x event-loop threads onto the Mutiny worker pool:

- **Worker pool vs JDBC pool:** Ensure the Quarkus worker pool (`quarkus.thread-pool.max-threads`) is at least as large as `quarkus.datasource.jdbc.max-size` on high-concurrency JDBC services so worker threads do not queue behind connection acquisition while other non-persistence blocking work waits.
- **Embedded H2 (`jdbc:h2:file:...`):** Embedded H2 serialises table writes internally and does not support native PK-only `INSERT ... ON CONFLICT DO NOTHING` (`ignore` falls back per item on colliding chunks). Keep `quarkus.datasource.jdbc.max-size` modest (for example `8`–`16`) and prefer `persistence.duplicate-key=upsert` (`MERGE INTO ... KEY`) if heavy redrives are expected on H2.

## Monitoring and key signals

Because persistence runs as a TPF side-effect step, combine **TPF step metrics** with **database and connection-pool telemetry** to see both pipeline pacing and write efficiency:

### 1. TPF pipeline and step signals

Monitor persistence side-effect steps (`Persistence*SideEffect*` / `Observe*SideEffectService`):

| Signal | Metric / source | What to watch |
| --- | --- | --- |
| **Step latency (p50 / p95 / p99)** | `tpf.step.duration` filtered by persistence step class | Sustained rise points to DB lock waits, WAL sync saturation, pool exhaustion, or per-item rollback fallback. |
| **In-flight & buffer pressure** | `tpf.step.inflight`, `tpf.step.buffer.queued` | High queued buffer with stable DB latency indicates downstream backpressure (for example `AwaitAdmissionCoordinator` or slow output publishing), not a database bottleneck. |
| **Non-retryable write errors** | `tpf.step.reject.total` / Execution DLQ | Constraint violations (`NOT NULL`, `CHECK`, foreign key, or `duplicate-key=fail` collisions) surface as `NonRetryableException` and move to item reject or DLQ. |

### 2. Database and pool signals (PostgreSQL example)

| Signal | Source | Healthy behaviour | Warning sign |
| --- | --- | --- | --- |
| **Commit coalescing ratio** | `rate(pg_stat_database_xact_commit[5m])` vs `rate(tpf_item_consumed_items_total[5m])` | On streaming `Multi` loads in a dedicated snapshot database, commits per item approach `1 / batch.max-size` (up to ~98% fewer commits at `max-size=64`). | Ratio approaches `1.0` under heavy `Multi` load (check whether batching was disabled, downstream demand is `1`, unrelated DB traffic shares the database, or work is arriving as scalar `Uni` continuations). |
| **Rollback-to-commit ratio** | `rate(pg_stat_database_xact_rollback[5m]) / (rate(pg_stat_database_xact_commit[5m]) + rate(pg_stat_database_xact_rollback[5m]))` | Near `0` on PostgreSQL under `ignore` (`ON CONFLICT DO NOTHING`) and `upsert` (`ON CONFLICT DO UPDATE`). | Sustained rollbacks indicate non-PK constraint violations, `duplicate-key=fail` collisions during redrive, same-batch PK collisions under `upsert`, or a non-native dialect (`mysql` / `h2` under `ignore`) hitting duplicates. |
| **Connection pool wait & utilisation** | Quarkus reactive pool / Agroal JDBC metrics (`agroal_acquire_count`, `agroal_awaiting_count`, `pg_stat_activity`) | Low wait queue and headroom below `max-size`. | Rising `awaiting_count` or connection timeout exceptions mean pool exhaustion or long-running read queries starving snapshot writes. |
| **Lock waits & deadlocks** | `pg_stat_database_deadlocks`, `pg_locks` | Zero deadlocks; minimal lock wait time. | Deadlocks during concurrent `UPSERT` batches across pods indicate overlapping key ranges or multi-pod redrive contention. |

::: tip Why wall-clock throughput may stay flat even when commits drop
In a backpressured pipeline (for example, an `await:` boundary with a bounded provider admission window larger than `1` where an external provider paces completions), `DemandDrivenBatchOperator` coalesces writes within the available downstream demand while still respecting the provider's pace. A healthy persistence optimisation will still show up clearly as a drop in `xact_commit`, DB CPU, and WAL volume even when end-to-end wall clock is bounded by the downstream provider. (By contrast, a `request(1)` downstream sink restricts demand to `1` item at a time, so batching cannot coalesce beyond single-row commits.)
:::

## Alerting and troubleshooting playbook

### Starter alert thresholds

- **Rollback spike (Warning):** `rate(pg_stat_database_xact_rollback[5m]) / (rate(pg_stat_database_xact_commit[5m]) + rate(pg_stat_database_xact_rollback[5m])) > 0.05` for 5 minutes while pipeline traffic is active (always compute over a recent `rate()`/`increase()` window rather than cumulative lifetime counters).
- **Persistence step p99 latency breach (Warning/Critical):** `tpf.step.duration` p99 on persistence side-effect steps exceeds `2×` baseline for 10 minutes while `tpf.step.buffer.queued` stays below downstream saturation.
- **Connection pool saturation (Critical):** Active connections > 90% of `max-size` with non-zero pending acquisition waits for 5 minutes.
- **Schema / SQL fatal errors (Critical):** Any non-zero rate of SQL syntax, missing-table, or missing-column exceptions after a deployment.

### Common failure modes and operator actions

#### 1. Redrive fails immediately with duplicate-key errors

- **Cause:** `persistence.duplicate-key=fail` is active (the default) and a prior execution committed a batch right before crashing (in-flight commit window) or is being re-driven over already-persisted records.
- **Action:** First verify how your snapshot IDs relate to record revisions, and keep in mind that the selected `persistence.duplicate-key` policy applies to normal traffic as well as the redrive while active:
  - **For `persistence.duplicate-key=ignore`:** Deterministic IDs alone are not enough if a mutable business key can share the same ID across different payloads (ignoring the write would still emit the new record downstream while leaving the older row stored). Use `ignore` only when snapshot IDs identify immutable snapshot versions, or after verifying that records sharing an ID have equivalent content.
  - **For `persistence.duplicate-key=upsert`:** Because `upsert` issues an unconditional primary-key update without a revision predicate, neither a pre-redrive check alone nor pausing concurrent writers alone protects shared mutable keys from regression — and out-of-order revisions within the replay itself (for example revision 2 applied before revision 1) will still overwrite the newer revision even when the pre-check passes and concurrent writers are frozen. Before using `upsert` on shared mutable keys without a revision guard, perform a pre-redrive check (confirming no newer revision is already stored), prevent concurrent writes to affected keys for the entire duration of the redrive, **and** ensure revisions within the replay are applied strictly in revision order (or deduplicated to the latest revision) — or instead scope snapshot IDs per revision or enforce a revision guard that prevents older records from overwriting newer ones.

#### 2. High rollback rate and sudden throughput drop during redrive

- **Cause:** Either (a) non-primary-key constraints (`NOT NULL`, `CHECK`, secondary `UNIQUE` index) are failing on incoming records and triggering per-item fallback, (b) `persistence.duplicate-key=upsert` is receiving two items with the same primary key inside a single PostgreSQL batch (`ON CONFLICT DO UPDATE command cannot affect row a second time`), or (c) the deployment is running MySQL or H2 with `ignore`, where every colliding batch must fall back per item.
- **Action:** Inspect application logs for the failing SQL state (`23505` unique violation vs `23502` not-null vs `21000` cardinality violation). For `23505` on a secondary index or `23502`, isolate the offending upstream data via the item reject sink / DLQ. For same-batch PK duplicates under `upsert`, deduplicate upstream or reduce `persistence.batch.max-size` if collisions are expected.

#### 3. Connection pool exhaustion or timeout (`PoolAcquireTimeout`)

- **Cause:** Too many concurrent executions or scalar `QUEUE_ASYNC` continuations competing for a small pool, or long-running ad-hoc read-side queries sharing the same database connection pool.
- **Action:** Separate heavy analytical read-side pools (or read replicas) from the pipeline's write pool, align `pipeline.max-concurrency` with `quarkus.datasource.*.max-size`, and check `pg_stat_activity` for `idle in transaction` sessions from external clients.

#### 4. Graceful shutdown and in-flight batch drain

When pods receive `SIGTERM`, `PipelineShutdownCoordinator` marks `/q/health/ready` as `DOWN` (`state=DRAINING`), stops pollers/new admissions, and waits up to `quarkus.shutdown.timeout` for in-flight batches to commit and emit downstream before Quarkus closes the Vert.x `Pool` or JDBC `DataSource`. Enable build-time pre-shutdown delay (`quarkus.shutdown.delay-enabled=true`) and set Kubernetes `terminationGracePeriodSeconds` above `quarkus.shutdown.delay + quarkus.shutdown.timeout` (see [Health Checks](/operate/observability/health-checks#graceful-shutdown-and-readiness-drain)).
