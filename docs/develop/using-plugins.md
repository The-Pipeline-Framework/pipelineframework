# Using plugins

Plugins let you add cross-cutting capabilities (like persistence, metrics, or logging) without pushing that code into every business step.
You configure when the plugin should run through aspects; the framework generates the integration code and calls it at the right point.

## How plugins fit the flow

- **Steps**: your business functions.
- **Aspects**: declarations that say where and when a plugin should run, such as before or after a step; see the [aspect semantics reference](/evolve/aspects/semantics) for the formal rules.
- **Plugins**: implementation modules that do the cross-cutting work, such as persistence, cache, telemetry, or logging.

This keeps business logic focused while infrastructure concerns stay declared in configuration.

## What you configure

You decide:

- Which plugin aspects are enabled.
- Scope: `GLOBAL` or selected `STEPS`.
- Position: `BEFORE_STEP` or `AFTER_STEP`.
- Any plugin-specific parameters.

## What TPF handles for you

At build time and runtime, TPF handles:

- Adapter and client/server code generation.
- Transport-specific integration (gRPC/REST/LOCAL).
- Type-aware side-effect calls.
- Runtime injection for generated plugin code.

## Aspect naming and module mapping

Aspect names must be `lower-kebab-case` and map to the plugin module base name.
For example, aspect `persistence` maps to module `persistence-svc`.
This keeps dependency resolution deterministic.

## Side-effect transport contract

Side-effect plugins are modeled as unary services for the selected transport.
TPF generates type-indexed service contracts such as `ObservePaymentRecordSideEffectService` with shape `PaymentRecord -> PaymentRecord`.
It then inserts them at the configured aspect position.

## Build-time requirements

- A pipeline contract (`pipeline.tpl` or `pipeline.yaml`) must be discoverable so that output types can be resolved for side-effect adapters.
  The loader checks module root, `config/`, and `src/main/resources/` for `pipeline.tpl` or `pipeline.yaml`.
- For gRPC transport, protobuf/descriptor content must include the required `Observe<T>SideEffectService` definitions.

## Plugin host modules

If you want plugin-server artifacts generated in a dedicated module, add a marker class annotated with `@PipelinePlugin("name")` in that module.
That scopes plugin-server generation there and avoids leaking plugin implementation dependencies into regular service modules.

## Selecting and tuning a persistence provider

The foundational `persistence-plugin` defaults to `ReactiveSqlPersistenceProvider` (backed by Vert.x Mutiny `Pool` and compile-time-generated `SnapshotSqlAdapter<T>` beans — zero Hibernate or JPA runtime; see [ADR-0100](/decisions/0100-compile-time-sql-snapshot-persistence) and [ADR-0099](/decisions/0099-demand-driven-intra-execution-persistence-batching)).

Out of the box, canonical immutable Java `record`s with an `id` component persist directly to `snake_case` tables and columns with `RELAXED` / `SAFE` parallelism hints and demand-driven intra-execution batch writes (using plain `INSERT` under the default `persistence.duplicate-key=fail`, native conflict SQL where the dialect supports primary-key-only targeting — PostgreSQL for `ignore`/`upsert` and H2 for `upsert` — and plain `INSERT` with per-item fallback for MySQL and H2 `ignore`):

```java
// Zero JPA annotations required: table "payment_record", PK "id", snake_case columns
public record PaymentRecord(
    UUID id,
    String csvId,
    BigDecimal amount,
    Currency currency,
    Instant createdAt
) {}
```

When table names, column names, primary keys, JSONB encoding, or custom value conversions differ from the defaults, use the lightweight zero-JPA annotations in `org.pipelineframework.persistence.annotation`:

```java
@SnapshotTable("payments")
public record PaymentRecord(
    @SnapshotId UUID paymentId,
    @SnapshotColumn("csv_ref") String csvId,
    @SnapshotColumn(codec = CustomMoneyCodec.class) Money amount,
    @SnapshotColumn(json = true) String metadataJson
) {}
```

- Runtime properties (`application.properties`):

  ```properties
  persistence.duplicate-key=ignore
  persistence.sql.dialect=postgresql
  # Demand-driven intra-execution batching (enabled by default)
  persistence.batch.enabled=true
  persistence.batch.max-size=64
  # Opt-in dev/test schema bootstrap from generated META-INF/pipeline/sql/*.sql (default false; use Flyway/Liquibase in production)
  # persistence.schema.auto-create=true
  # Optional: override provider ordering when row write order matters (RELAXED | STRICT_ADVISED | STRICT_REQUIRED)
  # persistence.ordering=STRICT_ADVISED
  ```

- Switching to blocking JDBC / Virtual Threads (`JdbcSqlPersistenceProvider` — explicitly offloaded off Vert.x event-loop threads; requires no `quarkus-reactive-pg-client` dependency):

  ```properties
  # application.properties
  persistence.provider.class=org.pipelineframework.plugin.persistence.provider.JdbcSqlPersistenceProvider
  persistence.sql.dialect=h2
  ```

```mermaid
flowchart LR
    BUILD["Build Time\n(Canonical Java record)"] --> VAL["SnapshotSqlValidator\nValidates PK, unique snake_case columns,\nbuilt-in or custom ColumnCodec"]
    VAL --> GEN["Generated SnapshotSqlAdapter<T>\n+ META-INF/pipeline/sql/*.sql DDL\n+ LocalClientStep / SideEffect Bean"]
    GEN --> RUN["Runtime\npersistence.batch.enabled=true\npersistence.batch.max-size=64"]
    RUN -->|"Multi stream"| BATCH["DemandDrivenBatchOperator\nPool.executeBatch / PreparedStatement.executeBatch\n(native ON CONFLICT for ignore & upsert)"]
    RUN -->|"Scalar Uni"| UNARY["Single-item persistRepresentation"]
```

### What happens at compile time vs runtime

- **Compile-time validation and code generation:** `SnapshotSqlValidator` and `SnapshotSqlAdapterGenerator` inspect every targeted persistence type during compilation, fail the build early if a primary key is missing, column names collide, or a component type has no built-in or `@SnapshotColumn(codec = ...)` codec, and emit a zero-reflection CDI `SnapshotSqlAdapter<T>` alongside deterministic DDL under `META-INF/pipeline/sql/<table_name>.sql`.
- **Demand-driven batching and native conflict SQL:** On intra-execution `Multi` streams, `ReactiveSqlPersistenceProvider` and `JdbcSqlPersistenceProvider` coalesce items arriving while a database transaction is in flight up to `min(persistence.batch.max-size, downstreamDemand)`. Under `persistence.duplicate-key=ignore` on PostgreSQL, `persistBatchIgnore` runs native primary-key-targeted `ON CONFLICT ("<pk>") DO NOTHING` in one transaction; under `upsert` on PostgreSQL or H2, `persistOrUpdateBatch` runs native primary-key-targeted upsert directly on the first round-trip. Dialects without primary-key-only conflict targeting (MySQL, and H2 under `ignore`) fall back safely to plain `INSERT` + per-item conflict isolation. Sparse or single-item flows commit immediately with zero timer delay, and scalar `Uni` inputs (such as durable itemised Await continuations) execute directly on the unary path. Set `persistence.batch.enabled=false` or `persistence.batch.max-size=1` to disable batching at any time.
- **Parallelism and ordering:** `ReactiveSqlPersistenceProvider` and `JdbcSqlPersistenceProvider` default to `RELAXED` ordering and `SAFE` thread safety so `pipeline.parallelism=AUTO` does not force flat snapshot writes into sequential execution. When batching is active, `DemandDrivenBatchOperator` executes one batch in flight at a time in arrival order. If you disable batching (`persistence.batch.enabled=false` or `max-size=1`) on a `RELAXED` provider and your workload depends on same-key write order, set `pipeline.parallelism=SEQUENTIAL` (`persistence.ordering=STRICT_ADVISED` keeps `AUTO` sequential while allowing `PARALLEL` to override, whereas `STRICT_REQUIRED` requires `pipeline.parallelism=SEQUENTIAL` and fails under `AUTO` or `PARALLEL`).
- **Startup configuration guardrails:** `PersistenceConfigurationGuard` validates `persistence.duplicate-key`, `persistence.sql.dialect`, `persistence.batch.max-size >= 1`, `persistence.vertx-context-timeout-seconds >= 1`, `persistence.ordering`, and `persistence.provider.class` eagerly at application startup, failing fast on typos and logging startup warnings when batching runs with `duplicate-key=fail` or when batching is disabled on a `RELAXED` provider without an explicit `persistence.ordering` override under `pipeline.parallelism=AUTO` or `PARALLEL` (suppressed under `SEQUENTIAL`).

For the full authoring walkthrough, custom `ColumnCodec` setup, and Hibernate/JPA migration checklist, see [Persistence](/develop/persistence). For architectural trade-offs and Await boundary interactions, see [Persistence Plugin](/architecture/persistence); for every runtime property, see [Persistence Configuration](/develop/configuration/all-settings#persistence-configuration); for production monitoring and troubleshooting, see [Persistence Operations](/operate/persistence).

## Example

Without a plugin:

```tpl
pipeline of ProcessedOrder: main
  process Order
    as "ProcessOrder"
```

With the persistence plugin attached after the step (`AFTER_STEP`):

```tpl
plugin persist = org.pipelineframework.plugin.persistence.PersistenceService

pipeline of ProcessedOrder: main
  process Order and persist
    as "ProcessOrder"
```

To attach a plugin at pipeline ingress (`BEFORE_STEP`), place `and <plugin>` on the `pipeline of ...` header instead (for example, `pipeline of ProcessedOrder: main and persist`).
