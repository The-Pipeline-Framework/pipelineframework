---
title: Compile-time SQL snapshot persistence without ORM in TPF core
status: accepted
---

# ADR-0100: Compile-time SQL snapshot persistence without ORM in TPF core

## Context

[ADR-0099](./0099-demand-driven-intra-execution-persistence-batching.md) promoted Hibernate Reactive 5's `Mutiny.StatelessSession` (`StatelessReactivePersistenceProvider`) to TPF's default persistence driver, added demand-driven intra-execution batching (`DemandDrivenBatchOperator`), and introduced default-on compile-time validation (`StatelessPersistenceEntityValidator`) to reject stateful JPA entity graphs.

In doing so, ADR-0099 revealed an architectural mismatch: TPF core persistence was retaining a full ORM stack solely to execute flat, append-only `INSERT` and `UPSERT` writes against immutable execution snapshots, while actively forbidding almost every ORM feature:

1. **Paying full ORM overhead for ~5% of ORM functionality:** `StatelessPersistenceEntityValidator` already forbids `@OneToMany`, `@ManyToMany`, `@ElementCollection`, cascades, lazy loading, `@EntityListeners`, and `@PostPersist`/`@PostUpdate`, while `StatelessReactivePersistenceProvider` bypasses Hibernate's first-level persistence context, dirty checking, and event system (requiring a custom reflection runner solely for `@PrePersist`/`@PreUpdate`).
2. **Mutable boilerplate forced onto immutable TPF values:** Canonical TPF domain types are already immutable Java `record`s. Keeping Hibernate in `persistence-plugin` forced applications to maintain parallel mutable `@Entity` classes (`@NoArgsConstructor`, setters, `BaseEntity` inheritance, `@PrePersist` ID mutation hooks, and representation mappers) purely to satisfy JPA.
3. **Runtime footprint, cold-start, and native-image tax:** Hibernate ORM + Hibernate Reactive + bytecode enhancement add ~30 JARs (~21 MB packaged, ~66 MB startup RSS on JVM, and substantial reflection/metadata weight in GraalVM native builds and `FUNCTION`/`HTTP_LAMBDA` targets).
4. **Missing native SQL conflict semantics on redrive:** Hibernate `StatelessSession.insertMultiple` cannot emit PostgreSQL `INSERT ... ON CONFLICT DO NOTHING`. Under `persistence.duplicate-key=ignore`, a single duplicate key inside a 64-row batch aborts the entire transaction and forces sequential per-item rollback fallback — turning a 100K redrive into 100,000 rolled-back transactions (`109.2 s` vs. `3.86 s` with native SQL).
5. **Architectural positioning:** Associating TPF's core persistence engine with Hibernate/JPA invites ORM/CRUD assumptions (mixed read/write sessions, lazy proxies, mutable aggregate updates) that run directly counter to TPF's immutable dataflow architecture.
6. **Small real-world migration footprint:** An ecosystem audit confirmed that core JPA persistence spans only **13 flat snapshot classes across 2 applications** (`csv-kafka-payments`: 5; `pipelineframework-reference-implementations/search`: 8) and a single runtime dependency (`quarkus-hibernate-reactive-panache` in `plugins/foundational/persistence/pom.xml`), with zero `@Entity` classes in `pipelineframework-examples`, `pipelineframework-blocks`, `checkout`, or `quickbooks`.

## Decision

TPF makes a **clean break from Hibernate and JPA inside `persistence-plugin` and TPF core persistence**, replacing ORM-backed providers with **compile-time-generated SQL snapshot persistence** over thin, ORM-free database clients (`Vert.x Mutiny Pool` on Quarkus; plain `DataSource` / JDBC for Virtual Threads, Spring, and portable JVM hosts).

Existing ADR-0099 execution semantics — strict separation of **Pages**, **Await units**, and **Persistence write batches**, `ReactiveStreamSideEffectService<T>`, `DemandDrivenBatchOperator`, `PersistenceDuplicateKeyPolicy`, and `PersistenceConfigurationGuard` — remain unchanged and are preserved in full.

```mermaid
flowchart LR
    REC["Canonical Immutable Java Record\n(convention-over-configuration;\ndeterministic ID at construction)"] --> COMP["pipelineframework-compiler\n(Build Time)"]
    COMP --> ADAPTER["Generated SnapshotSqlAdapter<T>\n- INSERT / ON CONFLICT (pk) DO NOTHING / UPSERT SQL\n- Zero-reflection Tuple & PreparedStatement binder"]
    COMP --> DDL["Generated SQL DDL\nMETA-INF/pipeline/sql/*.sql\n(Flyway / Liquibase / dev bootstrap)"]
    ADAPTER --> SVC["PersistenceService\n(DemandDrivenBatchOperator +\nPersistenceConfigurationGuard)"]
    SVC --> RX["ReactiveSqlPersistenceProvider\n(Vert.x Mutiny Pool.executeBatch)\nDefault on Quarkus"]
    SVC --> JDBC["JdbcSqlPersistenceProvider\n(DataSource + PreparedStatement.addBatch)\nVirtual Threads / Spring / Portable JVM"]
```

### 1. Clean break in core persistence; legacy JPA stays strictly in Query connectors

- `persistence-plugin` removes `quarkus-hibernate-reactive-panache`, `StatelessReactivePersistenceProvider`, `ReactivePanachePersistenceProvider`, and `VThreadPersistenceProvider` (JPA `EntityManager`-backed).
- `pipelineframework-compiler` retires `StatelessPersistenceEntityValidator` and JPA-entity persistence binding rules.
- Legacy JPA databases that an application needs to **read** remain supported strictly through optional external **Query** connectors (`query-jpa` and `query-hibernate-reactive` in `pipelineframework-connectors`), completely decoupled from TPF's core persistence plugin.

### 2. Convention-over-configuration directly on canonical immutable `record`s

Persisted snapshots are ordinary immutable Java `record`s (or immutable value classes) with deterministic identifiers computed at construction or mapping time — no `@Entity`, no no-arg constructors, no setters, no `BaseEntity`, and no `@PrePersist` mutation hooks:

- **Default naming conventions:**
  - Table name: deterministic `snake_case` derived from the record simple name (or configured naming rule).
  - Column names: deterministic `snake_case` derived from record component names.
  - Primary key: component named `id` by default (required and validated at compile time unless overridden).
- **Minimal optional TPF overrides (zero `jakarta.persistence` dependency):**
  - Lightweight annotations in `org.pipelineframework.persistence.annotation` (`@SnapshotTable`, `@SnapshotColumn`, `@SnapshotId`) for explicit table name, column name, primary key component(s), custom `ColumnCodec`, or explicit `JSONB` encoding when defaults need customisation.
- **Compile-time contract validation:**
  - The compiler fails the build early if a targeted persisted type lacks a resolvable primary key, declares an unsupported component type without a registered `ColumnCodec`, or produces conflicting column names.

### 3. Portable SQL snapshot SPI (`pipelineframework-contracts`)

- **`SnapshotSqlAdapter<T>`** (generated per persisted type at build time): supplies table metadata, dialect-specific SQL templates (`insertSql`, `insertIgnoreSql`, `upsertSql`, `createTableDdl`), and zero-reflection parameter binding into a neutral parameter sink (supporting both reactive `Tuple` and JDBC `PreparedStatement`).
- **`SqlDialect` SPI:** encapsulates minimal SQL generation differences (`INSERT`, primary-key-targeted duplicate ignore, `UPSERT`, and `CREATE TABLE` column types). `PostgreSqlDialect` is first-class (`ON CONFLICT (<pk>) DO NOTHING` and `ON CONFLICT (<pk>) DO UPDATE`); `H2Dialect` supports primary-key-targeted `MERGE INTO ... KEY (<pk>)` upsert and returns `Optional.empty()` for ignore; and `MySqlDialect` declines primary-key-only native ignore and direct upsert claims (returning `Optional.empty()` from `insertIgnoreSql`) because neither `INSERT IGNORE` (which downgrades data errors to warnings) nor `ON DUPLICATE KEY UPDATE` (which matches secondary unique indexes as well as the primary key) can target the primary key exclusively, so MySQL safely falls back to plain `INSERT` + per-item conflict isolation.
- **`ColumnCodec<T, S>` SPI:** replaces JPA `@Convert` with explicit, reflection-free value codecs. Built-in codecs cover `UUID`, `String`, primitives/wrappers, `BigDecimal`, `Instant`, `LocalDate`, `LocalDateTime`, `OffsetDateTime`, `Enum`, `Currency`, `Path`, and `byte[]`; applications register custom codecs cleanly.
- **`PersistenceProvider<T>` extension:** adds `default Uni<List<T>> persistBatchIgnore(List<T> entities)` (and `persistIgnore(T)`) so SQL-native providers execute primary-key-targeted duplicate ignore (`INSERT ... ON CONFLICT (<pk>) DO NOTHING` on PostgreSQL) in a single batch transaction when `persistence.duplicate-key=ignore` is active — avoiding batch rollbacks and per-item fallback on duplicate primary keys while still failing and isolating non-primary-key constraint violations (such as `NOT NULL`, `CHECK`, foreign-key, or secondary unique/exclusion constraints).
- **`PersistenceService` dispatch:** when `persistence.duplicate-key=upsert`, providers whose dialect supports primary-key-targeted upsert (PostgreSQL `ON CONFLICT DO UPDATE` and H2 `MERGE INTO ... KEY`) execute `persistOrUpdateBatch` directly on the first round-trip, whereas dialects without PK-only upsert (MySQL) start with plain `INSERT` and fall back per item on conflict so only confirmed primary-key conflicts (`PRIMARY`, MySQL error `1062` / SQLSTATE `23000`) invoke single-row `persistOrUpdate` (`ON DUPLICATE KEY UPDATE`), while secondary `UNIQUE` index conflicts fail cleanly without modifying existing rows; when `ignore`, providers with primary-key-targeted ignore (PostgreSQL `ON CONFLICT DO NOTHING`) execute `persistBatchIgnore` directly (and propagate any remaining `23505` secondary unique violations during per-item recovery rather than ignoring them), while non-native dialects (MySQL, H2) fall back per item on conflict; when `fail`, providers execute plain `persistBatch` (`INSERT`) and preserve ADR-0099's exact per-item rollback/prefix-emission fallback on conflict.

### 4. Thin, zero-ORM runtime drivers (`pipelineframework-runtime`)

- **`ReactiveSqlPersistenceProvider` (default on Quarkus):** backed by `io.vertx.mutiny.sqlclient.Pool` (`quarkus-reactive-pg-client`), executing `pool.withTransaction(conn -> conn.preparedQuery(sql).executeBatch(tuples))`. Declares `ThreadSafety.SAFE` and `OrderingRequirement.RELAXED`, requires no Vert.x duplicated-context session juggling, and keeps GraalVM native metadata minimal.
- **`JdbcSqlPersistenceProvider` (portable / blocking / Virtual Threads):** backed by standard `javax.sql.DataSource` and `PreparedStatement.addBatch()` / `executeBatch()` inside one explicit JDBC transaction per batch, running cleanly on Quarkus Virtual Threads, Spring foreign hosts, and plain JVM runtimes.
- **Schema lifecycle:** the compiler emits deterministic SQL DDL under `META-INF/pipeline/sql/`. Production deployments apply migrations via Flyway or Liquibase; an explicit, opt-in dev/test bootstrapper (`persistence.schema.auto-create=true`, default `false`) executes generated DDL for Dev Services and integration tests without runtime ORM schema magic.

## Rationale

An isolated spike in `csv-kafka-payments` (`26.12.5-SNAPSHOT`, Quarkus `4.0.1`, live PostgreSQL 17 with `fsync=on`, pool=50, `batch.max-size=64`, G1GC, warmed JVM, all runs verified `100,000` rows) compared Hibernate Reactive 5 `StatelessReactivePersistenceProvider` against a zero-ORM Vert.x `Pool.executeBatch` writer directly over immutable `PaymentRecord`s:

| 100,000-Row Scenario (Live PostgreSQL 17) | Hibernate Reactive 5 (`StatelessSession`) | Zero-ORM Vert.x `PgPool.executeBatch` | Speedup |
| --- | ---: | ---: | ---: |
| **Fresh `INSERT`** | 12.473 s (`8,018 rec/s`) | **6.476 s (`15,442 rec/s`)** | **1.93×** |
| **Redrive (10% dup, `ignore`)** | 18.077 s (`5,532 rec/s`) | **6.862 s (`14,573 rec/s`)** | **2.63×** |
| **Redrive (100% dup, `ignore`)** | 109.210 s (`916 rec/s`) | **3.855 s (`25,938 rec/s`)** | **28.33×** |
| **Redrive (100% dup, `upsert`)** | 18.802 s (`5,319 rec/s`) | **10.044 s (`9,956 rec/s`)** | **1.87×** |

And booting the real `persistence-svc` (gRPC, health, OpenTelemetry, `PersistenceManager`, `PersistenceConfigurationGuard`) across 5 cold JVM launches against PostgreSQL 17 (`-Xms128m -Xmx512m -XX:+UseG1GC`) with zero Hibernate JARs confirmed the footprint reduction:

| `persistence-svc` Footprint Metric | With Hibernate Reactive 5 | Zero-ORM (`Vert.x PgPool`, `0` Hibernate JARs) | Delta |
| --- | ---: | ---: | ---: |
| **Packaged `quarkus-app` size** | 89.98 MB | **68.78 MB** | **−21.20 MB (−23.6%)** |
| **JAR count in `lib/`** | 347 JARs | **317 JARs** | **−30 JARs** |
| **JVM cold start (median of 5)** | 2.537 s | **2.047 s** | **−490 ms (−19.3%)** |
| **Startup RSS (median of 5)** | 248.0 MB | **181.5 MB** | **−66.5 MB (−26.8%)** |

Removing Hibernate from core persistence therefore wins on throughput, redrive resilience, memory footprint, cold start, GraalVM native readiness, code simplicity (direct persistence of immutable Java `record`s), and architectural clarity simultaneously.

## Consequences

### Positive

- **Zero ORM in TPF core:** TPF applications persist canonical immutable `record`s directly with zero `@Entity`, zero setters, zero bytecode enhancement, and zero reflection.
- **2× faster writes and ~28× faster idempotent `ignore` redrives** via direct SQL `ON CONFLICT DO NOTHING` and `ON CONFLICT DO UPDATE` batching without rollback cascades.
- **Smaller, faster services:** −24% distribution size, −27% JVM startup RSS, −19% JVM cold start, and materially leaner GraalVM native images for `FUNCTION` / `HTTP_LAMBDA` deployments.
- **True runtime portability:** `JdbcSqlPersistenceProvider` brings identical batching and duplicate-key semantics to non-Quarkus JVM hosts without Hibernate Reactive coupling.

### Negative and migration obligations

- **Breaking change for existing `@Entity` persistence users:** Applications using `persistence-plugin` must migrate from JPA `@Entity` / `@Convert` / `@PrePersist` classes to immutable records (with deterministic IDs computed at construction or mapping time) and TPF `ColumnCodec`s where custom conversion is needed. Across the entire TPF ecosystem, this affects 5 classes in `csv-kafka-payments` and 8 classes in `pipelineframework-reference-implementations/search`.
- **No implicit managed JPA entity graphs in `persistence-plugin`:** Teams requiring complex managed JPA graphs for persistence must provide a custom `PersistenceProvider` or use explicit application commands/connectors; legacy JPA reads remain supported via `query-jpa-connector`.
- **Explicit schema lifecycle:** Teams move from Hibernate `hbm2ddl.auto` to generated SQL DDL + Flyway/Liquibase in production (with `persistence.schema.auto-create=true` available for dev and tests).
- **Superseded ADR lineage:** Supersedes [ADR-0095](./0095-quarkus-data-stateless-persistence-driver.md) and the Hibernate-driver and JPA-entity-validation sections of [ADR-0099](./0099-demand-driven-intra-execution-persistence-batching.md), while retaining ADR-0099's batching, backpressure, boundary-separation, and stream side-effect contracts.

## Affected repositories and implementation slices

1. **`pipelineframework-contracts`:** `SnapshotSqlAdapter<T>`, `SqlDialect`, `ColumnCodec<T, S>`, optional lightweight table/column mapping annotations, and `persistIgnore` / `persistBatchIgnore` defaults on `PersistenceProvider<T>`.
2. **`pipelineframework-compiler`:** Compile-time `SnapshotSqlAdapter<T>` code generator, `META-INF/pipeline/sql/*.sql` DDL emitter, primary-key & codec compile-time validator, and removal of `StatelessPersistenceEntityValidator`.
3. **`pipelineframework-runtime`:** Replace Hibernate providers in `plugins/foundational/persistence` with `ReactiveSqlPersistenceProvider` and `JdbcSqlPersistenceProvider`, add `PostgreSqlDialect` (+ portable SQL dialects), add opt-in dev/test DDL bootstrapper, update `PersistenceService` (`ignore` → `persistBatchIgnore`, `upsert` → `persistOrUpdateBatch` directly), update `PersistenceConfigurationGuard`, and drop `quarkus-hibernate-reactive-panache`.
4. **`pipelineframework` (docs & compatibility tests):** Promote ADR-0100 to `accepted`, update `/architecture/persistence`, `/develop/using-plugins`, `/develop/configuration/all-settings`, and Coffee Machine notes.
5. **Downstream apps (`csv-kafka-payments` and `pipelineframework-reference-implementations/search`):** Migrate the 5 + 8 snapshot classes to immutable `record`s, drop Hibernate dependencies from persistence modules, and verify full E2E + native cold-start benchmarks.
