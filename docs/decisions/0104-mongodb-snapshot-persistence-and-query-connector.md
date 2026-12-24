---
title: MongoDB snapshot persistence, persistence plugin split, and MongoDB Query connector
status: accepted
---

# ADR-0104: MongoDB snapshot persistence, persistence plugin split, and MongoDB Query connector

## Context

[ADR-0100](./0100-compile-time-sql-snapshot-persistence.md) removed Hibernate and JPA from TPF core persistence and replaced them with compile-time-generated SQL snapshot persistence (`SnapshotSqlAdapter<T>`, `ReactiveSqlPersistenceProvider`, `JdbcSqlPersistenceProvider`) directly over canonical immutable Java `record`s.

Although ADR-0100 eliminated ORM overhead, `persistence-plugin` still embedded relational dependencies and assumptions directly in the core plugin module:

1. **Relational coupling in core `persistence-plugin`:** `persistence-plugin` declared direct dependencies on `quarkus-reactive-pg-client` and `quarkus-agroal`, hardcoded SQL provider allowlists and dialect startup checks inside `PersistenceConfigurationGuard`, and inspected `SQLException` SQLSTATEs directly inside `PersistenceService` and `PersistenceManager`.
2. **No first-class NoSQL document persistence driver:** Teams persisting canonical TPF snapshots into MongoDB could not adopt TPF persistence without either pulling relational client dependencies onto their classpath or building ad-hoc custom `PersistenceProvider` wrappers with reflection-based serialisation.
3. **No first-class NoSQL Query connector:** TPF's read-side Query surface offered relational ORM connectors (`query-jpa`, `query-hibernate-reactive`), pinned HTTP/GraphQL/MCP/LLM connectors, and vector-store connectors, but no document-store Query connector supporting bounded predicates, dotted document paths, native cursor streaming, and Query capture/replay ([ADR-0005](./0005-query-is-external-observation.md), [ADR-0019](./0019-finite-streaming-query-reuses-one-to-many.md), [ADR-0020](./0020-query-capture-uses-immutable-durable-observation-revisions.md)).

Per [ADR-0013](./0013-change-the-semantic-owner-boldly.md), adding MongoDB persistence should leave the core persistence abstraction DB-neutral rather than bolting MongoDB dependencies onto a SQL-coupled plugin.

## Decision

TPF splits database-specific persistence drivers out of core `persistence-plugin`, introduces compile-time document snapshot persistence with a Quarkus-first reactive MongoDB driver (`persistence-mongodb-plugin`), and ships a non-blocking MongoDB Query connector (`query-mongodb-connector`, provider `mongodb.query@1`).

Business snapshot persistence and read-side Query observations remain strictly separate from TPF control-plane stores (`ExecutionStateStore`, `CommandEffectStore`, `QueryCaptureStore`, `Await*Store`) per [ADR-0008](./0008-separate-state-and-replay-authorities.md).

```mermaid
flowchart LR
    REC["Canonical Immutable Record\n(or @SnapshotCollection / mappings.persistence)"] --> COMP["pipelineframework-compiler\n(Build Time)"]
    COMP --> SQL_ADP["SnapshotSqlAdapter<T>\n+ META-INF/pipeline/sql/*.sql"]
    COMP --> DOC_ADP["SnapshotDocumentAdapter<T>\n(Zero-reflection BSON binding)"]
    SQL_ADP --> CORE["persistence-plugin\n(DB-free core: PersistenceService,\nDemandDrivenBatchOperator, PersistenceManager)"]
    DOC_ADP --> CORE
    CORE --> SQL_PLUG["persistence-sql-plugin\nReactiveSqlPersistenceProvider\nJdbcSqlPersistenceProvider"]
    CORE --> MONGO_PLUG["persistence-mongodb-plugin\nMongoPersistenceProvider\n(Quarkus ReactiveMongoClient)"]
    SQL_PLUG --> RDBMS[("PostgreSQL / MySQL / H2")]
    MONGO_PLUG --> MDB[("MongoDB")]
    QSTEP["Query Step\n(find.one / find.many)"] --> QMONGO["query-mongodb-connector\n(mongodb.query@1)"]
    QMONGO --> MDB
```

### 1. Clean module split in `pipelineframework-runtime` and neutral SPI in `pipelineframework-contracts`

- **Database-free `persistence-plugin`:** Retains `PersistenceService`, `PersistenceManager`, `DemandDrivenBatchOperator`, `PersistenceConfig`, `PersistenceConfigurationGuard`, `PersistenceDuplicateKeyPolicy`, and `PartialBatchPersistenceException` with zero relational or MongoDB driver dependencies.
- **Portable `PersistenceProvider<T>` SPI extensions (`pipelineframework-runtime-spi`):**
  - `PersistenceFailureKind` (`PRIMARY_KEY_DUPLICATE`, `SECONDARY_UNIQUE_VIOLATION`, `TRANSIENT`, `NON_RETRYABLE`, `UNKNOWN`).
  - Backward-compatible defaults `boolean isBlocking()` (default `false`) and `PersistenceFailureKind classifyFailure(Throwable)` (default `UNKNOWN`) on `PersistenceProvider<T>`.
  - `PersistenceService` and `PersistenceManager` delegate failure classification, duplicate-key handling, and provider priority (`!provider.isBlocking()` preferred over blocking providers when multiple providers are present) to the SPI rather than inspecting `SQLException` or hardcoding provider FQCNs.
- **`persistence-sql-plugin`:** Owns `ReactiveSqlPersistenceProvider`, `JdbcSqlPersistenceProvider`, `SnapshotSqlAdapterRegistry`, `SnapshotSchemaBootstrapper`, `SqlPersistenceConfig` (`persistence.sql.*`), `SchemaPersistenceConfig` (`persistence.schema.*`), `SqlFailureClassifier`, and `SqlPersistenceConfigurationGuard` while preserving all existing provider FQCNs and configuration keys.
- **`persistence-mongodb-plugin`:** Owns `MongoPersistenceProvider`, `SnapshotDocumentAdapterRegistry`, `BsonDocumentSink`, `MongoPersistenceConfig` (`persistence.mongodb.*`), `MongoFailureClassifier`, and `MongoPersistenceConfigurationGuard` backed by `io.quarkus:quarkus-mongodb-client` (`ReactiveMongoClient`, zero Hibernate/Panache).

### 2. Compile-time document snapshot adapters directly over canonical `record`s

To preserve ADR-0100's zero-reflection, GraalVM native-image-ready guarantees:

- **`pipelineframework-contracts`** defines the driver-neutral document persistence SPI (`org.pipelineframework.persistence.document.*`): `SnapshotDocumentAdapter<T>` (splitting `bindId(T, DocumentSink)` and `bindFields(T, DocumentSink)`), `DocumentCollectionSpec`, `DocumentFieldSpec`, `DocumentSink`, `DocumentArraySink`, `DocumentCodec<T, S>`, and `BuiltInDocumentCodecs`, plus optional `@SnapshotCollection` and `@SnapshotField` annotations alongside `@SnapshotId` in `pipelineframework-api`.
- **`pipelineframework-compiler`** selects persistence adapter generation via `PersistenceBackendSelector` (`-Apersistence.backend=sql|document|both`, `-Apersistence.provider.class`, or compile-classpath auto-detection of `MongoPersistenceProvider` vs SQL providers, defaulting to SQL when neither provider is present).
- For document persistence, `SnapshotDocumentValidator`, `SnapshotDocumentModelResolver`, and `SnapshotDocumentAdapterGenerator` validate persisted canonical records (or optional `mappings.persistence` representations) at build time and emit zero-reflection `@ApplicationScoped @Unremovable` `SnapshotDocumentAdapter<T>` CDI beans supporting:
  - Convention-over-configuration: `snake_case` collection name, `camelCase` document fields, `id` mapped to MongoDB `_id` (and composite `@SnapshotId` mapped to a deterministic `_id` subdocument).
  - Rich native document shapes: nested immutable records, `List`/`Set`/`Collection`, `Map<String, V>`, `Optional<T>` (omitting the BSON field when absent per [ADR-0016](./0016-field-presence-nullability-and-compatibility.md)), sealed union types with a `_type` discriminator, `PayloadReference`, and custom `DocumentCodec<T, S>`.
  - Compile-time cycle detection and codec/key validation.

### 3. Quarkus-first reactive MongoDB persistence semantics

`MongoPersistenceProvider` implements the full `PersistenceProvider<T>` contract over Quarkus `ReactiveMongoClient`:

- **Parallelism and ordering:** Declares `ThreadSafety.SAFE` and `OrderingRequirement.RELAXED`, integrating cleanly with `DemandDrivenBatchOperator` (ADR-0099) without duplicated Vert.x contexts or blocking threads.
- **Native BSON value mapping (`BsonDocumentSink`):** Maps `BigDecimal` to BSON `Decimal128`, `Instant` to BSON `Date`, `UUID` / `LocalDate` / `LocalDateTime` / `OffsetDateTime` / `Currency` / `Path` / `Enum` to `String`, and `byte[]` to BSON `Binary`.
- **Atomic conflict policies matching SQL guarantees:**
  - `persistence.duplicate-key=fail`: ordered `insertMany` (`ordered(true)`). If item `k` fails, `MongoBulkWriteException` reports `insertedCount = k`; `MongoPersistenceProvider` surfaces `PartialBatchPersistenceException(k, cause)` so `DemandDrivenBatchOperator` emits the committed prefix before terminating without re-writing already-committed items.
  - `persistence.duplicate-key=ignore`: `supportsNativeIgnore() == true`. Executes atomic `updateOne(eq("_id", id), new Document("$setOnInsert", fieldsDoc), new UpdateOptions().upsert(true))` (or `new Document("$setOnInsert", new Document("_id", id))` for all-ID records) in an ordered `bulkWrite`. Existing `_id` documents are left untouched without error, while secondary unique index violations (`E11000` on a non-`_id_` index) fail closed.
  - `persistence.duplicate-key=upsert`: `supportsNativeUpsert() == true`. Executes atomic `replaceOne(eq("_id", id), fullDoc, new ReplaceOptions().upsert(true))` in an ordered `bulkWrite`.
- **Failure classification (`MongoFailureClassifier`):** Distinguishes `_id_` duplicate-key errors (`PRIMARY_KEY_DUPLICATE`) from secondary unique index errors (`SECONDARY_UNIQUE_VIOLATION`), and maps transient driver/topology exceptions (`MongoTimeoutException`, `MongoSocketException`, `MongoNotPrimaryException`, `MongoNodeIsRecoveringException`, `MongoServerUnavailableException`, and `TransientTransactionError`/`RetryableWriteError` labels) to `TRANSIENT` for TPF retry.
- **Configuration (`MongoPersistenceConfig`):** `persistence.mongodb.database` (falls back to `quarkus.mongodb.database`) and optional `persistence.mongodb.collection-prefix`.

### 4. Non-blocking MongoDB Query connector (`mongodb.query@1`)

`query-mongodb-connector` in `pipelineframework-connectors` provides a non-blocking, injection-safe document Query provider backed by `ReactiveMongoClient`:

- **`find.one` (`QueryOperation`, `QueryCapabilities.cacheable()`):** Supports bounded predicates (`eq`, `ne`, `in`, `nin`, `gt`, `gte`, `lt`, `lte`, `between`, `prefix`, `contains`, `exists`, `isNull`) over validated dotted field paths (rejecting `$` operator injection and `system.*` collections), optional explicit `projection` and `orderBy` + `limit: 1`, automatic `id` -> `_id` projection fallback, and typed `QueryOutcome` classification (`Found`, `NotFound`, `TemporarilyUnavailable`, `AuthenticationRequired`, `TerminalFailure` including `multiple-results`).
- **ADR-0016 presence vs nullability in predicates:** `exists: true|false` emits MongoDB `$exists`; `isNull: true` emits `$type: null` (matching explicit BSON `null` only, never absent fields); `isNull: false` emits `$exists: true` combined with `$not: { $type: null }`.
- **`find.many` (`StreamingQueryOperation`):** Streams directly from a native MongoDB reactive cursor (`ReactiveMongoCollection.find(...)` wrapped in `MongoCursorPublisher`) with single-subscription backpressure, cancellation-triggered cursor closure before `termination()` completes, mandatory total order (`uniqueBy` ordered suffix of `orderBy`), and `OrderingGuard` duplicate-tuple rejection per [ADR-0019](./0019-finite-streaming-query-reuses-one-to-many.md).
- **Capture and replay:** Integrates transparently with `QueryStepSupport` and `QueryCaptureStore` (ADR-0020) for both unary and streaming queries, aborting staged streaming capture on mid-stream failure so partial prefixes are never replayed.

## Rationale

- **Reliability first via compile-time adapters:** Generating `SnapshotDocumentAdapter<T>` at build time catches schema, key, nested-cycle, and codec errors at `javac` time, avoids reflection overhead, and guarantees GraalVM native-image compatibility on parity with ADR-0100's SQL adapters.
- **Direct canonical records minimize friction:** MongoDB's document model natively represents nested records, collections, maps, and `Optional` fields, allowing TPF applications to persist canonical v3 records directly without flattening boilerplate or mutable ORM entities.
- **Clean plugin split eliminates transitive bloat:** Separating `persistence-sql-plugin` and `persistence-mongodb-plugin` over a DB-free `persistence-plugin` keeps PostgreSQL/Agroal drivers off MongoDB services and MongoDB drivers off SQL services while letting custom `PersistenceProvider` implementations compose cleanly.
- **Native cursor streaming preserves reactive backpressure:** Unlike offset-windowed JPA pagination (ADR-0022), MongoDB's reactive streams driver natively supports demand-driven cursors, keeping `find.many` non-blocking end to end.

## Consequences

### Positive

- **Zero-ORM MongoDB persistence and Query** directly on canonical immutable Java `record`s with GraalVM native readiness, demand-driven batching, atomic primary-key `ignore`/`upsert`, and full Query capture/replay.
- **DB-free core `persistence-plugin`:** Applications choose `persistence-sql-plugin`, `persistence-mongodb-plugin`, or a custom `PersistenceProvider` without pulling unrelated database drivers.
- **Consistent ADR-0016 / ADR-0019 / ADR-0020 semantics across SQL and NoSQL:** Field presence (`Optional`), deterministic streaming lineage, and immutable Query observation replay behave consistently across relational and document backends.

### Negative and migration obligations

- **Breaking module split for SQL persistence consumers:** Existing applications that depended only on `org.pipelineframework:persistence-plugin` to obtain `ReactiveSqlPersistenceProvider` or `JdbcSqlPersistenceProvider` must add `org.pipelineframework:persistence-sql-plugin` (BOM-managed) to modules hosting SQL persistence writes. All provider FQCNs and `persistence.sql.*` / `persistence.schema.*` properties remain unchanged.
- **Strict v1 Query projection scope:** `mongodb.query@1` projects into Java `record`s or `org.bson.Document` and intentionally excludes raw aggregation pipelines, arbitrary `$where` JavaScript, and unbounded regex patterns to preserve injection safety and deterministic replay.

### Captured follow-ups for future iteration

Three explicit follow-up areas are deferred by design and recorded in [NoSQL Persistence and Query Roadmap](/evolve/nosql-persistence-and-query-roadmap):

1. **DynamoDB Query connector (`dynamodb.query`):** Partition-key / sort-key NoSQL Query connector (`get.item` + `query.partition` over `Query` / `KeyConditionExpression`, forbidding implicit full-table `Scan`, plus DynamoDB attribute projection and ADR-0019 ordering guarantees).
2. **Optional runtime dynamic BSON / Jackson 3 codec path:** Experimental opt-in runtime codec alongside compile-time `SnapshotDocumentAdapter<T>` for rapid prototyping or polymorphic/unannotated external document shapes, once benchmarked against compile-time adapters on JVM and native targets.
3. **Non-Quarkus / Spring driver reuse:** Portable persistence and Query host integration beyond Quarkus (for example plain `com.mongodb.reactivestreams.client.MongoClient` binding for Spring foreign-host or standalone JVM services).

## Affected repositories

1. **`pipelineframework-contracts`:** `@SnapshotCollection`, `@SnapshotField`, `PersistenceFailureKind`, `PersistenceProvider.isBlocking()` / `classifyFailure(...)`, and `org.pipelineframework.persistence.document.*` SPI.
2. **`pipelineframework-compiler`:** `PersistenceBackendSelector`, `SnapshotTargetResolver`, `SnapshotDocumentModelResolver`, `SnapshotDocumentValidator`, and `SnapshotDocumentAdapterGenerator`.
3. **`pipelineframework-runtime`:** DB-free `persistence-plugin`, new `persistence-sql-plugin` and `persistence-mongodb-plugin`, updated candidate/publication scripts, and Testcontainers MongoDB 7 integration tests.
4. **`pipelineframework-connectors`:** New `query-mongodb-connector` (`mongodb.query@1`), manifest packaging, and Testcontainers MongoDB 7 Query + capture/replay integration tests.
5. **`pipelineframework`:** BOM (`framework/bom/pom.xml`), `framework/public-artifacts.json`, `system-tests/components.yml`, system-test contract tests, ADR-0104, and user/evolve docs.
6. **Downstream SQL consumers (`csv-kafka-payments`, `pipelineframework-reference-implementations/search`):** Add `persistence-sql-plugin` to SQL persistence host modules.
