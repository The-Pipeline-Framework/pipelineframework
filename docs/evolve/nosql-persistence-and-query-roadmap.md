# NoSQL Persistence and Query Roadmap

[ADR-0104](/decisions/0104-mongodb-snapshot-persistence-and-query-connector) established TPF's DB-neutral persistence plugin split (`persistence-plugin`, `persistence-sql-plugin`, `persistence-mongodb-plugin`), compile-time `SnapshotDocumentAdapter<T>` generation, and `query-mongodb-connector` (`mongodb.query@1`) on Quarkus. [ADR-0105](/decisions/0105-dynamodb-snapshot-persistence-and-query-connector) subsequently shipped first-party AWS DynamoDB snapshot persistence (`persistence-dynamodb-plugin`), `@SnapshotTtl`, and `query-dynamodb-connector` (`dynamodb.query@1`).

This design note tracks the remaining intentionally deferred NoSQL follow-up workstreams so their constraints, semantic boundaries, and trade-offs stay visible.

## 1. DynamoDB persistence and Query connector — Shipped ([ADR-0105](/decisions/0105-dynamodb-snapshot-persistence-and-query-connector))

Delivered in `pipelineframework-contracts` (`@SnapshotTtl`, `DocumentCollectionSpec.ttlField`, `DocumentSink.putTtlEpochSeconds`), `pipelineframework-compiler` (DynamoDB backend detection + `@SnapshotTtl` codegen), `pipelineframework-runtime` (`persistence-dynamodb-plugin` with single-table default, `resolveTable(entityType)` per-entity overrides, self-describing keys, and opt-in dev/test table+TTL bootstrapping), and `pipelineframework-connectors` (`query-dynamodb-connector` / `dynamodb.query@1` with `get.item` and paginated `query.partition`, forbidding implicit `Scan`). See [DynamoDB Query Connector](/develop/connectors/dynamodb-query) and [Persistence](/develop/persistence#aws-dynamodb-persistence-dynamodb-plugin-serverless-nosql).

## 2. Optional runtime dynamic BSON / Jackson 3 codec path

ADR-0104 intentionally started with **compile-time-generated `SnapshotDocumentAdapter<T>`** for reliability, early `javac` validation, zero reflection, and GraalVM native-image parity with ADR-0100's `SnapshotSqlAdapter<T>`.

A secondary **opt-in runtime dynamic codec** remains worth exploring as a bounded experiment once compile-time MongoDB persistence has production mileage:

- **Motivation:** Rapid prototyping, external or loosely-typed document shapes without recompiling adapters, or polymorphic third-party POJOs/records where compile-time schema enumeration is inconvenient.
- **Candidate implementation:** A fallback `SnapshotDocumentAdapter` or opt-in `DocumentCodec` backed by Jackson 3 (`tools.jackson.databind.ObjectMapper` aligned with Quarkus 4) or MongoDB BSON `PojoCodecProvider` / `RecordCodecProvider`, explicitly opted into via configuration (never silently replacing compile-time adapters).
- **Required acceptance criteria before promotion:**
  1. Benchmark JVM throughput, allocation rate, and GraalVM native image size/reflection metadata against compile-time `SnapshotDocumentAdapter<T>`.
  2. Preserve ADR-0016 field-presence semantics (`Optional.empty()` omits BSON field; `BigDecimal` encodes as `Decimal128`, not IEEE-754 `double`).
  3. Preserve strict `_id` binding separation so `persistence.duplicate-key=ignore` (`$setOnInsert` atomic upsert) and `fail`/`upsert` guarantees stay identical.

## 3. Non-Quarkus / Spring driver reuse

Initial delivery targets Quarkus (`quarkus-mongodb-client` / `ReactiveMongoClient`) so `persistence-mongodb-plugin` and `query-mongodb-connector` benefit immediately from Quarkus Dev Services, health checks, metrics, and native image support.

Future portability work (aligned with [ADR-0094](/decisions/0094-non-quarkus-jvm-frameworks-use-foreign-function-host) and [Framework Portability Assessment](/evolve/framework-portability-assessment/)):

- Extract driver-level BSON encoding (`BsonDocumentSink`), failure classification (`MongoFailureClassifier`), query planning (`MongoQueryPlan`), and document projection (`MongoDocumentProjector`) so non-Quarkus JVM hosts (Spring foreign-function hosts or standalone `tpf` CLI runtimes) can bind directly to `com.mongodb.reactivestreams.client.MongoClient` without Quarkus CDI wrappers.
- Note that `MongoQueryConnector.forClient(ReactiveMongoClient, Optional<String>)` and `BsonDocumentSink` already avoid Quarkus-specific internals inside the core BSON and query-plan layers, minimizing future extraction cost.
