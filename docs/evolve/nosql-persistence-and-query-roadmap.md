# NoSQL Persistence and Query Roadmap

[ADR-0104](/decisions/0104-mongodb-snapshot-persistence-and-query-connector) establishes TPF's DB-neutral persistence plugin split (`persistence-plugin`, `persistence-sql-plugin`, `persistence-mongodb-plugin`), compile-time `SnapshotDocumentAdapter<T>` generation, and the first NoSQL Query connector (`query-mongodb-connector` / `mongodb.query@1`) on Quarkus.

This design note captures three intentionally deferred follow-up workstreams so their constraints, semantic boundaries, and trade-offs stay visible without inflating the initial MongoDB slice.

## 1. DynamoDB Query connector (`dynamodb.query`)

MongoDB was chosen first because document collections support flexible secondary predicates and cursor-backed total ordering cleanly alongside `persistence-mongodb-plugin`. A companion DynamoDB Query connector (`query-dynamodb-connector`, provider `dynamodb.query@1`) fits AWS-native TPF deployments that already use `pipelineframework-runtime-aws` and DynamoDB tables for business read models.

### Proposed semantic contract

- **Explicit separation from control-plane tables ([ADR-0008](/decisions/0008-separate-state-and-replay-authorities)):** `dynamodb.query` observes application-owned business tables only; TPF control-plane tables (`ExecutionStateStore`, `CommandEffectStore`, `QueryCaptureStore`, `Await*Store`) remain exclusively under framework SPI ownership.
- **No implicit full-table `Scan`:**
  - `get.item` (`ONE_TO_ONE`, `QueryOperation`, `QueryCapabilities.cacheable()`): exact partition key (+ optional sort key) lookup via `GetItem` with optional `ProjectionExpression` and `ConsistentRead` toggle.
  - `query.partition` (`ONE_TO_MANY`, `StreamingQueryOperation`): executes DynamoDB `Query` exclusively with a required partition-key equality predicate (`KeyConditionExpression`), optional sort-key range/prefix predicate (`eq`, `lt`, `lte`, `gt`, `gte`, `between`, `begins_with`), optional secondary `FilterExpression`, optional GSI/LSI `indexName`, explicit `scanIndexForward` direction, and page-bounded reactive streaming (`DynamoDbAsyncClient.queryPaginator`) honoring downstream Reactive Streams demand.
- **Total ordering and ADR-0019 guarantees:** Because DynamoDB returns items with equal GSI keys in no guaranteed order, adding base-table keys to `uniqueBy` or running `OrderingGuard` alone cannot make GSI ties repeatable for ADR-0019 ordinal child identity. Restrict `query.partition` to indexes whose partition + sort key uniquely orders matching items (or encode a deterministic tie-breaker suffix inside the index sort key itself), and use `OrderingGuard` strictly as a runtime invariant check.
- **ADR-0016 presence vs nullability:** DynamoDB distinguishes missing attributes (`attribute_not_exists`) from explicit `AttributeValue.nul(true)` (`attribute_type(..., NULL)`), aligning cleanly with `exists` vs `isNull` in `mongodb.query@1`.
- **Outcome classification:** Map `ProvisionedThroughputExceededException`, `ThrottlingException`, `RequestLimitExceededException`, and network timeouts to `QueryOutcome.TemporarilyUnavailable`; map IAM `AccessDeniedException` / `UnrecognizedClientException` to `QueryOutcome.AuthenticationRequired`.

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
