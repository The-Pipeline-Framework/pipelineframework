---
title: AWS DynamoDB snapshot persistence, @SnapshotTtl, and DynamoDB Query connector
status: accepted
---

# ADR-0105: AWS DynamoDB snapshot persistence, `@SnapshotTtl`, and DynamoDB Query connector

## Context

[ADR-0104](./0104-mongodb-snapshot-persistence-and-query-connector.md) established TPF's database-free core `persistence-plugin`, compile-time `SnapshotDocumentAdapter<T>` generation, `persistence-mongodb-plugin`, and the first NoSQL Query connector (`query-mongodb-connector` / `mongodb.query@1`).

For AWS-native TPF deployments and managed RunTPF environments, **Amazon DynamoDB** is a Tier-1 NoSQL store alongside PostgreSQL:

1. **Managed operational fit:** DynamoDB offers serverless on-demand scaling (`PAY_PER_REQUEST`), IAM-native authentication without long-lived database credentials, native item TTL expiration, and low-latency single-digit millisecond key/partition access that aligns with AWS-hosted TPF services and Lambda/Fargate deployments.
2. **Reuse of compile-time document adapters:** `SnapshotDocumentAdapter<T>` and `DocumentSink` already decouple compile-time canonical record encoding from BSON or any driver library. Moving `SnapshotDocumentAdapterRegistry` into the database-free `persistence-plugin` allows both `persistence-mongodb-plugin` and `persistence-dynamodb-plugin` to share one adapter registry without CDI bean duplication.
3. **Explicit TTL semantics:** DynamoDB TTL requires a top-level numeric Unix epoch-seconds attribute (`N`) and treats absent attributes as non-expiring. A portable `@SnapshotTtl` annotation lets canonical snapshot records declare retention directly and have the compiler validate and emit epoch-seconds bindings at build time.
4. **NoSQL Query boundary for DynamoDB:** Read-side DynamoDB access inside TPF pipelines needs bounded, injection-safe `GetItem` and paginated `Query` operations (`dynamodb.query@1`) that forbid implicit full-table `Scan`, preserve [ADR-0016](./0016-field-presence-nullability-and-compatibility.md) presence vs nullability, and enforce [ADR-0019](./0019-finite-streaming-query-reuses-one-to-many.md) total-order uniqueness and [ADR-0020](./0020-query-capture-uses-immutable-durable-observation-revisions.md) capture/replay.

Business snapshot tables and read-side Query observations remain strictly separate from TPF control-plane tables (`ExecutionStateStore`, `CommandEffectStore`, `QueryCaptureStore`, `Await*Store`) per [ADR-0008](./0008-separate-state-and-replay-authorities.md).

## Decision

TPF introduces first-party AWS DynamoDB snapshot persistence (`persistence-dynamodb-plugin`), portable compile-time `@SnapshotTtl` support across contracts and compiler, and a non-blocking DynamoDB Query connector (`query-dynamodb-connector`, provider `dynamodb.query@1`).

```mermaid
flowchart LR
    REC["Canonical Immutable Record\n(@SnapshotCollection / @SnapshotId / @SnapshotTtl)"] --> COMP["pipelineframework-compiler\n(Build Time)"]
    COMP --> DOC_ADP["SnapshotDocumentAdapter<T>\n(Zero-reflection DocumentSink binding)"]
    DOC_ADP --> CORE["persistence-plugin\n(DB-free core + SnapshotDocumentAdapterRegistry)"]
    CORE --> DDB_PLUG["persistence-dynamodb-plugin\nDynamoDbPersistenceProvider\n(AWS SDK v2 DynamoDbAsyncClient)"]
    DDB_PLUG --> DDB[("Amazon DynamoDB\n(Application Snapshot Tables)")]
    QSTEP["Query Step\n(get.item / query.partition)"] --> QDDB["query-dynamodb-connector\n(dynamodb.query@1)"]
    QDDB --> DDB
```

### 1. Portable `@SnapshotTtl` and document SPI extensions (`pipelineframework-contracts` & `pipelineframework-compiler`)

- **`@SnapshotTtl` (`org.pipelineframework.persistence.annotation.SnapshotTtl`):** Marks at most one top-level non-ID component of a persisted snapshot type as a TTL expiration timestamp. Supported Java types are `Instant`, `OffsetDateTime`, `long`, `Long`, `Optional<Instant>`, `Optional<OffsetDateTime>`, and `Optional<Long>`. An optional `value` attribute overrides the document field name.
- **`DocumentCollectionSpec` and `DocumentSink` (`pipelineframework-runtime-spi`):**
  - `DocumentCollectionSpec` carries `Optional<String> ttlField` (retaining a 3-argument convenience constructor for existing callers) and validates that any declared TTL field exists in `fields` and is not in `idFields`.
  - `DocumentSink` adds `default void putTtlEpochSeconds(String name, Long epochSeconds)` which omits the attribute when `epochSeconds == null` (treating items without a TTL as non-expiring per ADR-0016).
- **Compiler backend selection (`PersistenceBackendSelector`):** Recognizes `-Apersistence.backend=dynamodb|dynamo`, `-Apersistence.provider.class=DynamoDbPersistenceProvider` (or its FQCN), and compile-classpath auto-detection of `DynamoDbPersistenceProvider`, selecting `Selection.DOCUMENT` and emitting zero-reflection `SnapshotDocumentAdapter<T>` CDI beans. `SnapshotDocumentModelResolver` fails compilation early on duplicate `@SnapshotTtl`, nested `@SnapshotTtl`, `@SnapshotTtl` combined with `@SnapshotId` or custom `DocumentCodec`, or unsupported field types.

### 2. Single-table default with `resolveTable(entityType)` seam and self-describing keys (`persistence-dynamodb-plugin`)

- **Shared `SnapshotDocumentAdapterRegistry`:** Moved from `persistence-mongodb-plugin` into database-free `persistence-plugin` (keeping its existing FQCN) so MongoDB and DynamoDB providers share one CDI registry without duplication.
- **Single-table default with per-entity promotion:** `DynamoDbTableResolver` resolves the target table via `persistence.dynamodb.entity-tables.<collectionName>` when present, falling back to `persistence.dynamodb.table` and prepending optional `persistence.dynamodb.table-prefix`. Starting on a single shared table requires one table configuration; moving a high-throughput entity to a dedicated table requires no application code changes, though operators must provision the new table, migrate existing snapshots if historical continuity is required, and update any read-side `dynamodb.query` steps (`config.table`) targeting that entity.
- **Self-describing keys (`DynamoDbKeyCodec`):** Regardless of whether entities share one table or reside in dedicated tables, keys always carry the entity prefix (`%` and `#` escaped as `%25` and `%23`):
  - Single ID: `pk = "<entityType>#<id>"`, `sk = "<entityType>#<id>"` (plus canonical `id` stored as a top-level attribute for direct read-side record projection).
  - Composite ID (`id1, id2, ...`): `pk = "<entityType>#<id1>"`, `sk = "<id2>[#<id3>...]"`.
  - Every item also stores `_entityType` (`persistence.dynamodb.entity-type-attribute`) for unambiguous single-table discrimination.
- **Wire encoding (`DynamoAttributeValueSink`):** Translates `String` -> `S`, `boolean` -> `BOOL`, integers/doubles/`BigDecimal` -> `N` (rejecting non-finite doubles), `Instant`/`LocalDate`/`LocalDateTime`/`OffsetDateTime`/`UUID`/`Currency`/`Path`/enums -> `S` (ISO-8601 for temporals), `byte[]` -> `B`, `null` -> `NUL(true)`, nested records/maps -> `M`, collections -> `L`. `putTtlEpochSeconds` writes Unix epoch seconds (`N`) to both the declared domain field and the table-level `persistence.dynamodb.ttl-attribute` (default `ttl`) when present, omitting both when `null`/`Optional.empty()`.
- **Non-blocking conflict and batching semantics (`DynamoDbPersistenceProvider`):**
  - Declares `isBlocking() == false`, `ThreadSafety.SAFE`, `OrderingRequirement.RELAXED`, `supportsBatch() == true`, `supportsNativeIgnore() == true`, `supportsNativeUpsert() == true`.
  - `persistence.duplicate-key=fail`: ordered conditional `PutItem` (`attribute_not_exists(#pk) AND attribute_not_exists(#sk)`). Mid-batch failure at index `k > 0` surfaces `PartialBatchPersistenceException` with the exact committed prefix `0..k-1`.
  - `persistence.duplicate-key=ignore`: deduplicates duplicate `(table, pk, sk)` within a batch keeping first-write-wins, then issues bounded-concurrent (`persistence.dynamodb.max-concurrency`) conditional `PutItem`s that recover `ConditionalCheckFailedException` as an atomic no-op without overwriting existing items.
  - `persistence.duplicate-key=upsert`: chunks into 25-item `BatchWriteItem` requests, deduplicating same-key items within each chunk (last-write-wins) and retrying `unprocessedItems` with non-blocking exponential backoff (`persistence.dynamodb.batch-retry-max-attempts`).
- **Startup validation and opt-in dev/test bootstrap (`DynamoDbPersistenceConfigurationGuard` & `DynamoDbTableBootstrapper`):** Validates attribute names, collisions, concurrency, and table resolution eagerly on startup. When `persistence.dynamodb.auto-create-table=true` (default `false`), idempotently creates missing tables (`PAY_PER_REQUEST`, string `pk` HASH + `sk` RANGE) and activates DynamoDB TTL on tables hosting adapters with `@SnapshotTtl`.

### 3. Non-blocking DynamoDB Query connector (`query-dynamodb-connector` / `dynamodb.query@1`)

- **No implicit full-table `Scan`:**
  - `get.item` (`ONE_TO_ONE`, `QueryOperation`, `QueryCapabilities.cacheable()`): point lookup by 1 or 2 exact key attributes with optional `ProjectionExpression` and `ConsistentRead`, classifying missing items as `NotFound`.
  - `query.partition` (`ONE_TO_MANY`, `StreamingQueryOperation`): executes DynamoDB `Query` exclusively with a required single-entry `partition` map (`pk -> value` or `input.<path>`), optional single-entry `sortCondition` map (`sk -> eq|lt|lte|gt|gte|between|beginsWith`), optional `indexName` (GSI/LSI), optional `filter` (`FilterExpression`), explicit `scanIndexForward`, optional `consistentRead`, optional semantic `limit`, and mandatory `uniqueBy`.
- **Safe expressions and ADR-0016 nullability:** All attribute path segments are validated and mapped through `ExpressionAttributeNames` (`#n*`) and `ExpressionAttributeValues` (`:v*`), preventing reserved-keyword failures (`status`, `name`, `ttl`, `data`) and expression injection. `exists: true|false` compiles to `attribute_exists` / `attribute_not_exists`; `isNull: true` compiles to `attribute_type(#n, :nullType)` (matching explicit `NUL` only, never absent attributes); `isNull: false` compiles to `attribute_exists(#n) AND NOT attribute_type(#n, :nullType)`.
- **Total ordering and reactive streaming (`DynamoDbPagePublisher` & `OrderingGuard`):** Streams paginated results from `DynamoDbAsyncClient.queryPaginator(...).items()` with Reactive Streams Rule 1.3 signal serialization, demand reservation against `semanticLimit`, cancellation-before-termination, and `OrderingGuard` uniqueness verification over scalar `uniqueBy` tuples. Because DynamoDB does not guarantee repeatable order among equal GSI keys, callers using a GSI must target an index whose partition + sort key uniquely orders matching items (or include a deterministic tie-breaker suffix in the index sort key).
- **Record projection (`DynamoDbItemProjector`):** Projects DynamoDB items into Java `record` types (or `Map`), including nested records, collections, String-keyed maps, `Optional<T>`, and converting numeric epoch seconds (`N`) back into `Instant` / `OffsetDateTime` for `@SnapshotTtl` fields.

### 4. IAM-first authentication and zero-static-secret boundaries

- **No static database credentials or secret rotation:** Both `persistence-dynamodb-plugin` and `query-dynamodb-connector` rely on the AWS SDK v2 default credentials provider chain (ECS task role, Lambda execution role, EKS IRSA, or EC2 instance profile). Neither module defines password, token, or static-secret configuration properties; runtime configuration carries only non-secret identifiers (region, table names, attribute names, index names).
- **Least-privilege ARN-scoped IAM policies:**
  - **Persistence data plane (`persistence-dynamodb-plugin`):** Grant only `dynamodb:PutItem` and `dynamodb:BatchWriteItem` on the exact application table ARN(s) (`arn:aws:dynamodb:<region>:<account>:table/<table-name>`). Exclude `dynamodb:CreateTable`, `dynamodb:UpdateTimeToLive`, `dynamodb:DeleteTable`, and `dynamodb:DeleteItem` in production (`persistence.dynamodb.auto-create-table=false`).
  - **Query data plane (`query-dynamodb-connector`):** Grant only `dynamodb:GetItem` and `dynamodb:Query` on `<table-arn>` and `<table-arn>/index/*` (for queried GSIs/LSIs), explicitly omitting `dynamodb:Scan`.
- **IAM-native suspension and hosting boundary:** Revoking or suspending worker access denies data-plane IAM actions on the worker role directly rather than rotating static secrets. How a hosting platform binds those IAM grants alongside non-secret table/ARN/region metadata belongs to the hosting control plane, not the OSS runtime configuration.

## Rationale

- **Single-table default with `resolveTable` seam minimizes onboarding friction and migration cost:** Applications start with one DynamoDB table (`persistence.dynamodb.table`) and self-describing keys; promoting a hot entity to a dedicated table keeps the exact same key format and application code by setting `persistence.dynamodb.entity-tables.<collectionName>=<table>` alongside provisioning the dedicated table, migrating existing items, and updating read-side `dynamodb.query` step table targets.
- **Reusing `SnapshotDocumentAdapter<T>` avoids parallel adapter models:** Sharing the compiler-generated document adapter SPI and `SnapshotDocumentAdapterRegistry` across MongoDB and DynamoDB guarantees consistent build-time validation, zero reflection, and GraalVM native-image compatibility.
- **Explicit `get.item` and `query.partition` prevent accidental table scans:** Requiring an exact key or partition key makes cost and latency predictable at authoring time while keeping `QueryStepSupport` capture/replay deterministic.

## Consequences

### Positive

- **First-class AWS DynamoDB Tier-1 NoSQL support** for both snapshot persistence (`persistence-dynamodb-plugin`) and read-side Query steps (`query-dynamodb-connector`), fully non-blocking over AWS SDK v2 `DynamoDbAsyncClient`.
- **Portable `@SnapshotTtl` retention** validated at compile time and materialized natively to DynamoDB TTL epoch seconds (while omitting absent values per ADR-0016).
- **Zero CDI ambiguity when combining document plugins:** Moving `SnapshotDocumentAdapterRegistry` into `persistence-plugin` ensures one shared registry bean across MongoDB and DynamoDB.

### Negative and constraints

- **DynamoDB numeric scale canonicalization:** DynamoDB `N` attributes strip trailing fractional zeros (for example `10.50` is returned as `10.5`); read-side callers comparing `BigDecimal` values should compare numerically (`compareTo`) or normalize display scale explicitly.
- **GSI tie ordering responsibility:** DynamoDB does not order ties on non-unique GSI keys; `OrderingGuard` detects duplicate `uniqueBy` tuples at runtime, and index designers must ensure uniquely ordered index sort keys for repeatable ADR-0019 streaming queries.
- **HTTP client choice left to applications:** `persistence-dynamodb-plugin` and `query-dynamodb-connector` depend on `io.quarkiverse.amazonservices:quarkus-amazon-dynamodb`; applications select their preferred AWS async HTTP client (`software.amazon.awssdk:netty-nio-client` or `software.amazon.awssdk:aws-crt-client`) per Quarkus Amazon Services conventions.

## Affected repositories

1. **`pipelineframework-contracts`:** `@SnapshotTtl`, `DocumentCollectionSpec.ttlField`, and `DocumentSink.putTtlEpochSeconds`.
2. **`pipelineframework-compiler`:** `PersistenceBackendSelector` DynamoDB support, `PipelineSemanticAnalysisPhase` simple-name provider resolution, and `@SnapshotTtl` validation/codegen in `SnapshotDocumentModelResolver` and `SnapshotDocumentAdapterGenerator`.
3. **`pipelineframework-runtime`:** Shared `SnapshotDocumentAdapterRegistry` in `persistence-plugin`, new `persistence-dynamodb-plugin` (`DynamoDbPersistenceProvider`, `DynamoDbPersistenceConfig`, `DynamoDbTableResolver`, `DynamoDbKeyCodec`, `DynamoAttributeValueSink`, `DynamoDbFailureClassifier`, `DynamoDbTableBootstrapper`, `DynamoDbPersistenceConfigurationGuard`), updated candidate/publication scripts, and LocalStack integration tests.
4. **`pipelineframework-connectors`:** New `query-dynamodb-connector` (`dynamodb.query@1`), `public-artifacts.json`, manifest packaging, and LocalStack Query + capture/replay integration tests.
5. **`pipelineframework`:** BOM (`framework/bom/pom.xml`), `framework/public-artifacts.json`, `system-tests/components.yml`, system-test contract tests, ADR-0105, and user/evolve docs.
