# MongoDB Query Connector

`query-mongodb-connector` provides a first-party, non-blocking MongoDB document Query provider (`mongodb.query@1`) backed by Quarkus `ReactiveMongoClient` ([ADR-0104](/decisions/0104-mongodb-snapshot-persistence-and-query-connector)). It brings read-side document observations under TPF's standard Query capture, replay, and deterministic streaming guarantees without pulling Hibernate or JPA into the application.

## Maven dependency and Quarkus setup

Import `quarkus-bom` and `pipelineframework-bom`, then add `query-mongodb-connector` alongside `quarkus-mongodb-client`:

```xml
<dependencies>
    <dependency>
        <groupId>org.pipelineframework</groupId>
        <artifactId>query-mongodb-connector</artifactId>
    </dependency>
    <dependency>
        <groupId>io.quarkus</groupId>
        <artifactId>quarkus-mongodb-client</artifactId>
    </dependency>
</dependencies>
```

Configure the Quarkus MongoDB connection in `application.properties`:

```properties
quarkus.mongodb.connection-string=mongodb://localhost:27017
quarkus.mongodb.database=orders
```

Individual query steps may override the database via `config.database`; otherwise the connector falls back to `quarkus.mongodb.database`.

## Operations

`mongodb.query@1` exposes two non-blocking operations:

| Operation | Step cardinality | Semantics |
| --- | --- | --- |
| `find.one` | `ONE_TO_ONE` | Unary captured query (`QueryCapabilities.cacheable()`). Returns `Found` for one document, `NotFound` (`not-found`) for zero documents, or `TerminalFailure` (`multiple-results`) when more than one document matches without `orderBy` + `limit: 1`. |
| `find.many` | `ONE_TO_MANY` | Finite cursor-backed streaming query backed by `ReactiveMongoCollection.find(...)`. Enforces a declared total order (`uniqueBy` must be an ordered suffix of `orderBy`) and validates strictly non-repeating ordering tuples at runtime via `OrderingGuard` ([ADR-0019](/decisions/0019-finite-streaming-query-reuses-one-to-many)). |

## Pipeline configuration example

Declare the logical canonical types and a named `mongodb.query` binding, then reference it from unary (`find.one`) or streaming (`find.many`) `kind: query` steps.

### Unary lookup (`find.one`)

```yaml
connectors:
  mongo-store:
    provider: mongodb.query
    version: 1

types:
  CustomerLookup:
    fields:
      customerId: string
  CustomerRiskView:
    fields:
      id: string
      customerId: string
      tier: string
      score: int32
      exposure: decimal

steps:
  - name: Load Customer Risk
    kind: query
    operation: find.one
    using: mongo-store
    input: CustomerLookup
    output: CustomerRiskView
    config:
      collection: customer_risks
      where:
        customerId:
          operator: eq
          values: [input.customerId]
        profile.region:
          operator: prefix
          values: [EU-]
        deletedAt:
          operator: isNull
          values: [false]
      projection:
        id: _id
        customerId: customerId
        tier: profile.tier
        score: score
        exposure: exposure
      result: single
```

### Finite cursor streaming (`find.many`)

```yaml
connectors:
  mongo-store:
    provider: mongodb.query
    version: 1

types:
  CustomerHistoryLookup:
    fields:
      customerId: string
  CustomerRiskView:
    fields:
      id: string
      customerId: string
      tier: string
      score: int32
      exposure: decimal

steps:
  - name: Stream Customer Risk History
    kind: query
    cardinality: ONE_TO_MANY
    operation: find.many
    using: mongo-store
    input: CustomerHistoryLookup
    output: CustomerRiskView
    config:
      collection: customer_risks
      where:
        customerId:
          operator: eq
          values: [input.customerId]
      projection:
        id: _id
        customerId: customerId
        tier: profile.tier
        score: score
        exposure: exposure
      orderBy:
        score: asc
        _id: asc
      uniqueBy: [_id]
      limit: 500
```

## Bounded predicates and ADR-0016 semantics

Collection names and dotted field paths are validated strictly (`[A-Za-z_][A-Za-z0-9_-]*` per path segment; `system.*` collections and `$` operator segments are rejected) to prevent MongoDB operator injection.

| Operator | Values | Meaning |
| --- | --- | --- |
| `eq`, `ne`, `gt`, `gte`, `lt`, `lte` | 1 scalar or `input.<path>` | Standard typed BSON comparison (`BigDecimal` -> `Decimal128`, `Instant` -> `Date`, `UUID`/`LocalDate`/`Enum` -> `String`). |
| `between` | 2 scalars or `input.<path>` | Inclusive range (`>= low` and `<= high`). |
| `in`, `nin` | 1+ scalars or a single `input.<path>` collection/array | Membership or exclusion. |
| `prefix` | 1 string or `input.<path>` | Anchored prefix match (`^` with regex metacharacters escaped, allowing MongoDB index prefix scans). Arbitrary regexes are intentionally excluded. |
| `contains` | 1 scalar or `input.<path>` | Scalar array-element equality match on the target BSON field (collection/map operands rejected). |
| `exists` | 1 boolean | Field presence (`$exists: true\|false`). |
| `isNull` | 1 boolean | Explicit BSON null (`$type: null` when `true`; `$exists: true` and `$not: { $type: null }` when `false`). Preserves [ADR-0016](/decisions/0016-field-presence-nullability-and-compatibility) separation between absent fields and explicit `null` values. |

## Record projection and BSON type mapping

`MongoDocumentProjector` projects documents into Java `record` types (or raw `org.bson.Document`):

- Explicit `projection` entries map record component names to dotted BSON field paths (`tier: profile.tier`), and the connector pushes those paths plus `orderBy` fields down to MongoDB as a server-side projection.
- When `projection` is omitted, record component names map directly to top-level BSON fields. If a record declares an `id` component and the document has no `id` field, `_id` is read automatically so snapshots persisted by `persistence-mongodb-plugin` project without boilerplate.
- Built-in conversions handle nested records, `List`/`Set`/`Map`, `Optional<T>` (absent or `null` becomes `Optional.empty()`), `Decimal128` -> `BigDecimal`, `Date` -> `Instant`, ISO-8601 strings -> `LocalDate`/`LocalDateTime`/`OffsetDateTime`/`UUID`, `ObjectId` -> `String`, `Binary` -> `byte[]`, `Currency`, `Path`, and enums.

## Failure classification, streaming backpressure, and capture/replay

- **Typed outcomes (`find.one`):** Transient driver/topology failures (`MongoTimeoutException`, `MongoSocketException`, `MongoNotPrimaryException`, `MongoNodeIsRecoveringException`, `MongoServerUnavailableException`, and `TransientTransactionError`/`RetryableWriteError` labels) classify as `TemporarilyUnavailable`; authentication/authorization failures (`MongoSecurityException` or error codes `13` / `18`) classify as `AuthenticationRequired`; `multiple-results` and unexpected errors classify as `TerminalFailure`.
- **Native cursor streaming (`find.many`):** `MongoCursorPublisher` bridges MongoDB's reactive cursor directly to `Flow.Publisher<T>`, honoring downstream demand, enforcing `semanticLimit`, closing the cursor on downstream cancellation before `QueryStream.termination()` completes, and rejecting duplicate ordering tuples via `OrderingGuard`.
- **Capture and replay:** Both `find.one` and `find.many` integrate with `QueryStepSupport` and `QueryCaptureStore` ([ADR-0020](/decisions/0020-query-capture-uses-immutable-durable-observation-revisions)). Replays return captured observations without re-querying MongoDB, and a mid-stream failure aborts staged capture so partial prefixes are never committed.
