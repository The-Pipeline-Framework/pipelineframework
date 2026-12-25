# DynamoDB Query Connector

`query-dynamodb-connector` provides a first-party, non-blocking AWS DynamoDB Query provider (`dynamodb.query@1`) backed by AWS SDK v2 `DynamoDbAsyncClient` ([ADR-0105](/decisions/0105-dynamodb-snapshot-persistence-and-query-connector)). It brings read-side DynamoDB observations under TPF's standard Query capture, replay, and deterministic streaming guarantees while forbidding implicit full-table `Scan`.

::: info Separation from Control-Plane Tables
`dynamodb.query@1` reads application-owned business tables only. TPF control-plane tables (`ExecutionStateStore`, `CommandEffectStore`, `QueryCaptureStore`, `Await*Store`) remain strictly separate under framework SPI ownership ([ADR-0008](/decisions/0008-separate-state-and-replay-authorities)).
:::

## Maven dependency and Quarkus setup

Import `quarkus-bom`, `quarkus-amazon-services-bom`, and `pipelineframework-bom`, then add `query-dynamodb-connector` alongside `quarkus-amazon-dynamodb` and your chosen AWS SDK async HTTP client (`netty-nio-client` or `aws-crt-client`):

```xml
<dependencies>
    <dependency>
        <groupId>org.pipelineframework</groupId>
        <artifactId>query-dynamodb-connector</artifactId>
    </dependency>
    <dependency>
        <groupId>io.quarkiverse.amazonservices</groupId>
        <artifactId>quarkus-amazon-dynamodb</artifactId>
    </dependency>
    <dependency>
        <groupId>software.amazon.awssdk</groupId>
        <artifactId>netty-nio-client</artifactId>
    </dependency>
</dependencies>
```

Configure the Quarkus DynamoDB client in `application.properties`:

```properties
quarkus.dynamodb.aws.region=eu-west-1
quarkus.dynamodb.async-client.type=netty
# Optional default table shared with persistence-dynamodb-plugin
persistence.dynamodb.table=app-snapshots
```

Individual query steps may specify `config.table`; otherwise the connector falls back to `persistence.dynamodb.table` (prefixed with `persistence.dynamodb.table-prefix` when set).

## IAM authentication and least-privilege policy

`dynamodb.query@1` uses the AWS SDK v2 default credentials provider chain (ECS task role, Lambda execution role, EKS IRSA) — no database passwords, static access keys, or secret rotation are needed. Scope the worker's IAM policy to `GetItem` and `Query` on the target table and index ARNs, explicitly omitting `dynamodb:Scan`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "TpfDynamoDbQueryReads",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:Query"
      ],
      "Resource": [
        "arn:aws:dynamodb:eu-west-1:123456789012:table/app-snapshots",
        "arn:aws:dynamodb:eu-west-1:123456789012:table/app-snapshots/index/*"
      ]
    }
  ]
}
```

## Operations

`dynamodb.query@1` exposes two non-blocking operations and intentionally omits full-table `Scan`:

| Operation | Step cardinality | Semantics |
| --- | --- | --- |
| `get.item` | `ONE_TO_ONE` | Unary captured point lookup (`GetItem`, `QueryCapabilities.cacheable()`). Requires 1 or 2 key attributes (partition key and optional sort key). Returns `Found` when present or `NotFound` (`not-found`) when absent. |
| `query.partition` | `ONE_TO_MANY` | Finite paginated streaming query (`Query`) over a single partition key (base table or GSI/LSI via `indexName`). Supports `KeyConditionExpression` sort-key predicates, post-query `FilterExpression`, `scanIndexForward`, semantic `limit`, and mandatory `uniqueBy` uniqueness enforcement via `OrderingGuard` ([ADR-0019](/decisions/0019-finite-streaming-query-reuses-one-to-many)). |

## Pipeline configuration examples

### Point lookup (`get.item`)

```yaml
connectors:
  dynamo-store:
    provider: dynamodb.query
    version: 1

types:
  OrderKeyLookup:
    fields:
      pk: string
      sk: string
  OrderView:
    fields:
      id: string
      status: string
      amount: decimal
      city: string

steps:
  - name: Load Order Snapshot
    kind: query
    operation: get.item
    using: dynamo-store
    input: OrderKeyLookup
    output: OrderView
    config:
      table: app-snapshots
      key:
        pk: input.pk
        sk: input.sk
      projection:
        city: address.city
      consistentRead: true
```

### Partition streaming (`query.partition`)

```yaml
connectors:
  dynamo-store:
    provider: dynamodb.query
    version: 1

types:
  TenantOrderLookup:
    fields:
      pk: string
      skPrefix: string
  OrderView:
    fields:
      id: string
      status: string
      amount: decimal
      city: string

steps:
  - name: Stream Tenant Orders
    kind: query
    cardinality: ONE_TO_MANY
    operation: query.partition
    using: dynamo-store
    input: TenantOrderLookup
    output: OrderView
    config:
      table: app-snapshots
      partition:
        pk: input.pk
      sortCondition:
        sk:
          operator: beginsWith
          values: [input.skPrefix]
      filter:
        deletedAt:
          operator: isNull
          values: [false]
      projection:
        city: address.city
      scanIndexForward: true
      consistentRead: true
      uniqueBy: [pk, sk]
      limit: 500
```

## Bounded predicates and ADR-0016 semantics

Every attribute path segment is validated (`[A-Za-z_][A-Za-z0-9_-]*`) and aliased through `ExpressionAttributeNames` (`#n*`) and `ExpressionAttributeValues` (`:v*`), so DynamoDB reserved keywords (`status`, `name`, `ttl`, `data`, `timestamp`) work safely and expression injection is impossible.

| Operator | Supported in `sortCondition` | Supported in `filter` | Meaning |
| --- | --- | --- | --- |
| `eq`, `lt`, `lte`, `gt`, `gte` | Yes | Yes | Typed scalar comparison (`S`, `N`, `B` in `sortCondition`; additionally `BOOL` in `filter`). |
| `ne` | No | Yes | Inequality (`<>`). |
| `between` | Yes | Yes | Inclusive range (`BETWEEN :low AND :high`; inverted bounds rejected using unsigned UTF-8 byte order for strings, numeric order for numbers, and unsigned byte order for binary). |
| `beginsWith` | Yes | Yes | String (`S`) or binary (`B`) prefix match (`begins_with`). |
| `in` | No | Yes | Set membership (`IN (...)`, up to 100 values; supports `input.<path>` collections/arrays). |
| `contains` | No | Yes | Substring or set/list membership (`contains`). |
| `exists` | No | Yes | Attribute presence (`attribute_exists` \| `attribute_not_exists`). |
| `isNull` | No | Yes | Explicit DynamoDB `NUL` (`attribute_type(#n, :nullType)` when `true`; `attribute_exists(#n) AND NOT attribute_type(#n, :nullType)` when `false`). Preserves [ADR-0016](/decisions/0016-field-presence-nullability-and-compatibility) separation between absent attributes and explicit `NUL`. |

## Record projection, `@SnapshotTtl`, and total ordering

`DynamoDbItemProjector` projects DynamoDB items into Java `record` types (or raw `java.util.Map`):

- Explicit `projection` entries map record component names to dotted DynamoDB attribute paths (`city: address.city`). Unmapped record components and `uniqueBy` paths are automatically preserved in `ProjectionExpression` (with overlapping child paths collapsed so DynamoDB never rejects overlapping projection paths).
- Built-in conversions handle nested records (`M`), `List`/`Set`/`Collection` (`L`, `SS`, `NS`, `BS`), String-keyed `Map<String, V>` (`M`), `Optional<T>` (absent or `NUL` becomes `Optional.empty()`), `BigDecimal`/`BigInteger`/primitives (`N`), `byte[]` (`B`), `boolean` (`BOOL`), `UUID`/`LocalDate`/`LocalDateTime`/`Currency`/`Path`/enums (`S`), and `Instant`/`OffsetDateTime` from either ISO-8601 `S` or numeric Unix epoch seconds `N` (matching `@SnapshotTtl` fields written by `persistence-dynamodb-plugin`).
- **GSI total ordering:** On a base table, `(pk, sk)` is strictly unique. On a GSI, DynamoDB does not guarantee repeatable order among items sharing identical GSI keys; target a GSI whose partition + sort key uniquely orders matching items (or encode a deterministic tie-breaker suffix in the index sort key). `OrderingGuard` enforces scalar non-repeating `uniqueBy` tuples at runtime.

## Failure classification, backpressure, and capture/replay

- **Typed outcomes (`get.item`):** Throttling, capacity, service 5xx, and network/timeout errors (`ProvisionedThroughputExceededException`, `RequestLimitExceededException`, `LimitExceededException`, `InternalServerErrorException`, `ThrottlingException`, `SdkClientException`, `TimeoutException`) classify as `TemporarilyUnavailable`; IAM/signature failures (`AccessDeniedException`, `UnrecognizedClientException`, `InvalidSignatureException`, `ExpiredTokenException`) classify as `AuthenticationRequired`; unexpected errors classify as `TerminalFailure`.
- **Paginated streaming (`query.partition`):** `DynamoDbPagePublisher` bridges `DynamoDbAsyncClient.queryPaginator(...).items()` to `Flow.Publisher<T>`, honoring downstream demand, enforcing semantic `limit` accurately even when a `FilterExpression` filters items out, cancelling pagination on downstream cancellation before `QueryStream.termination()` completes, and rejecting duplicate `uniqueBy` tuples via `OrderingGuard`.
- **Capture and replay:** Both `get.item` and `query.partition` integrate with `QueryStepSupport` and `QueryCaptureStore` ([ADR-0020](/decisions/0020-query-capture-uses-immutable-durable-observation-revisions)). Replays return captured observations without re-querying DynamoDB, and mid-stream failures abort staged capture cleanly.
