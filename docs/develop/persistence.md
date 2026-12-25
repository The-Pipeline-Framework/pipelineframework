# Persistence

TPF persists pipeline outputs as immutable snapshots without pulling Hibernate or JPA into your application ([ADR-0100](/decisions/0100-compile-time-sql-snapshot-persistence), [ADR-0104](/decisions/0104-mongodb-snapshot-persistence-and-query-connector), [ADR-0105](/decisions/0105-dynamodb-snapshot-persistence-and-query-connector)). Core `persistence-plugin` is database-free and pairs with `persistence-sql-plugin` (PostgreSQL, MySQL, H2), `persistence-mongodb-plugin` (MongoDB), or `persistence-dynamodb-plugin` (AWS DynamoDB). At build time, `pipelineframework-compiler` validates every persisted type and generates zero-reflection `SnapshotSqlAdapter<T>` (plus deterministic SQL DDL under `META-INF/pipeline/sql/`) or `SnapshotDocumentAdapter<T>` CDI beans.

For the architectural rationale, batching semantics, and Await boundary interactions, see [Persistence Plugin](/architecture/persistence). For production monitoring, pool sizing, and incident triage, see [Persistence Operations](/operate/persistence).

```mermaid
flowchart LR
    TPL["pipeline.tpl\n(and persist)"] --> COMP["pipelineframework-compiler"]
    REC["Canonical Java record\n(@SnapshotTable / @SnapshotCollection / @SnapshotTtl)"] --> COMP
    COMP --> SQL_ADP["SnapshotSqlAdapter<T>\n+ META-INF/pipeline/sql/*.sql"]
    COMP --> DOC_ADP["SnapshotDocumentAdapter<T>\nZero-reflection DocumentSink binding"]
    SQL_ADP --> SQL_P["persistence-sql-plugin\nReactiveSql / JdbcSql"]
    DOC_ADP --> MDB_P["persistence-mongodb-plugin\nMongoPersistenceProvider"]
    DOC_ADP --> DDB_P["persistence-dynamodb-plugin\nDynamoDbPersistenceProvider"]
```

## Persisting canonical records directly

Most applications do not need a separate persistence entity class or mapper. Any immutable Java `record` with an `id` component and supported column types can be persisted directly:

```java
package com.example.payments.domain;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Currency;
import java.util.UUID;

public record PaymentRecord(
        UUID id,
        String csvId,
        BigDecimal amount,
        Currency currency,
        Instant createdAt) {}
```

Attach the persistence plugin in `pipeline.tpl` where you want snapshots recorded:

```tpl
plugin persist = org.pipelineframework.plugin.persistence.PersistenceService

pipeline of PaymentOutput: main
  parse CsvPaymentsInput and persist
  dispatch PaymentRecord and persist
```

By convention, `pipelineframework-compiler` derives:

- **Table name:** `snake_case` from the simple type name (`PaymentRecord` -> `"payment_record"`).
- **Column names:** `snake_case` from each component or field name (`csvId` -> `"csv_id"`, `createdAt` -> `"created_at"`).
- **Primary key:** the component or field named `id` (unless annotated with `@SnapshotId`).

Compute deterministic identifiers at construction or mapping time (for example, `UUID.nameUUIDFromBytes(...)` over the natural business key) rather than relying on database-generated sequences or ORM lifecycle hooks. Deterministic IDs keep retries and crash redrives idempotent under `persistence.duplicate-key=ignore` or `upsert`.

### Supported built-in column types

The compiler validates every column type at build time. Built-in codecs cover:

| Java type | PostgreSQL DDL | MySQL DDL | H2 DDL |
| --- | --- | --- | --- |
| `UUID` | `UUID` | `CHAR(36)` | `UUID` |
| `String` *(no length)* | `TEXT` | `TEXT` (`VARCHAR(255)` if PK) | `TEXT` |
| `String` *(with `length > 0`)* | `VARCHAR(n)` | `VARCHAR(n)` | `VARCHAR(n)` |
| `boolean` / `Boolean` | `BOOLEAN` | `BOOLEAN` | `BOOLEAN` |
| `short` / `Short` | `SMALLINT` | `SMALLINT` | `SMALLINT` |
| `int` / `Integer` | `INTEGER` | `INT` | `INTEGER` |
| `long` / `Long` | `BIGINT` | `BIGINT` | `BIGINT` |
| `float` / `double` | `DOUBLE PRECISION` | `DOUBLE` | `DOUBLE PRECISION` |
| `BigDecimal` | `NUMERIC` | `DECIMAL(38, 6)` | `DECIMAL(38, 6)` |
| `Instant` / `OffsetDateTime` | `TIMESTAMPTZ` | `TIMESTAMP(6)` | `TIMESTAMP WITH TIME ZONE` |
| `LocalDateTime` | `TIMESTAMP` | `TIMESTAMP(6)` | `TIMESTAMP` |
| `LocalDate` | `DATE` | `DATE` | `DATE` |
| `Enum<?>` | `TEXT` / `VARCHAR` | `TEXT` / `VARCHAR` | `TEXT` / `VARCHAR` |
| `Currency` | `TEXT` / `VARCHAR` | `TEXT` / `VARCHAR` | `TEXT` / `VARCHAR` |
| `Path` | `TEXT` / `VARCHAR` | `TEXT` / `VARCHAR` | `TEXT` / `VARCHAR` |
| `byte[]` | `BYTEA` | `LONGBLOB` | `BLOB` |

::: warning Decimal precision across dialects
PostgreSQL emits unconstrained `NUMERIC`, preserving arbitrary `BigDecimal` precision. MySQL and H2 generated DDL default to `DECIMAL(38, 6)`, which rounds values with more than six fractional digits (for example, `0.0000001` rounds to `0.000000`). Validate input precision or override the column definition in your Flyway/Liquibase migration (or via a `String`-backed `ColumnCodec`) whenever more than six fractional digits must be preserved on MySQL or H2.
:::

## Customising tables, columns, and codecs

When an existing database schema or domain type differs from the defaults, add `org.pipelineframework:pipelineframework-api` and annotate the snapshot type using `org.pipelineframework.persistence.annotation` (zero `jakarta.persistence` dependency):

```java
import org.pipelineframework.persistence.annotation.SnapshotColumn;
import org.pipelineframework.persistence.annotation.SnapshotId;
import org.pipelineframework.persistence.annotation.SnapshotTable;

@SnapshotTable("payments")
public record PaymentSnapshot(
        @SnapshotId UUID paymentId,
        @SnapshotColumn(value = "csv_ref", nullable = false, length = 128) String csvId,
        @SnapshotColumn(codec = MoneyAmountCodec.class, nullable = false) Money amount,
        @SnapshotColumn(json = true) String metadataJson) {}
```

- **`@SnapshotTable("name")`** overrides the default `snake_case` table name.
- **`@SnapshotId`** marks one or more primary-key components/fields (supporting composite primary keys).
- **`@SnapshotColumn`** overrides column name, `nullable`, `length`, `json = true` (`JSONB` on PostgreSQL, `JSON` on MySQL/H2), or attaches a custom `ColumnCodec<T, S>`.

### Writing a custom `ColumnCodec`

Implement `org.pipelineframework.persistence.sql.ColumnCodec<T, S>` (from `org.pipelineframework:pipelineframework-runtime-spi`) with a public no-arg constructor when a field uses a custom domain value type:

```java
package com.example.payments.persistence;

import java.math.BigDecimal;
import java.util.Optional;
import org.pipelineframework.persistence.sql.ColumnCodec;
import org.pipelineframework.persistence.sql.SqlColumnType;

public final class MoneyAmountCodec implements ColumnCodec<Money, BigDecimal> {
    @Override
    public Class<Money> domainType() {
        return Money.class;
    }

    @Override
    public SqlColumnType sqlType() {
        return SqlColumnType.DECIMAL;
    }

    @Override
    public Optional<BigDecimal> encode(Money value) {
        return value == null ? Optional.empty() : Optional.ofNullable(value.amount());
    }
}
```

The compiler validates the codec's encoded wire type `S` against the supported SQL types at build time and invokes `encode(...)` directly in the generated adapter without reflection (binding SQL `NULL` when `Optional.empty()` is returned).

### When to keep a separate persistence representation

Keep your canonical pipeline type directly persisted unless one of these applies:

- You want to flatten nested domain objects or collections into a single snapshot table (for example, storing repeated facts or metadata as a JSON text/JSONB column).
- You need a stable schema name or column layout that intentionally differs from the evolving canonical pipeline record.
- You are migrating an existing application whose read-side queries already expect a dedicated flat persistence class via `mappings.persistence`.

## Choosing a persistence driver plugin

Core `persistence-plugin` has no database dependencies. Add the matching driver plugin (all version-managed by `pipelineframework-bom`):

```mermaid
flowchart TD
    Q1{"Which database and runtime?"}
    Q1 -->|"PostgreSQL on Quarkus\n(relational reactive)"| RX_PG["persistence-sql-plugin\nReactiveSqlPersistenceProvider (default)\nquarkus-reactive-pg-client"]
    Q1 -->|"MySQL on Quarkus\n(relational reactive)"| RX_MY["persistence-sql-plugin\nReactiveSqlPersistenceProvider (default)\nquarkus-reactive-mysql-client"]
    Q1 -->|"Embedded H2 / Virtual Threads\n/ portable JDBC"| JDBC["persistence-sql-plugin\nJdbcSqlPersistenceProvider\nquarkus-jdbc-h2 or quarkus-jdbc-postgresql"]
    Q1 -->|"MongoDB on Quarkus\n(NoSQL document store)"| MONGO["persistence-mongodb-plugin\nMongoPersistenceProvider\nquarkus-mongodb-client"]
    Q1 -->|"AWS DynamoDB on Quarkus\n(serverless NoSQL)"| DYNAMO["persistence-dynamodb-plugin\nDynamoDbPersistenceProvider\nquarkus-amazon-dynamodb"]
```

### Reactive SQL (`persistence-sql-plugin` — default SQL)

Use `persistence-sql-plugin` with the default `ReactiveSqlPersistenceProvider` for production Quarkus services targeting PostgreSQL (or MySQL with a Vert.x reactive client):

```xml
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>persistence-plugin</artifactId>
</dependency>
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>persistence-sql-plugin</artifactId>
</dependency>
<dependency>
    <groupId>io.quarkus</groupId>
    <artifactId>quarkus-reactive-pg-client</artifactId>
</dependency>
```

```properties
quarkus.datasource.db-kind=postgresql
quarkus.datasource.reactive.url=vertx-reactive:postgresql://localhost:5432/payments
quarkus.datasource.username=payments
quarkus.datasource.password=payments

persistence.sql.dialect=postgresql
persistence.duplicate-key=ignore
```

Every batch runs asynchronously on the Vert.x event loop via `Pool.withTransaction(conn -> conn.preparedQuery(sql).executeBatch(tuples))`, with zero JDBC threads and native PostgreSQL `ON CONFLICT ("<pk>") DO NOTHING` / `DO UPDATE`.

### JDBC (`persistence-sql-plugin` — opt-in)

JDBC is a blocking API, so why does TPF still ship `JdbcSqlPersistenceProvider`?

1. **Embedded H2 and JDBC-only environments:** Desktop/local applications, demos, and lightweight tests frequently run embedded H2 (`jdbc:h2:file:...` or `jdbc:h2:mem:...`), where no Vert.x reactive SQL client exists.
2. **Explicit event-loop offloading:** TPF's runtime invariant is *reactive by default; blocking work must be explicitly offloaded*. `JdbcSqlPersistenceProvider` checks `Context.isOnEventLoopThread()` and automatically offloads blocking JDBC work onto the Mutiny worker pool (`Infrastructure.getDefaultWorkerPool()`), never blocking a Vert.x event-loop thread.
3. **Zero reactive-client dependency required:** `persistence-sql-plugin` isolates `io.vertx.mutiny.sqlclient.*` references cleanly, so JDBC-only applications can exclude `quarkus-reactive-pg-client` when targeting embedded H2.

Configure `JdbcSqlPersistenceProvider` explicitly:

```xml
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>persistence-plugin</artifactId>
</dependency>
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>persistence-sql-plugin</artifactId>
</dependency>
<dependency>
    <groupId>io.quarkus</groupId>
    <artifactId>quarkus-jdbc-h2</artifactId>
</dependency>
```

```properties
quarkus.datasource.db-kind=h2
quarkus.datasource.jdbc.url=jdbc:h2:file:${user.home}/.myapp/db;AUTO_SERVER=TRUE
quarkus.datasource.username=app
quarkus.datasource.password=app

persistence.provider.class=org.pipelineframework.plugin.persistence.provider.JdbcSqlPersistenceProvider
persistence.sql.dialect=h2
persistence.duplicate-key=ignore
persistence.schema.auto-create=true
```

### MongoDB (`persistence-mongodb-plugin` — NoSQL document store)

Use `persistence-mongodb-plugin` to persist canonical immutable `record`s directly as BSON documents via Quarkus `ReactiveMongoClient` without pulling SQL drivers or Hibernate/Panache onto the classpath ([ADR-0104](/decisions/0104-mongodb-snapshot-persistence-and-query-connector)):

```xml
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>persistence-plugin</artifactId>
</dependency>
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>persistence-mongodb-plugin</artifactId>
</dependency>
<dependency>
    <groupId>io.quarkus</groupId>
    <artifactId>quarkus-mongodb-client</artifactId>
</dependency>
```

```properties
quarkus.mongodb.connection-string=mongodb://localhost:27017
quarkus.mongodb.database=payments

persistence.mongodb.database=payments
persistence.mongodb.collection-prefix=tpf_
persistence.duplicate-key=ignore
```

When `persistence-mongodb-plugin` is on the compile classpath (or `-Apersistence.backend=document` is passed to `maven-compiler-plugin`), `pipelineframework-compiler` validates every persisted record and emits a zero-reflection `SnapshotDocumentAdapter<T>` CDI bean:

- **Direct nested document shapes:** Canonical records with nested records, `List`/`Set`/`Collection`, `Map<String, V>`, `Optional<T>` (absent values omit the BSON field per [ADR-0016](/decisions/0016-field-presence-nullability-and-compatibility)), sealed unions (`_type` discriminator), and `PayloadReference` persist natively without flattening boilerplate.
- **Collection and field naming:** Defaults to `snake_case` collection name, `camelCase` document fields, and `id` -> `_id`. Override with `@SnapshotCollection("custom_name")`, `@SnapshotId` (including composite keys), `@SnapshotField(value = "...", codec = MyDocumentCodec.class)` where needed.
- **Native BSON types and atomic conflict policies:** `BigDecimal` encodes as BSON `Decimal128`, `Instant` as BSON `Date`, `byte[]` as `Binary`, and `UUID`/ISO dates/`Currency`/`Path`/enums as `String`. Batched `ignore` uses atomic `_id`-targeted `$setOnInsert` upserts (failing closed on secondary unique index violations), `upsert` uses atomic `replaceOne(..., upsert=true)`, and `fail` reports committed ordered prefixes via `PartialBatchPersistenceException`.

For reading MongoDB documents inside a pipeline step with Query capture and replay, pair `persistence-mongodb-plugin` with [MongoDB Query Connector](/develop/connectors/mongodb-query).

### AWS DynamoDB (`persistence-dynamodb-plugin` — serverless NoSQL)

Use `persistence-dynamodb-plugin` to persist canonical immutable `record`s directly into Amazon DynamoDB via AWS SDK v2 `DynamoDbAsyncClient` without Hibernate or reflection ([ADR-0105](/decisions/0105-dynamodb-snapshot-persistence-and-query-connector)):

```xml
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>persistence-plugin</artifactId>
</dependency>
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>persistence-dynamodb-plugin</artifactId>
</dependency>
<dependency>
    <groupId>io.quarkiverse.amazonservices</groupId>
    <artifactId>quarkus-amazon-dynamodb</artifactId>
</dependency>
<dependency>
    <groupId>software.amazon.awssdk</groupId>
    <artifactId>netty-nio-client</artifactId>
</dependency>
```

```properties
quarkus.dynamodb.aws.region=eu-west-1
quarkus.dynamodb.async-client.type=netty

# Single-table default (shared across entities with self-describing keys)
persistence.dynamodb.table=app-snapshots
# Optional per-entity dedicated table override (also migrate existing items & update query config.table)
# persistence.dynamodb.entity-tables.payment_record=payments-hot
persistence.duplicate-key=ignore
# Opt-in dev/test bootstrap (keep false in production)
%dev.persistence.dynamodb.auto-create-table=true
```

When `persistence-dynamodb-plugin` is on the compile classpath (or `-Apersistence.backend=dynamodb` is passed to `maven-compiler-plugin`), `pipelineframework-compiler` emits zero-reflection `SnapshotDocumentAdapter<T>` CDI beans:

- **Single-table default with self-describing keys:** Every key component escapes `%` as `%25` and `#` as `%23` (for example, entity `payment_record` with ID `a#b` encodes as `payment_record#a%23b`). Single-ID snapshots store `pk = sk = "<escapedEntityType>#<escapedId>"` alongside `_entityType` and the canonical `id` attribute; composite `@SnapshotId` snapshots store `pk = "<escapedEntityType>#<escapedId1>"` and `sk = "<escapedId2>[#<escapedId3>...]"`. Moving a hot entity to a dedicated table via `persistence.dynamodb.entity-tables.<collectionName>` keeps the same key format and requires zero application code changes, though operators must provision the dedicated table, migrate existing snapshots if needed, and point any read-side `dynamodb.query` steps (`config.table`) to the new table.
- **Native TTL with `@SnapshotTtl`:** Annotate a single top-level `Instant`, `OffsetDateTime`, `long`, `Long`, or `Optional<...>` field with `@SnapshotTtl` to materialize Unix epoch seconds (`N`) into both the domain field and `persistence.dynamodb.ttl-attribute` (default `ttl`). `null` or `Optional.empty()` omits the TTL attribute so the item does not expire. **Writing the epoch-seconds attribute alone does not activate expiration** — in production (where `auto-create-table=false`), enable DynamoDB TTL on every table hosting `@SnapshotTtl` entities using the configured `ttl-attribute` name.
- **Production table and TTL provisioning:** Provision snapshot tables via Terraform/CloudFormation or AWS CLI before deploying (matching `pk-attribute`, `sk-attribute`, and `ttl-attribute`):

```bash
aws dynamodb create-table \
  --table-name app-snapshots \
  --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S \
  --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

# Required whenever any snapshot mapped to this table uses @SnapshotTtl
aws dynamodb update-time-to-live \
  --table-name app-snapshots \
  --time-to-live-specification "Enabled=true, AttributeName=ttl"
```

- **Non-blocking conflict and batch policies:** `fail` issues ordered conditional `PutItem` calls with exact `PartialBatchPersistenceException` prefix reporting; `ignore` deduplicates duplicate keys within a batch (first-write-wins) and runs bounded-concurrent conditional `PutItem` calls (`persistence.dynamodb.max-concurrency`); `upsert` chunks into 25-item `BatchWriteItem` requests with last-write-wins chunk deduplication and exponential backoff for `unprocessedItems`.
- **IAM authentication (no static secrets):** `persistence-dynamodb-plugin` authenticates via the AWS SDK v2 default credentials provider chain (ECS task role, Lambda execution role, EKS IRSA) and requires no database passwords, static access keys, or secret rotation. Scope the worker's IAM role strictly to the application snapshot table ARN(s) and exclude DDL actions (`CreateTable`, `UpdateTimeToLive`) in production:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "TpfDynamoDbSnapshotWrites",
      "Effect": "Allow",
      "Action": [
        "dynamodb:PutItem",
        "dynamodb:BatchWriteItem"
      ],
      "Resource": "arn:aws:dynamodb:eu-west-1:123456789012:table/app-snapshots"
    }
  ]
}
```

For reading DynamoDB items or partitions inside a pipeline step with Query capture and replay, pair `persistence-dynamodb-plugin` with [DynamoDB Query Connector](/develop/connectors/dynamodb-query).

## Schema DDL and production migrations

At compile time, `pipelineframework-compiler` emits one SQL file per persisted table under `target/classes/META-INF/pipeline/sql/<table_name>.sql`:

```sql
CREATE TABLE IF NOT EXISTS "payment_record" (
    "id" UUID NOT NULL,
    "csv_id" TEXT NOT NULL,
    "amount" NUMERIC NOT NULL,
    "currency" TEXT,
    "created_at" TIMESTAMPTZ NOT NULL,
    PRIMARY KEY ("id")
);
```

- **Production:** Keep `persistence.schema.auto-create=false` (the default). Copy or version the generated DDL into Flyway or Liquibase migrations, add read-side indexes (such as `(document_id, observed_at)` or `(sha256)`), and apply migrations as an explicit deployment step before rolling application pods.
- **Local development and tests:** Set `persistence.schema.auto-create=true` (or `%dev.persistence.schema.auto-create=true` / `%test.persistence.schema.auto-create=true`) so `SnapshotSchemaBootstrapper` runs `CREATE TABLE IF NOT EXISTS` idempotently on startup.

## Querying persisted snapshots on the read side

TPF's persistence plugin owns the **write** side of pipeline snapshots. Read-side APIs, dashboards, and UIs query those flat tables directly without needing an ORM:

- **Reactive services:** Inject `io.vertx.mutiny.sqlclient.Pool` and run parameterised queries against the quoted `snake_case` table and column names.
- **JDBC / local services:** Inject `javax.sql.DataSource` and use `PreparedStatement` with `try-with-resources`.
- **Legacy JPA schemas:** If your pipeline needs to **read** an existing Hibernate/JPA database as a Pipeline input or enrichment step, keep Hibernate strictly inside the optional `query-jpa` or `query-hibernate-reactive` Query connectors (see [JPA Query Connector](/architecture/jpa-query-connector/)).

::: tip Numeric scale on `BigDecimal` columns
Generated DDL uses unconstrained `NUMERIC` on PostgreSQL and `DECIMAL(38, 6)` on H2 and MySQL. JDBC drivers (notably H2) return `BigDecimal` values with scale `6` (for example `12.340000`). Normalise display scale explicitly in your read-side row mapper (such as `.setScale(2, RoundingMode.HALF_UP)`) or compare with `BigDecimal.compareTo(...)` when exact display scale matters.
:::

## Migrating from Hibernate / JPA (`@Entity`)

Upgrading an existing TPF application from `StatelessReactivePersistenceProvider`, `ReactivePanachePersistenceProvider`, or `VThreadPersistenceProvider` to zero-ORM SQL snapshot persistence follows five mechanical steps:

| Before (Hibernate / JPA) | After (ADR-0100 Zero-ORM SQL) |
| --- | --- |
| `quarkus-hibernate-reactive-panache` or `quarkus-hibernate-orm` | Remove both; keep `persistence-plugin` + `persistence-sql-plugin` + `quarkus-reactive-pg-client` / `quarkus-reactive-mysql-client` (reactive) or `quarkus-jdbc-h2`/`quarkus-jdbc-postgresql` (JDBC) |
| `persistence.provider.class=StatelessReactivePersistenceProvider` or `VThreadPersistenceProvider` | Omit for default `ReactiveSqlPersistenceProvider`, or set `JdbcSqlPersistenceProvider` for JDBC/H2 |
| `quarkus.hibernate-orm.schema-management.strategy=update` | Remove; use Flyway/Liquibase in production and `persistence.schema.auto-create=true` in dev/test |
| `@Entity`, `@Table`, `@Id`, `@Column`, `@Lob` | Plain immutable `record` (default), or `@SnapshotTable`, `@SnapshotId`, `@SnapshotColumn` |
| `@PrePersist` / `@PreUpdate` computing IDs or defaults | Compute deterministic IDs and defaults in the record constructor or `Mapper.toExternal(...)` |
| `@Convert(converter = ...)` | `@SnapshotColumn(codec = MyColumnCodec.class)` implementing `ColumnCodec<T, S>` |
| `@ElementCollection` / `@Embedded` / `@ManyToOne` | Flatten scalar fields or serialise bounded metadata into a JSON text/`JSONB` column (`@SnapshotColumn(json = true)`) |
| `EntityManager` JPQL read-side queries | Parameterised `DataSource` (JDBC) or `Pool` (Vert.x) queries over quoted `snake_case` tables/columns |

### Step-by-step migration checklist

1. **Update BOMs and dependencies:**
   - Import `quarkus-bom` `4.0.1` and `pipelineframework-bom` `27.1.1-SNAPSHOT` (or newer).
   - Remove `quarkus-hibernate-reactive-panache`, `quarkus-hibernate-orm`, and any Hibernate exclusions from `persistence-plugin`.
   - Add `org.pipelineframework:persistence-sql-plugin` (BOM-managed) alongside `persistence-plugin`.
   - Ensure `org.pipelineframework:pipelineframework-api` is on the compile classpath if you use `@SnapshotTable`/`@SnapshotId`/`@SnapshotColumn` or `ColumnCodec`.
   - Ensure the target driver is present: `quarkus-reactive-pg-client` for reactive PostgreSQL, `quarkus-reactive-mysql-client` for reactive MySQL, or `quarkus-jdbc-h2` / `quarkus-jdbc-postgresql` / `quarkus-jdbc-mysql` for JDBC.
2. **Convert persisted classes and preserve existing data:**
   - Replace mutable `@Entity` classes with immutable Java `record`s where possible (removing boilerplate `Mapper` classes when the canonical record already has the right fields), or replace `jakarta.persistence.*` annotations with `@SnapshotTable` / `@SnapshotId` / `@SnapshotColumn`.
   - **Preserve existing rows:** annotate migrated records with `@SnapshotTable("<existing_table>")` and `@SnapshotColumn("<existing_column>")` to keep writing to existing tables, or write and verify an explicit SQL migration copying historical rows into the new `snake_case` tables before switching read-side queries.
   - Move any `@PrePersist` deterministic ID calculation (such as `UUID.nameUUIDFromBytes`) into the canonical constructor or `Mapper.toExternal(...)`.
   - Remove `@Lob` (unbounded `String` maps to `TEXT`, `byte[]` maps to `BYTEA`/`BLOB`/`LONGBLOB` automatically) and remove JPA `@Index` annotations (define indexes in your SQL migration scripts instead). **PostgreSQL `@Lob` data migration:** Hibernate on PostgreSQL may have mapped `@Lob` columns to PostgreSQL `OID` large-object references rather than inline `TEXT` or `BYTEA`. Keeping existing table and column names alone is insufficient for `OID`-backed columns — execute and verify an explicit schema and data migration converting `OID` values (for example via `convert_from(lo_get(col), 'UTF8')` to `TEXT`, or `lo_get(col)` to `BYTEA`) before deploying the new `SnapshotSqlAdapter`.
3. **Update `application.properties`:**
   - Remove all `quarkus.hibernate-orm.*` properties.
   - Set `persistence.sql.dialect` (`postgresql`, `mysql`, or `h2`) and `persistence.duplicate-key` (`ignore` or `upsert` for idempotent redrive).
   - For JDBC/H2 apps, set `persistence.provider.class=org.pipelineframework.plugin.persistence.provider.JdbcSqlPersistenceProvider`.
   - Remove `-Apersistence.provider.class=...` from `maven-compiler-plugin` if it referenced a retired Hibernate provider.
4. **Migrate read-side queries:**
   - Replace `EntityManager` queries with parameterised SQL over `DataSource` or `Pool`.
   - Quote `snake_case` identifiers using the dialect's identifier quote character — double quotes (`"document_id"`, `"observed_at"`) for PostgreSQL and H2, or backticks (`` `document_id` ``, `` `observed_at` ``) for MySQL (unless `ANSI_QUOTES` is explicitly enabled on every connection) — and handle `TIMESTAMP WITH TIME ZONE` (`OffsetDateTime` -> `Instant`) and `BigDecimal` scale cleanly.
   - If the application maintained a UI-only table that was never persisted through a TPF persistence aspect (so no `SnapshotSqlAdapter` is generated for it), manage its `CREATE TABLE IF NOT EXISTS` explicitly alongside your migrations or startup initialisation.
5. **Verify the build and dependency tree:**
   - Compile and confirm `META-INF/pipeline/sql/*.sql` and `*SnapshotSqlAdapter.class` are emitted.
   - Run `mvn dependency:tree` and confirm zero Hibernate or `jakarta.persistence` artefacts remain in your persistence module.
   - Run your integration tests against a real PostgreSQL or H2 database, including duplicate-key redrive coverage.

See [Persistence Configuration](/develop/configuration/all-settings#persistence-configuration) for the full property table and [Persistence Operations](/operate/persistence) for production rollout and monitoring.
