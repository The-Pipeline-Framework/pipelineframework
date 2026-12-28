# Dependency Management

Proper dependency management is crucial for maintaining clean, modular pipeline applications.

## Quarkus platform and Java alignment

TPF follows Quarkus **4.0.1**'s Java support posture ([ADR-0106](/decisions/0106-java-21-minimum-java-25-lts-recommended)):
**Java 21 minimum** for published framework library bytecode (`major version: 65`) and **Java 25 LTS
recommended** as the default JDK and runtime for TPF applications, container images, AWS Lambda deployments,
and CLI/Mandrel builds. Import both the Quarkus platform BOM and the TPF product BOM in
the application parent. The TPF BOM pins the contracts, compiler, runtime, Connectors, Blocks and Expansions that
were tested together. Use the same Quarkus version for the Quarkus Maven plugin and annotation processors. Child
modules should inherit those versions. If your application uses Lombok with OpenJDK 25, pin Lombok **`1.18.48` or newer** and omit `--enable-preview` from `maven-compiler-plugin`.

```xml
<properties>
    <quarkus.platform.version>4.0.1</quarkus.platform.version>
    <tpf.version>26.12.2</tpf.version>
</properties>

<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>io.quarkus.platform</groupId>
            <artifactId>quarkus-bom</artifactId>
            <version>${quarkus.platform.version}</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
        <dependency>
            <groupId>io.quarkus.platform</groupId>
            <artifactId>quarkus-amazon-services-bom</artifactId>
            <version>${quarkus.platform.version}</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
        <dependency>
            <groupId>org.pipelineframework</groupId>
            <artifactId>pipelineframework-bom</artifactId>
            <version>${tpf.version}</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>
```

Include the Amazon Services BOM when using `pipelineframework-runtime-aws` or the DynamoDB, SQS, or S3 extensions directly.
Use the platform-aligned BOM rather than an independently versioned Quarkiverse
Amazon Services BOM. Leave gRPC, protobuf, OpenTelemetry, JUnit, and Testcontainers
dependency versions to the platform BOM; generation tools and runtime libraries
must agree. Testcontainers 2 modules use names such as
`testcontainers-junit-jupiter`, `testcontainers-localstack`, and
`testcontainers-postgresql`.

Native builds require GraalVM/Mandrel **25.0 or newer**, even when compiling the
application with Java 21. Use Quarkus's supported native builder container with
`-Dquarkus.native.enabled=true -Dquarkus.native.container-build=true`; the native
validation workflow uses this path. GraalVM for JDK 21 is no longer a supported
native builder. See the [Quarkus native-builder announcement](https://quarkus.io/blog/mandrel-25-minimum-version/).

TPF core persistence (`persistence-plugin`) is database-free and zero-ORM ([ADR-0100](/decisions/0100-compile-time-sql-snapshot-persistence), [ADR-0104](/decisions/0104-mongodb-snapshot-persistence-and-query-connector), [ADR-0105](/decisions/0105-dynamodb-snapshot-persistence-and-query-connector)): starting with `pipelineframework-bom` `27.1.1-SNAPSHOT` (and the next stable release), relational services pair it with `persistence-sql-plugin` plus `quarkus-reactive-pg-client` (`ReactiveSqlPersistenceProvider`) or `quarkus-jdbc-h2` / `quarkus-jdbc-postgresql` (`JdbcSqlPersistenceProvider`), MongoDB services pair it with `persistence-mongodb-plugin` plus `quarkus-mongodb-client` (`MongoPersistenceProvider`), and AWS DynamoDB services pair it with `persistence-dynamodb-plugin` plus `quarkus-amazon-dynamodb` and an AWS async HTTP client (`DynamoDbPersistenceProvider`). Prior releases such as `26.12.2` bundle SQL providers directly inside `persistence-plugin` and do not include the split plugins. TPF reference applications test against PostgreSQL 17, MongoDB 7, and DynamoDB (LocalStack). Quarkus `4.0.1` aligns on **Jackson 3** (`tools.jackson.core:jackson-core` / `jackson-databind:3.1.8` with `com.fasterxml.jackson.core:jackson-annotations:2.21`), **CDI 5.0** (`jakarta.cdi:jakarta.cdi-api:5.0.0`), and **Vert.x 5** (`5.2.3`). Applications that additionally use Hibernate ORM or Hibernate Reactive (for example, through the optional `query-jpa` or `query-hibernate-reactive` Query connectors) require PostgreSQL 14 or newer and currently pick up pre-Final Hibernate candidate releases (`hibernate-core:8.0.0.CR2` and `hibernate-reactive-core:5.1.0.CR3`) from Quarkus `4.0.1`.

When running on the recommended **OpenJDK 25 LTS** runtime (compiling to either Java 25 or Java 21
bytecode), you can opt into Project Leyden AOT caching without adding Maven profiles by
packaging with `-Dquarkus.package.jar.type=aot-jar`, training `app.aot` on the target OpenJDK 25
runtime (`-XX:AOTCacheOutput=app.aot` or `-Dquarkus.package.jar.aot.enabled=true -Dquarkus.package.jar.aot.type=aot -Dquarkus.package.jar.aot.phase=integration-tests`),
and booting from `target/quarkus-app` with `-XX:AOTCache=app.aot -jar quarkus-run.jar`
(or passing `-XX:AOTCache=target/quarkus-app/app.aot` when launching from the module root).
Passing `-Dquarkus.package.jar.type=aot-jar` is required in Quarkus `4.0.1` so Leyden caches
Quarkus and application classes on the system classpath rather than falling back to `fast-jar`'s
`RunnerClassLoader`, and real runtime training is required because `aot.phase=build` exits after
static init before Vert.x, gRPC, REST, TLS, and TPF runtime classes load. Do **not** set `aot-jar`
as an unconditional POM default: it is designed for AOT-cached runs and is slower than `fast-jar`
without an AOT cache. You can also opt into `-XX:+UseCompactObjectHeaders` on Java 25 LTS for lower
live RSS (~7% on representative Quarkus/TPF monoliths when combined with Leyden AOT); ensure the
flag matches identically between AOT cache training and runtime boot. The JVM defaults to
`-XX:AOTMode=auto`, falling back cleanly if runtime flags diverge; add `-XX:AOTMode=on` when you
want fail-fast cache validation. Using an AOT cache requires the exact OS, architecture, and
OpenJDK 25 runtime version used at training time; Java 21 runtimes cannot load a JDK 25 AOT cache.
See [JVM Packaging and Project Leyden AOT](/deploy/jvm-aot-packaging) for full training recipes,
Compact Object Headers benchmarks, class-loading verification, container parity, and operational caveats.

For the upstream changes, see the Quarkus migration guide for
[4.0](https://github.com/quarkusio/quarkus/wiki/Migration-Guide-4.0) alongside the
[3.39](https://github.com/quarkusio/quarkus/wiki/Migration-Guide-3.39) baseline.

## Application parent POM

The application parent defines common properties and imports both product BOMs. It is an application-owned POM;
do not use TPF's internal `framework-parent` publication coordinator as the application parent. The Quarkus extension
dependency remains `org.pipelineframework:pipelineframework`:

```xml
<!-- pom.xml -->
<project>
    <groupId>com.example</groupId>
    <artifactId>my-pipeline-application-parent</artifactId>
    <version>1.0.0</version>
    <packaging>pom</packaging>

    <properties>
        <!-- Applications may use 25 (recommended) or 21 (minimum supported baseline); TPF libraries remain Java 21 bytecode. -->
        <maven.compiler.release>25</maven.compiler.release>
        <quarkus.platform.version>4.0.1</quarkus.platform.version>
        <tpf.version>26.12.2</tpf.version>
    </properties>

    <modules>
        <module>common</module>
        <module>step-one-svc</module>
        <module>step-two-svc</module>
        <module>orchestrator-svc</module>
    </modules>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>io.quarkus.platform</groupId>
                <artifactId>quarkus-bom</artifactId>
                <version>${quarkus.platform.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
            <dependency>
                <groupId>io.quarkus.platform</groupId>
                <artifactId>quarkus-amazon-services-bom</artifactId>
                <version>${quarkus.platform.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
            <dependency>
                <groupId>org.pipelineframework</groupId>
                <artifactId>pipelineframework-bom</artifactId>
                <version>${tpf.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
            <dependency>
                <groupId>com.example</groupId>
                <artifactId>common</artifactId>
                <version>${project.version}</version>
            </dependency>
            <dependency>
                <groupId>org.pipelineframework</groupId>
                <artifactId>pipelineframework</artifactId>
            </dependency>
        </dependencies>
    </dependencyManagement>

    <build>
        <pluginManagement>
            <plugins>
                <plugin>
                    <groupId>io.quarkus.platform</groupId>
                    <artifactId>quarkus-maven-plugin</artifactId>
                    <version>${quarkus.platform.version}</version>
                    <extensions>true</extensions>
                </plugin>
                <plugin>
                    <groupId>org.apache.maven.plugins</groupId>
                    <artifactId>maven-compiler-plugin</artifactId>
                    <configuration>
                        <annotationProcessorPaths>
                            <path>
                                <groupId>io.quarkus</groupId>
                                <artifactId>quarkus-extension-processor</artifactId>
                                <version>${quarkus.platform.version}</version>
                            </path>
                        </annotationProcessorPaths>
                    </configuration>
                </plugin>
            </plugins>
        </pluginManagement>
    </build>
</project>
```

The `${tpf.version}` property selects one tested product set. The imported TPF BOM supplies the matching version for
`org.pipelineframework:pipelineframework` and the other managed TPF artifacts used by child services.

## Service POMs

Services declare dependencies on the common module and framework. The core Quarkus runtime and deployment components are bundled through `org.pipelineframework:pipelineframework`:

```xml
<!-- step-one-svc/pom.xml -->
<project>
    <parent>
        <groupId>com.example</groupId>
        <artifactId>my-pipeline-application-parent</artifactId>
        <version>1.0.0</version>
    </parent>

    <artifactId>step-one-svc</artifactId>

    <dependencies>
        <dependency>
            <groupId>com.example</groupId>
            <artifactId>common</artifactId>
        </dependency>
        <dependency>
            <groupId>org.pipelineframework</groupId>
            <artifactId>pipelineframework</artifactId>
        </dependency>
    </dependencies>
</project>
```

## Optional runtime modules

Core `org.pipelineframework:pipelineframework` intentionally excludes gRPC transport (`quarkus-grpc`), the OpenTelemetry SDK/OTLP exporter (`quarkus-opentelemetry`), AWS SDK, Kafka client, and Maven Resolver dependencies so default services and Lambda packages stay slim. Core still includes `io.opentelemetry:opentelemetry-api` so telemetry instrumentation compiles and safely no-ops until an exporter is added. Add optional runtime modules only to services that enable those capabilities; all TPF artefacts are version-managed by `pipelineframework-bom` and Quarkus extensions by `quarkus-bom`:

| Artefact | When to include | Notes |
| --- | --- | --- |
| `org.pipelineframework:pipelineframework` | Always (for Quarkus pipeline services) | Core runtime, REST/HTTP/Function/local wiring, protobuf wire types, `opentelemetry-api`, in-memory/local providers, local `file:`/`jar` release validation, and orchestration SPIs. |
| `org.pipelineframework:pipelineframework-runtime-grpc` | Any service compiled with `transport: GRPC`, running a gRPC transition worker (`pipeline.orchestrator.worker.grpc.*`), or using gRPC checkpoint publication (`GRPC` handoff targets) | Quarkus extension providing `quarkus-grpc`, gRPC step/streaming adapters, context interceptors, `GrpcPipelineTransitionWorker`, `GrpcTransitionWorkerService`, `CheckpointPublicationGrpcService`, `RpcMetrics`, and `GrpcTransportStatusExtractor`. |
| `io.quarkus:quarkus-opentelemetry` | Any service exporting OpenTelemetry traces, metrics, or logs (for example OTLP or logging exporters) | Standard Quarkus extension (version-managed by `quarkus-bom`). Omit only on slim Lambdas or local/REST services that do not export OpenTelemetry telemetry through any exporter; this keeps `quarkus-grpc-common`, `io.grpc:*`, and Guava off the default runtime classpath. |
| `org.pipelineframework:pipelineframework-runtime-aws` | Any service using `dynamo`, `sqs`, or `s3` runtime providers (`state-provider=dynamo`, `dispatcher-provider=sqs`, `dlq-provider=sqs`, `await-admission.store=dynamo`, SQS await or transition workers, S3/Dynamo release stores, or Dynamo shared circuit state) | Quarkus extension; also import `quarkus-amazon-services-bom` in the parent POM. Pulled transitively by `pipelineframework-aws-durable-coordination-host`. |
| `org.pipelineframework:pipelineframework-runtime-kafka` | Orchestrator services enabling Kafka await (`tpf.await.kafka.reactive-messaging.enabled=true`) or Kafka checkpoint handoff (`tpf.checkpoint.kafka.*`) | Pair with `io.quarkus:quarkus-messaging-kafka` for the SmallRye Kafka connector. |
| `org.pipelineframework:pipelineframework-runtime-release-resolver` | Hosted or shared Coordinators admitting canonical `maven:` Release closures at runtime via `HostedReleaseAdminResource` or `PipelineReleaseRegistrar` | Quarkus extension wrapping `pipelineframework-release-resolver` (Apache Maven Resolver + Quarkus `maven-resolver-spi` parent-first metadata). Not needed by ordinary services, Lambda workers, or local `file:`/`jar` release fixtures. |
| `org.pipelineframework:pipelineframework-aws-durable-coordination-host` | Applications compiling with `-Apipeline.coordination.host=AWS_DURABLE` | AWS Lambda Durable coordination host runtime; includes `pipelineframework-runtime-aws` transitively. See [AWS Durable Coordination](/deploy/orchestrator-runtime/aws-durable). |

Example orchestrator module enabling AWS durable stores and Kafka await:

```xml
<dependencies>
    <dependency>
        <groupId>org.pipelineframework</groupId>
        <artifactId>pipelineframework</artifactId>
    </dependency>
    <dependency>
        <groupId>org.pipelineframework</groupId>
        <artifactId>pipelineframework-runtime-aws</artifactId>
    </dependency>
    <dependency>
        <groupId>org.pipelineframework</groupId>
        <artifactId>pipelineframework-runtime-kafka</artifactId>
    </dependency>
    <dependency>
        <groupId>io.quarkus</groupId>
        <artifactId>quarkus-messaging-kafka</artifactId>
    </dependency>
</dependencies>
```

## Migrating from monolithic runtime dependencies

Prior releases bundled gRPC (`quarkus-grpc`), the Quarkus OpenTelemetry extension (`quarkus-opentelemetry`), AWS providers, Kafka Reactive Messaging bridges, and `pipelineframework-release-resolver` directly inside `org.pipelineframework:pipelineframework`. When upgrading to a BOM containing the modular runtime:

1. **No changes required** for ordinary REST, HTTP, Function, or local/in-memory services and worker Lambdas that do not use gRPC, OpenTelemetry export (OTLP, logging, or other exporters), DynamoDB/SQS/S3 providers directly, or runtime `maven:` Release admission. Those services shrink automatically.
2. **gRPC transport (`transport: GRPC`), gRPC transition workers, or gRPC checkpoint handoff:**
   - Add `org.pipelineframework:pipelineframework-runtime-grpc` (BOM-managed) to every module that compiles with `transport: GRPC`, configures `pipeline.orchestrator.worker.grpc.endpoint` or `pipeline.orchestrator.worker.grpc.server-enabled=true`, or publishes checkpoints to a `GRPC` target. Without it, configuring `pipeline.orchestrator.worker.grpc.endpoint` fails closed with `IllegalStateException: pipeline.orchestrator.worker.grpc.endpoint requires org.pipelineframework:pipelineframework-runtime-grpc on the classpath`.
   - `DispatchDeadlineValidator.ensureNotExpired(...)` now throws the transport-neutral `org.pipelineframework.context.DispatchDeadlineExceededException` instead of `io.grpc.StatusRuntimeException`; `PipelineContextGrpcServerInterceptor` (in `pipelineframework-runtime-grpc`) translates it to gRPC `DEADLINE_EXCEEDED`, while `RestExceptionMapper` and `ProtobufHttpStatusMapper` map it directly to HTTP `504` / `Code.DEADLINE_EXCEEDED`.
   - `org.pipelineframework.telemetry.RpcMetrics` (whose overloads take `io.grpc.Status` / `Status.Code`) moved into `pipelineframework-runtime-grpc`; transport-neutral code and generated CLI runners call `org.pipelineframework.telemetry.RpcMetricsRecorder.recordServerCode(...)` directly.
3. **OpenTelemetry export:** Add `io.quarkus:quarkus-opentelemetry` (managed by `quarkus-bom`) to services that export traces, metrics, or logs via Quarkus OpenTelemetry (whether via OTLP, the logging exporter, or another exporter). Services that already declare `io.quarkus:quarkus-opentelemetry` explicitly need no changes. Without it, core `pipelineframework` binds to `io.opentelemetry:opentelemetry-api` only and warns at startup if `pipeline.telemetry.enabled=true` requests tracing or metrics without an active OpenTelemetry capability.
4. **AWS providers (`dynamo`, `sqs`, `s3`):** Add `org.pipelineframework:pipelineframework-runtime-aws` (BOM-managed) to any service configuring DynamoDB, SQS, or S3 runtime providers directly. Services that already depend on `pipelineframework-aws-durable-coordination-host` receive it transitively.
5. **Kafka await or checkpoint handoff:** Add `org.pipelineframework:pipelineframework-runtime-kafka` (BOM-managed) alongside `io.quarkus:quarkus-messaging-kafka` to any orchestrator enabling `tpf.await.kafka.reactive-messaging.enabled=true` or `tpf.checkpoint.kafka.*`.
6. **Hosted canonical `maven:` Release admission:**
   - Add `org.pipelineframework:pipelineframework-runtime-release-resolver` (BOM-managed) to any hosted/shared Coordinator that admits `maven:` Release closures at runtime. Without it, `maven:` admission fails closed with `IllegalStateException: Canonical maven: release admission requires org.pipelineframework:pipelineframework-runtime-release-resolver on the runtime classpath`.
   - Callers using `HostedReleaseAdminResource` or the 4-argument `PipelineReleaseRegistrar.validate(...)` / `validateAsync(...)` need **no Java code changes**.
   - Hosted Coordinators passing operation-scoped `ResolverProfile` and `CredentialResolver` arguments (the former 6-argument `PipelineReleaseRegistrar.validate(...)` / `validateAsync(...)` overloads) should inject `org.pipelineframework.orchestrator.release.maven.MavenPipelineReleaseRegistrar` from `pipelineframework-runtime-release-resolver` instead.

```mermaid
flowchart TD
  App["REST / Function / Lambda service"] --> Core["pipelineframework (core)"]
  GrpcApp["Service using transport: GRPC"] --> Grpc["pipelineframework-runtime-grpc"]
  Grpc --> Core
  OtelApp["Service exporting OTLP telemetry"] --> Otel["quarkus-opentelemetry"]
  OtelApp --> Core
  AwsApp["Service using dynamo / sqs / s3 providers"] --> Aws["pipelineframework-runtime-aws"]
  Aws --> Core
  KafkaApp["Orchestrator using Kafka await / checkpoint"] --> Kafka["pipelineframework-runtime-kafka"]
  Kafka --> Core
  Coord["Hosted Coordinator admitting maven: Releases"] --> RelExt["pipelineframework-runtime-release-resolver"]
  RelExt --> Core
  RelExt --> RelLib["pipelineframework-release-resolver"]
  CLI["tpf CLI"] --> RelLib
```

## Build Warning Note

When compiling role-specific outputs in a single module (for example, orchestrator-client and pipeline-server), Maven may emit a warning like "Overwriting artifact's file". This comes from the compiler plugin updating the project's output directory per execution and does not indicate class files are being overwritten.

## Dependency Flow Diagram

```mermaid
graph TD
    A[Parent POM] --> B[Common Module]
    A --> C[Step Services]
    A --> D[Orchestrator Runtime]
    B --> C
    B --> D
    C --> D
```
