# Dependency Management

Proper dependency management is crucial for maintaining clean, modular pipeline applications.

## Quarkus platform alignment

TPF targets Java 21 and Quarkus **4.0.1**. Import both the Quarkus platform BOM and the TPF product BOM in
the application parent. The TPF BOM pins the contracts, compiler, runtime, Connectors, Blocks and Expansions that
were tested together. Use the same Quarkus version for the Quarkus Maven plugin and annotation processors. Child
modules should inherit those versions.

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

TPF core persistence (`persistence-plugin`) is zero-ORM ([ADR-0100](/decisions/0100-compile-time-sql-snapshot-persistence)): production reactive services pair it with `quarkus-reactive-pg-client` (`ReactiveSqlPersistenceProvider`), while embedded H2 or portable JDBC services pair it with `quarkus-jdbc-h2` or `quarkus-jdbc-postgresql` (`JdbcSqlPersistenceProvider`). TPF reference applications test against PostgreSQL 17. Quarkus `4.0.1` aligns on **Jackson 3** (`tools.jackson.core:jackson-core` / `jackson-databind:3.1.8` with `com.fasterxml.jackson.core:jackson-annotations:2.21`), **CDI 5.0** (`jakarta.cdi:jakarta.cdi-api:5.0.0`), and **Vert.x 5** (`5.2.3`). Applications that additionally use Hibernate ORM or Hibernate Reactive (for example, through the optional `query-jpa` or `query-hibernate-reactive` Query connectors) require PostgreSQL 14 or newer and currently pick up pre-Final Hibernate candidate releases (`hibernate-core:8.0.0.CR2` and `hibernate-reactive-core:5.1.0.CR3`) from Quarkus `4.0.1`.

When targeting **OpenJDK 25** while preserving `<maven.compiler.release>21</maven.compiler.release>`
(Java 21 bytecode), you can opt into Project Leyden AOT caching without adding Maven profiles by
packaging with `-Dquarkus.package.jar.type=aot-jar`, training `app.aot` on the target OpenJDK 25
runtime (`-XX:AOTCacheOutput=app.aot` or `-Dquarkus.package.jar.aot.enabled=true -Dquarkus.package.jar.aot.type=aot -Dquarkus.package.jar.aot.phase=integration-tests`),
and booting from `target/quarkus-app` with `-XX:AOTCache=app.aot -jar quarkus-run.jar`
(or passing `-XX:AOTCache=target/quarkus-app/app.aot` when launching from the module root).
Passing `-Dquarkus.package.jar.type=aot-jar` is required in Quarkus `4.0.1` so Leyden caches
Quarkus and application classes on the system classpath rather than falling back to `fast-jar`'s
`RunnerClassLoader`, and real runtime training is required because `aot.phase=build` exits after
static init before Vert.x, gRPC, REST, TLS, and TPF runtime classes load. Do **not** set `aot-jar`
as an unconditional POM default: it is designed for AOT-cached runs and is slower than `fast-jar`
without an AOT cache. The JVM defaults to `-XX:AOTMode=auto`, falling back cleanly if runtime flags
diverge; add `-XX:AOTMode=on` when you want fail-fast cache validation. Using an AOT cache requires
the exact OS, architecture, and OpenJDK 25 runtime version used at training time; Java 21 runtimes
cannot load a JDK 25 AOT cache. See [JVM Packaging and Project Leyden AOT](/deploy/jvm-aot-packaging)
for full training recipes, class-loading verification, container parity, and operational caveats.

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
        <maven.compiler.release>21</maven.compiler.release>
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

Core `org.pipelineframework:pipelineframework` intentionally excludes AWS SDK, Kafka client, and Maven Resolver dependencies so default services and Lambda packages stay slim. Add optional runtime modules only to services that enable those providers; all of them are version-managed by `pipelineframework-bom`:

| Artifact (`org.pipelineframework`) | When to include | Notes |
| --- | --- | --- |
| `pipelineframework` | Always (for Quarkus pipeline services) | Core runtime, REST/gRPC wiring, in-memory/local providers, local `file:`/`jar` release validation, and orchestration SPIs. |
| `pipelineframework-runtime-aws` | Any service using `dynamo`, `sqs`, or `s3` runtime providers (`state-provider=dynamo`, `dispatcher-provider=sqs`, `dlq-provider=sqs`, `await-admission.store=dynamo`, SQS await or transition workers, S3/Dynamo release stores, or Dynamo shared circuit state) | Quarkus extension; also import `quarkus-amazon-services-bom` in the parent POM. Pulled transitively by `pipelineframework-aws-durable-coordination-host`. |
| `pipelineframework-runtime-kafka` | Orchestrator services enabling Kafka await (`tpf.await.kafka.reactive-messaging.enabled=true`) or Kafka checkpoint handoff (`tpf.checkpoint.kafka.*`) | Pair with `io.quarkus:quarkus-messaging-kafka` for the SmallRye Kafka connector. |
| `pipelineframework-runtime-release-resolver` | Hosted or shared Coordinators admitting canonical `maven:` Release closures at runtime via `HostedReleaseAdminResource` or `PipelineReleaseRegistrar` | Quarkus extension wrapping `pipelineframework-release-resolver` (Apache Maven Resolver + Quarkus `maven-resolver-spi` parent-first metadata). Not needed by ordinary services, Lambda workers, or local `file:`/`jar` release fixtures. |
| `pipelineframework-aws-durable-coordination-host` | Applications compiling with `-Apipeline.coordination.host=AWS_DURABLE` | AWS Lambda Durable coordination host runtime; includes `pipelineframework-runtime-aws` transitively. See [AWS Durable Coordination](/deploy/orchestrator-runtime/aws-durable). |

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

Prior releases bundled AWS providers, Kafka Reactive Messaging bridges, and `pipelineframework-release-resolver` directly inside `org.pipelineframework:pipelineframework`. When upgrading to a BOM containing the modular runtime:

1. **No changes required** for ordinary REST, gRPC, or local/in-memory services, worker Lambdas that do not use DynamoDB/SQS/S3 providers directly, or tests admitting local `file:`/`jar` Release descriptors. Those services shrink automatically.
2. **AWS providers (`dynamo`, `sqs`, `s3`):** Add `org.pipelineframework:pipelineframework-runtime-aws` (BOM-managed) to any service configuring DynamoDB, SQS, or S3 runtime providers directly. Services that already depend on `pipelineframework-aws-durable-coordination-host` receive it transitively.
3. **Kafka await or checkpoint handoff:** Add `org.pipelineframework:pipelineframework-runtime-kafka` (BOM-managed) alongside `io.quarkus:quarkus-messaging-kafka` to any orchestrator enabling `tpf.await.kafka.reactive-messaging.enabled=true` or `tpf.checkpoint.kafka.*`.
4. **Hosted canonical `maven:` Release admission:**
   - Add `org.pipelineframework:pipelineframework-runtime-release-resolver` (BOM-managed) to any hosted/shared Coordinator that admits `maven:` Release closures at runtime. Without it, `maven:` admission fails closed with `IllegalStateException: Canonical maven: release admission requires org.pipelineframework:pipelineframework-runtime-release-resolver on the runtime classpath`.
   - Callers using `HostedReleaseAdminResource` or the 4-argument `PipelineReleaseRegistrar.validate(...)` / `validateAsync(...)` need **no Java code changes**.
   - Hosted Coordinators passing operation-scoped `ResolverProfile` and `CredentialResolver` arguments (the former 6-argument `PipelineReleaseRegistrar.validate(...)` / `validateAsync(...)` overloads) should inject `org.pipelineframework.orchestrator.release.maven.MavenPipelineReleaseRegistrar` from `pipelineframework-runtime-release-resolver` instead.

```mermaid
flowchart TD
  App["Application service / Lambda worker"] --> Core["pipelineframework (core)"]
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
