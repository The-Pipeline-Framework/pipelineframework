# Quarkus 4.0 migration

This page tracks the coordinated cross-repository migration from Quarkus `3.39.2` to Quarkus `4.0.x`
on branch `codex/quarkus-4.0`, keeping **Java 21** as the compilation baseline across all TPF
artefacts while delivering Phase 1 high-value Quarkus 4 runtime upgrades.

## Cross-repository cutover sequence

```mermaid
flowchart TD
    W1["Wave 1: pipelineframework-contracts\n(Verified on codex/quarkus-4.0)\nJackson 3.1.8 + ADR-0042 golden tests"] --> W2["Wave 2: pipelineframework-compiler\n(Verified on codex/quarkus-4.0)\nJackson 3.1.8 codegen + zero Jackson 2"]
    W1 --> W3["Wave 3: pipelineframework-runtime\n(Companion Repo Handoff)\nQuarkus 4.0.1 + Vert.x 5 + ADR-0048 gRPC +\nADR-0095 Quarkus Data + Graceful Shutdown"]
    W2 --> W3
    W3 --> W4["Wave 4: connectors / blocks / expansions\n(Companion Repo Handoff)\nHibernate 8 ADR-0022 + Jackson 3 connectors"]
    W4 --> W5["Wave 5: pipelineframework\n(BOM + transport-completeness-tests + user docs)"]
    W5 --> W6["Wave 6: pipelineframework-examples + RIs\n(Quarkus 4.0 + TLS Registry/Dev CA +\nBounded Leyden AOT probe)"]
```

## Verified `quarkus-bom:4.0.1` dependency baseline

Resolved directly from Maven Central (`io.quarkus.platform:quarkus-bom:4.0.1`):

| Component | Coordinate | Version in `4.0.1` | Notes |
| :--- | :--- | :--- | :--- |
| Quarkus platform BOM | `io.quarkus.platform:quarkus-bom` | `4.0.1` | Java 21 minimum baseline |
| Jackson 3 core / databind | `tools.jackson.core:jackson-core`, `jackson-databind` | `3.1.8` | Replaces `com.fasterxml.jackson.core` databind/core; `Jdk8Module` built in |
| Jackson annotations | `com.fasterxml.jackson.core:jackson-annotations` | `2.21` | Retains `com.fasterxml.jackson.annotation.*` package |
| CDI 5.0 | `jakarta.cdi:jakarta.cdi-api` | `5.0.0` | Relocated from `jakarta.enterprise:jakarta.enterprise.cdi-api` |
| Vert.x 5 | `io.vertx:vertx-core` | `5.2.3` | Callbacks removed (`Future`-only); pure Vert.x gRPC stack |
| Protobuf | `com.google.protobuf:protobuf-java`, `protobuf-java-util` | `4.35.1` | Aligned in `contracts` and `compiler` |
| Quarkus Data | `io.quarkus:quarkus-data-hibernate` | `4.0.1` | Target for [ADR-0095](/decisions/0095-quarkus-data-stateless-persistence-driver) |
| Hibernate ORM / Reactive | `hibernate-core`, `hibernate-reactive-core` | `8.0.0.CR2` / `5.1.0.CR3` | Pre-Final CR artefacts in `4.0.1`; track Final release before production promotion |

## Jackson 3 behavioural flips pinned for ADR-0042

Capturing golden baseline vectors from `PipelineJson` on `pipelineframework-contracts@37a277a`
(Jackson `2.22.2`) exposed three silent Jackson 3 default shifts that must remain explicitly pinned
to protect [ADR-0042](/decisions/0042-shared-canonical-pipeline-serialization) wire and fingerprint
compatibility:

1. **`DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES`**: Jackson 3 defaults to `false` (was
   `true`). `PipelineJson` explicitly enables `FAIL_ON_UNKNOWN_PROPERTIES` so unknown contract
   fields continue to fail with `UnrecognizedPropertyException`.
2. **`MapperFeature.SORT_PROPERTIES_ALPHABETICALLY`**: Jackson 3 defaults to `true` (was `false`).
   `PipelineJson`, `PipelineJavaDomainGenerator`, `ExternalStepHostContractRenderer`, and
   `PipelineIdlSnapshotWriter` explicitly disable alphabetical sorting so emitted JSON preserves
   declaration order and retained fingerprints.
3. **`DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES`**: Jackson 3 defaults to `true` (was
   `false`). `PipelineJson`, `PipelineJavaDomainGenerator`, and `PipelineIdlSnapshotWriter`
   explicitly disable `FAIL_ON_NULL_FOR_PRIMITIVES` so historical JSON snapshots that omit newer
   primitive fields (such as `boolean repeated` in older `pipeline.idl.json` files) continue to
   deserialise cleanly with their Java primitive defaults.

## Validation record — Waves 1 and 2 (verified)

### Wave 1: `pipelineframework-contracts` (`codex/quarkus-4.0`, base `37a277a`)

- **Scope completed:**
  - Updated root `pom.xml` dependency management to `tools.jackson.core:jackson-core:3.1.8`,
    `tools.jackson.core:jackson-databind:3.1.8`, `com.fasterxml.jackson.core:jackson-annotations:2.21`,
    and `protobuf-java` / `protobuf-java-util` `4.35.1`; removed `jackson-datatype-jdk8`.
  - Migrated `PipelineJson` to immutable `JsonMapper` (`mapper()` returns the canonical immutable
    mapper; `rebuild()` provides a pre-configured `JsonMapper.Builder`), migrated
    `CanonicalFieldJsonModule` to Jackson 3 `ValueSerializer` / `ValueDeserializer` /
    `SerializationContext` / `DatabindException`, and migrated `ProviderSchemaFragment` to
    `tools.jackson.core.json.JsonFactory` with `ObjectReadContext.empty()`.
  - Extended Maven Enforcer banned-dependency rules across `api`, `semantic-model`, `runtime-api`,
    `runtime-core`, `runtime-protocol`, `runtime-spi`, `dsl`, and `representation-provider-api` plus
    `RuntimeCoreDependencyGuardTest` and `RuntimeSpiDependencyGuardTest` to forbid both
    `com.fasterxml.jackson.*` and `tools.jackson.*` leakage.
  - Added `PipelineJsonGoldenCompatibilityTest` locking exact Jackson `2.22.2` golden wire output
    and feature flags, and updated `conformance/polyglot-v0/java/PolyglotProbeConsumer.java` and
    `conformance/polyglot-policy-v1/java/PolicyConsumer.java` to Jackson 3.
- **Commands executed (Java `21.0.9`):**
  - `./mvnw -B clean install -Dgpg.skip -Dmaven.repo.local="$PWD/.m2/repository"` — **BUILD SUCCESS** across all 10 modules (including 212 DSL tests, 130 runtime-spi tests, and all `runtime-serialization` golden and contract tests).
  - `python3 conformance/polyglot-v0/run.py --skip-build` — **PASS** (`java`: 254 checks, `node`: 247, `python`: 247, 36 mutation checks).
  - `python3 conformance/polyglot-policy-v1/run.py --skip-build` — **PASS** (`java`: 55 cases, `node`: 55, `python`: 55, 42 mutation checks).
  - `javap -v` on `PipelineJson.class` confirmed bytecode `major version: 65` (Java 21).

### Wave 2: `pipelineframework-compiler` (`codex/quarkus-4.0`, base `41ea84e`)

- **Scope completed:**
  - Updated `pom.xml` to `tools.jackson.core:jackson-databind:3.1.8` and `protobuf-java:4.35.1`;
    removed `jackson-datatype-jdk8`.
  - Migrated compiler internals (`CanonicalSchemaJson`, `PipelineJavaDomainGenerator`,
    `ExternalStepHostContractRenderer`, `PipelineIdlSnapshotWriter`) and generated-code renderers
    (`AbstractFunctionHandlerRenderer`, `AwsDurableInputDecoderRenderer`,
    `CanonicalRecordTransportRenderer`, `CheckpointSubscriptionHandlerRenderer`,
    `ExternalAdapterRenderer`, `GcpOrchestratorRenderer`) to `tools.jackson.*` (keeping
    `@com.fasterxml.jackson.annotation.JsonInclude` / `@JsonProperty` in the shared annotations
    package and moving `@JsonSerialize` / `@JsonDeserialize` to `tools.jackson.databind.annotation`).
  - Replaced generated `new ObjectMapper()` calls in GCP function handlers with
    `JsonMapper.builder().build()`, and migrated `AwsDurableInputDecoderRenderer` from
    `JsonProcessingException` to `tools.jackson.core.JacksonException`.
  - Spring host-parity renderers were already retired on `origin/main` per
    [ADR-0094](/decisions/0094-non-quarkus-jvm-frameworks-use-foreign-function-host).
- **Commands executed (Java `21.0.9`, staged against Wave 1 contracts):**
  - `./mvnw -B clean verify -Dgpg.skip -Dmaven.repo.local="$PWD/.m2/repository"` — **BUILD SUCCESS**: `Tests run: 1010, Failures: 0, Errors: 0, Skipped: 4` (including runtime javac compilation of generated DTOs and mappers in `CanonicalRestPresenceMatrixTest`, `CanonicalOptionalPayloadReferenceTransportTest`, `CanonicalUnionRestRendererTest`, `CanonicalRecordTransportRendererTest`, and `CanonicalRestClientBoundaryTest`).
  - `./mvnw -B dependency:tree -Dmaven.repo.local="$PWD/.m2/repository"` — confirmed **zero** Jackson 2 `jackson-core` or `jackson-databind` artefacts on the compile or test classpath (`jackson-annotations:2.21` + `tools.jackson.core:jackson-databind:3.1.8` / `jackson-core:3.1.8` only).
  - `javap -v` on `CanonicalSchemaJson.class` confirmed bytecode `major version: 65` (Java 21).

## Companion-repository handoff specification (Waves 3–6, pending)

The remaining waves span standalone repositories outside the current active workspace and must use
the same coordinated branch name (`codex/quarkus-4.0`) for cross-repository compatibility intake:

1. **Wave 3 — `pipelineframework-runtime` (Phase 0 + Slices 1A & 1B):**
   - Bump `quarkus-bom` and `quarkus-amazon-services-bom` to `4.0.1` and CDI API to
     `jakarta.cdi:jakarta.cdi-api:5.0.0`.
   - Migrate runtime and deployment Jackson usages (including `CheckpointSubscriptionHandler`,
     codecs, and `JsonMapperBuilderCustomizer`) to `tools.jackson.*`.
   - Consolidate Vert.x context holders (`PipelineContextHolder`, `PipelineCacheStatusHolder`,
     `TransportDispatchMetadataHolder`, `AwaitExecutionContextHolder`) behind one Quarkus
     `ExecutionContextCarrier` built on Vert.x 5 `ContextLocal`, removing legacy callback usage.
   - Verify [ADR-0048](/decisions/0048-quarkus-hosts-generated-grpc-adapters) generated gRPC/Mutiny
     adapters on Quarkus 4's native Vert.x gRPC stack (removing any legacy Netty `grpc-java` hooks).
   - **Slice 1A ([ADR-0095](/decisions/0095-quarkus-data-stateless-persistence-driver)):** Implement
     the `quarkus-data-hibernate` `Mutiny.StatelessSession` persistence provider alongside the
     retained managed provider, validate Hibernate ORM 8 schema DDL equivalence, and verify
     `persistence.provider.class` / `-Apersistence.provider.class` selection.
   - **Slice 1B (Graceful Shutdown):** Integrate `PipelineExecutionService`,
     `QueueAsyncCoordinator`, transition-worker pollers, `tpf.step.inflight`, and Kafka
     Await/Checkpoint channels with `quarkus.shutdown.delay-enabled` and `quarkus.shutdown.timeout`
     so rolling deployments drain active work cleanly before DB, gRPC, or broker teardown.
   - Pin `quarkus.otel.traces.sampler=always_on` in tracing conformance tests so Quarkus 4's new
     10% default sampling rate does not mask missing spans.
2. **Wave 4 — `pipelineframework-connectors`, `pipelineframework-blocks`, `pipelineframework-expansions`:**
   - Recompile against Waves 1–3 on Quarkus `4.0.1` + Jackson `3.1.8`.
   - Run Hibernate ORM 8 validation on `jpa.query` and `hibernate.reactive.query` `find.many`
     providers ([ADR-0022](/decisions/0022-hibernate-find-many-provider-strategy)).
   - Audit `io.modelcontextprotocol.sdk:mcp-json-jackson2` isolation in the MCP connector/importer.
3. **Wave 5 — `pipelineframework` BOM, completeness gate, and user-facing docs:**
   - Update `framework/bom/pom.xml`, `framework/transport-completeness-tests`, and user-facing pages
     ([Dependency Management](/deploy/dependency-management),
     [Tracing](/operate/observability/tracing),
     [Health Checks](/operate/observability/health-checks),
     [Using plugins](/develop/using-plugins)) once Waves 3–4 are green, and promote ADR-0095 from
     `draft` to `accepted`.
4. **Wave 6 — `pipelineframework-examples` and reference implementations (Slices 1C & 1D):**
   - Bump examples and RIs to the verified Quarkus `4.0.x` product BOM and pin
     `quarkus.otel.traces.sampler=always_on` for trace-observing demos/LGTM.
   - **Slice 1C (TLS Registry & Dev CA):** Migrate `restaurant-approval` (and downstream RIs) from
     `quarkus.http.ssl.certificate.*` to `quarkus.http.tls-configuration-name` + `quarkus.tls.*`
     with automatic dev/test certs for single-service monolith runs and Quarkus Dev CA for
     multi-service HA E2E.
   - **Slice 1D (Bounded Project Leyden AOT Probe):** Run property-driven
     `-Dquarkus.package.jar.aot.enabled=true` (`aot-jar` + `-XX:AOTMode=on -XX:AOTCache=app.aot`)
     on JDK 24/25 for `stdio-object-demo` (CLI) and `restaurant-approval/monolith-svc` while keeping
     Java 21 bytecode compilation unchanged.

## Verification obligations status

| ID | Scope | Status | Evidence / Next Action |
| :--- | :--- | :--- | :--- |
| **VO-01** | ADR-0042 Jackson 3 golden wire compatibility | **Verified** | `PipelineJsonGoldenCompatibilityTest`, `PayloadBoundaryContractJsonTest`, `CanonicalFieldJsonTest`, `polyglot-v0` (36 mutations), `polyglot-policy-v1` (42 mutations) |
| **VO-02** | Neutral contract modules ban Jackson 2 and Jackson 3 | **Verified** | Maven Enforcer + `RuntimeCoreDependencyGuardTest` + `RuntimeSpiDependencyGuardTest` across all 10 `contracts` modules |
| **VO-03** | Compiler codegen compiles cleanly with zero Jackson 2 databind/core | **Verified** | `pipelineframework-compiler`: 1,010 tests green + `dependency:tree` confirms zero Jackson 2 `core`/`databind` + bytecode `major version: 65` |
| **VO-04** | Vert.x 5 `ExecutionContextCarrier` & ADR-0048 Vert.x gRPC | **Pending Wave 3** | Execute in `pipelineframework-runtime` |
| **VO-05** | Hibernate ORM 8 DDL diff & ADR-0022 `find.many` streaming | **Pending Waves 3–4** | Execute in `pipelineframework-runtime` & `pipelineframework-connectors` |
| **VO-06** | Slice 1A Quarkus Data `Mutiny.StatelessSession` persistence plugin | **Pending Wave 3** | Draft ADR-0095 authored; execute & verify in `pipelineframework-runtime` |
| **VO-07** | Slice 1B Graceful Shutdown drain under in-flight SIGTERM | **Pending Wave 3** | Execute in `pipelineframework-runtime` |
| **VO-08** | OTel 10% default sampling override & intact span-link topology | **Pending Waves 3 & 6** | Execute in `pipelineframework-runtime` & `pipelineframework-examples` |
| **VO-09** | Slice 1C TLS Registry + Dev CA single-service & HA E2E | **Pending Wave 6** | Execute in `pipelineframework-examples` & RIs |
| **VO-10** | Slice 1D Bounded JDK 24/25 Leyden `aot-jar` probe (`-XX:AOTMode=on`) | **Pending Wave 6** | Execute in `pipelineframework-examples` once Wave 3–5 runtime BOM lands |
