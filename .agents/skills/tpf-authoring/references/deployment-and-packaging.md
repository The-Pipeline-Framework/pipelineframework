# Deployment and packaging

Read this reference only for runtime placement, transport/platform, build topology,
generated artifacts, application bootstrap/package, local/remote constraints, or
topology tests. Verify the chosen release/runtime against current docs/source/examples.

## Put configuration at the right lifetime

Use `docs/develop/configuration/all-settings.md` as the current search map, not as a
property list to memorize. Classify the setting before choosing `.tpl`/YAML, a build option,
`application.properties`, an environment variable, or typed input:

| Lifetime/owner | Examples | Authoring rule |
| --- | --- | --- |
| portable pipeline semantics | canonical types, steps, cardinality, branching, pure inline expressions, `parallel`/`join`, Query/Command/Await intent, connector operation choice | author in `pipeline.tpl` (or `pipeline.yaml`); do not hide in runtime properties |
| build-time generation and validation | transport/platform generation inputs, Java bindings, generated REST/client paths, typed telemetry metadata, provider availability to the processor, the `pipeline.parallelism` processor option | changing it requires regeneration/rebuild; changing the processor option requires recompilation so ordering and thread-safety diagnostics are revalidated; runtime config cannot create missing code or metadata |
| runtime framework policy | `pipeline.parallelism`, concurrency, backpressure, retry, circuit admission, cache, persistence/materialization provider choice, background execution, Await adapter plumbing, health | changing runtime configuration changes execution behavior; select/tune the framework shell and do not inject it into business steps |
| deployment/provider wiring | endpoints, brokers, buckets/tables, credentials/secret references, exporters and backends | keep outside portable contracts and supply through the current runtime/deployment mechanism |
| invocation business data | customer/order/provider request facts that vary per item | carry as typed pipeline input, not connector or application configuration |

The same subject can span lifetimes. For example, an Await step declares its semantic
transport/boundary in `pipeline.tpl` / YAML while runtime properties enable and tune the concrete broker
adapter. Materialization policy declares that a value is stored out of line; runtime
configuration selects and tunes its repository. Neither changes what the authored
service means.

`pipeline.parallelism` deliberately spans the build/runtime boundary.
`PipelineSemanticAnalysisPhase` reads the processor option to issue ordering and
thread-safety diagnostics, so changing that build-time value requires recompilation.
At runtime, `PipelineConfigInitializer` loads the configured policy,
`PipelineParallelismPolicyResolver` resolves it, and `PipelineRunner` applies it to
execution; changing the runtime setting changes execution behavior without generating
a different pipeline contract.

Prefer framework/global defaults. Add a per-step or exact generated-boundary override
only for a real operational exception. Use the boundary identity emitted by generated
diagnostics; do not guess names or build an application override registry. Check the
current precedence rules in the settings page and the matching loader/renderer tests.

### Hosted App Config & Secrets

Hosted AWS Durable / RunTPF REST workers resolve version-pinned App Config and Secrets
(`TPF_AWS_DURABLE_APP_{CONFIG,SECRETS}_PARAMETER_{ARN,VERSION}`) directly into **MicroProfile
Config** (`SmallRye Config`) at startup via `AwsDurablePinnedWorkerConfigSourceFactory` in
`pipelineframework-runtime-aws` (zero Lambda Layers, fail-closed startup). Read them with
`@ConfigProperty(name = "KEY")` or `ConfigProvider.getConfig().getValue("KEY", String.class)`
— **never `System.getenv("KEY")`**, which returns `null` for Console-managed App Config and
Secrets. Normalized key names (`OPENAI_API_KEY`, `openai.api.key`, `openai.api-key`) resolve
equivalently and preserve literal `${...}` values.

For hosted single-DB CQRS (running the same Release ZIP as both a durable write worker on
`application-db.persistence_runtime` and a read-only `@ReadQuery` host on
`PIPELINE_HOST_READ_ONLY=true` / `application-db.app_query_ro` with zero DB credentials in
the frontend/BFF), see [hosted-saas-and-read-queries.md](hosted-saas-and-read-queries.md).

### Telemetry is also split by lifetime

Typed boundary information and the instrumentation available to a deployable are
compiled/generated. A runtime toggle cannot add a signal or dependency that was absent
at build/augmentation time. Runtime/deployment configuration owns enablement, sampling,
exporters, files/backends, and SLO/operational thresholds.

Keep pipeline lifecycle telemetry in generated/framework instrumentation. Add explicit
business metrics only when the application owns a genuine domain measure; do not make
every service recreate step spans, replay events, correlation, or transport metrics.
When telemetry behavior changes, inspect generated telemetry metadata, runtime telemetry
tests, and the current observability docs as well as `all-settings.md`.

## Separate the deployment questions

| Question | TPF surface |
| --- | --- |
| Where do orchestrator roles, steps, and synthetics logically run? | inline `runtime (layout = …)` or external `pipeline.runtime.yaml` |
| Which JARs or containers physically exist? | Maven/build topology |
| How do generated boundaries call each other? | `GRPC`, `REST`, or `LOCAL` transport |
| What target hosts the runtime? | platform/deployment configuration |
| How are values encoded across the call? | generated wire/envelope protocol |

Do not treat `FUNCTION`, provider names, or HTTP envelope protocols as transport values.
Placement changes generated calls; it does not change canonical meaning. Runtime layout
does not rewrite POMs, aggregate source, or choose artifact count.

## Start with one supported unit when it fits

Choose the simplest supported build/deployment shape first. A matching monolith layout
and build topology can package orchestrator, services, and plugins into one runnable
unit. Current repository examples may still use a dedicated `monolith-svc` module and
source aggregation to produce that unit; those mechanics are not authoring doctrine.

For a standalone `via rest on function` TPL application on a release with monolith defaults, use the generated `PipelineRunFunctionHandler` and the standard annotation-processor source output. The default layout places local steps and the handler in the same Lambda artifact. Use an external mapping to override the inline layout or assign named runtime modules.

Split deployables only for an actual reason: independent scaling, security/network
isolation, failure containment, provider/runtime constraints, team ownership, or a
separately operated control plane/worker. Do not begin with one module per step because
an old scaffold did so. Conversely, setting `layout: monolith` alone does not turn a
modular Maven build into one artifact.

If changing topology, align in this order:

1. preserve the typed pipeline and semantic boundary;
2. choose logical placement for regular and synthetic steps;
3. make the build topology produce the intended units;
4. choose transport/platform for real boundaries;
5. compile and test the packaged topology.

Local versus remote support differs by step kind, cardinality, generated descriptors,
platform, and runtime. Do not encode a remembered support matrix here. Compile the
actual topology and inspect the current renderer/binding tests before adding a manual
HTTP/gRPC client or changing a type to make a remote path work.

## Let the compiler and package own generated boundaries

The application supplies the canonical `pipeline.tpl` (or YAML) and types, smallest authored code, genuine
mappers/provider code, runtime config, dependencies, and a build topology. The compiler
and packaging lifecycle generate and assemble supported adapters, clients/servers,
role sources, transport contracts, descriptors, and `META-INF/pipeline/` metadata.

Inspect generated sources and diagnostics before writing glue. Relevant contract
artifacts currently include ordered step/semantic, branching, telemetry, platform, and
provider metadata; exact filenames and formats are implementation details. Handwritten
copies drift from the compiler model.

For build/bootstrap work, inspect the current smallest representative application and
the pipeline POM lifecycle. Check:

- the framework API/runtime and annotation-processor dependencies needed by that shape;
- provider dependencies on both runtime and processor classpaths when generation needs them;
- generated-source/resource roots and Quarkus bootstrap for the execution engine (Spring Boot integrates via `pipelineframework-spring-host-starter` over ADR-0092 rather than generated Spring adapters);
- application/runtime properties and connector secret/connection references;
- package output and the artifact actually started in tests/production.

Do not copy the retired app-generator's parent POM, orchestrator host, certificate,
per-step module, persistence-service, or Docker layout blindly. Current compiler output
and current examples decide what remains necessary.

## Single execution engine and foreign hosts (polyglot and Spring Boot)

Per ADR-0092 and ADR-0094, polyglot applications (Node/TypeScript, Python, PHP) and
non-Quarkus JVM frameworks (starting with Spring Boot via
`org.pipelineframework:pipelineframework-spring-host-starter`) run behind **one
canonical TPF execution engine**:

- **Local development:** Standalone native `tpf` CLI (`tpf generate`, `tpf dev`) runs
  the standard execution engine with crash-safe disk-backed stores (`fsync` + atomic
  replace, zero JDK/Maven/Docker required for polyglot workflows).
- **Production:** Quarkus + `QueueAsyncCoordinator` backed by DynamoDB stores, invoking
  stateless remote Node/TypeScript, Python, PHP 8.2+ Fiber, and Spring Boot hosts over HTTPS (TLS + SNI)
  with HMAC-SHA256 signing (`pipeline.polyglot.allow-loopback-http=false` by default;
  run PHP hosts as long-lived Fiber processes behind a co-located TLS reverse-proxy sidecar
  over loopback — or protect any cross-host proxy-to-PHP hop with TLS/mTLS — rather than
  PHP-FPM, explicitly disabling request/response buffering and raising the proxy body-size
  limit — e.g. Nginx `proxy_http_version 1.1`, `proxy_buffering off`,
  `proxy_request_buffering off`, and a workload-appropriate `client_max_body_size` or `0`
  for streaming, or equivalent Envoy/Caddy/mesh settings — so `MANY_TO_MANY` NDJSON streams
  flow unbuffered without hitting Nginx's 1 MiB default).
- **Mixed-language/framework routing:** Route steps per host via
  `pipeline.polyglot.step-uris.<step-id>` using one canonical v3 `pipeline-contract.json`
  with zero user-authored Java domain classes required on the engine classpath.
- **Crash-safe pre-send fencing:** Configure `pipeline.polyglot.dispatch-intent-store=dynamo`
  under `QueueAsyncCoordinator` so ambiguous re-dispatches fail closed with
  `REMOTE_OUTCOME_UNKNOWN` rather than silently repeating potentially applied calls.
- **Process and secret isolation:** Deploy pure foreign function hosts and Tier-2 custom
  Connector hosts as separate services with distinct HMAC secrets so business functions
  never receive provider credentials.
- **Retired Spring host-parity surface:** Do not depend on `pipelineframework-runtime-spring`,
  `-Apipeline.codegen.rendererProfile=spring`, or `--spring-grpc-unary`; all three are
  retired in favour of `pipelineframework-spring-host-starter`.

## JVM packaging, Java 25 LTS, and Project Leyden AOT

- TPF follows [ADR-0106](/decisions/0106-java-21-minimum-java-25-lts-recommended): published
  framework libraries stay on Java 21 bytecode (`major version: 65`), whilst **Java 25 LTS** is the
  recommended and default JDK/runtime for TPF applications, Jib images
  (`eclipse-temurin:25-jre-noble`), AWS Lambda templates (`java25`, with
  `JAVA_TOOL_OPTIONS=--add-opens=java.base/java.lang=ALL-UNNAMED`), and CLI/Mandrel 25 builds.
- Keep Quarkus `fast-jar` as the default POM packaging and keep default Java 25 Jib images on `fast-jar`.
  Never set `quarkus.package.jar.type=aot-jar` unconditionally in a POM: `aot-jar` delegates class
  loading to the system classloader for AOT caching and is slower than `fast-jar` when booted
  without an AOT cache.
- When building an opt-in OpenJDK 25 Project Leyden deployment (without Maven profiles), package
  with `-Dquarkus.package.jar.type=aot-jar` and train `app.aot` against a real runtime startup or
  workload (`-XX:AOTCacheOutput=app.aot` on OpenJDK 25, or
  `-Dquarkus.package.jar.aot.enabled=true -Dquarkus.package.jar.aot.type=aot -Dquarkus.package.jar.aot.phase=integration-tests`).
  Avoid relying on `aot.enabled=true` without `type=aot-jar` (leaves `fast-jar`'s
  `RunnerClassLoader`) and avoid `aot.phase=build` (exits after static init and caches <40% of
  classes).
- `-XX:+UseCompactObjectHeaders` (JEP 519) is a safe opt-in JVM flag on Java 25 LTS (~7% lower live
  RSS when combined with Leyden AOT on representative Quarkus/TPF monoliths), but the flag **must
  match identically** between AOT cache training and runtime boot.
- Verify Leyden caching with both `-Xlog:aot` and `-Xlog:class+load=info` to confirm `io.quarkus.*`
  and `org.pipelineframework.*` load from `source: shared objects file`, and preserve exact OS,
  architecture, layout-flag, and OpenJDK 25 version parity between training and runtime. See
  `docs/deploy/jvm-aot-packaging.md`.

## Validate proportionally

Unit-test authored transformations and mappers. Run a focused compilation of the real
`.tpl`/YAML build module to exercise discovery, cardinality, mappings, provider capabilities,
and generated artifacts. Add a packaged integration test for the deployment shape and
remote boundary actually used. A monolith should prove local/generated calls; a split
layout should prove its real transport and descriptors. Do not require every application
to reproduce the repository's full topology matrix.

Search order: `docs/deploy/runtime-layouts/`, `docs/develop/polyglot/`,
`docs/develop/spring-support.md`, `docs/deploy/polyglot.md`, current configuration docs,
pipeline POM lifecycle, the smallest relevant example POM/`.tpl`/runtime mapping, compiler
generation phases and metadata tests, then runtime-specific smoke/package tests.
