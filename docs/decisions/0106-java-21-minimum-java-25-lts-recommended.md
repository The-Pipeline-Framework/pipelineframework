---
title: Java 21 minimum library bytecode with Java 25 LTS as the recommended runtime
status: accepted
---

# ADR-0106: Java 21 minimum library bytecode with Java 25 LTS as the recommended runtime

## Context

The Pipeline Framework (TPF) targets Quarkus 4 (`4.0.1`), which maintains **Java 21 as its minimum baseline** whilst adopting **Java 25 LTS as its recommended runtime** (and requiring GraalVM/Mandrel **25.0+** for native builds). OpenJDK 25 LTS delivers finalised language features from Java 22–25 (unnamed variables and patterns, stream gatherers, flexible constructor bodies, and module imports), Project Leyden AOT caching (JEP 483 / 514 / 515), and Compact Object Headers (JEP 519).

An unverified assumption of JDK 25 readiness across TPF repositories previously hid concrete build and runtime friction:

1. **Obsolete `<enablePreview>true</enablePreview>` configuration** across `compiler`, `runtime`, `connectors`, `blocks`, `examples`, `reference-implementations`, and `csv-kafka-payments` caused `javac` on JDK 25 to fail immediately with `invalid source release 21 with --enable-preview (preview language features are only supported for release 25)` even though no TPF module used Java 21 preview APIs.
2. **Annotation-processor and toolchain gaps:** `PipelineStepProcessor` hardcoded `@SupportedSourceVersion(SourceVersion.RELEASE_21)`, emitting a compiler warning under `-source 25`; Lombok `1.18.36` crashed JDK 25 `javac` on `TypeTag::UNKNOWN`; and JaCoCo `0.8.12`/`0.8.13` predated Java 25 classfile support.
3. **Bytecode boundary drift in `pipelineframework-cli`:** setting `<maven.compiler.release>25</maven.compiler.release>` at the CLI parent POM emitted Java 25 bytecode (`major version: 69`) for shared deployment libraries (`tpf-deployment-api`, `tpf-deployment-core`, `tpf-deployment-target-local`, `tpf-deployment-target-remote`) that only require Java 21 APIs.
4. **Application defaults and verification matrices** remained pinned to Eclipse Temurin 21 JRE container images, `java21` AWS Lambda defaults, and single-JDK CI checks.

At the same time, raising the minimum bytecode version of published TPF framework libraries to Java 25 would prematurely break Java 21 consumers who adopt Quarkus 4 and TPF incrementally.

## Decision

TPF adopts a dual-posture Java support policy mirroring Quarkus 4: **Java 21 minimum bytecode for published framework libraries, and Java 25 LTS as the recommended and default JDK/runtime for TPF applications, container images, function deployments, and the `tpf` CLI.**

```mermaid
flowchart LR
    subgraph LIB["Published Framework Libraries (Java 21 bytecode, major 65)"]
        C["pipelineframework-contracts"]
        COMP["pipelineframework-compiler\n(SourceVersion.latestSupported())"]
        RT["pipelineframework-runtime"]
        CONN["pipelineframework-connectors"]
        BLK["pipelineframework-blocks"]
        CLILIB["tpf-deployment-{api,core,target-*}"]
    end

    subgraph APP["Recommended Java 25 LTS Runtime & Tooling"]
        APPS["TPF Applications & Examples\n(Java 21 or 25 source; fast-jar default)"]
        JIB["Jib JVM Base Image\neclipse-temurin:25-jre-noble"]
        LAMBDA["AWS Lambda Templates\nDefault: java25 (Allowed: java21, java25)"]
        CLI["tpf-cli / Mandrel 25 Native\n(Java 25 bytecode, major 69)"]
    end

    LIB --> APPS
    LIB --> CLI
    APPS --> JIB
    APPS --> LAMBDA
    APPS -. "Opt-in" .-> LEYDEN["OpenJDK 25 Leyden aot-jar +\n-XX:+UseCompactObjectHeaders"]
```

### 1. Library bytecode boundary (Java 21 minimum)

- Every published framework library — `pipelineframework-contracts`, `pipelineframework-compiler`, `pipelineframework-runtime`, `pipelineframework-connectors`, `pipelineframework-blocks`, and the shared CLI deployment libraries (`tpf-deployment-api`, `tpf-deployment-core`, `tpf-deployment-target-local`, `tpf-deployment-target-remote`) — compiles with `<maven.compiler.release>21</maven.compiler.release>` and **no** `--enable-preview`, producing standard Java 21 bytecode (`major version: 65`, `minor version: 0`).
- Only the standalone `tpf-cli` executable module (which uses JDK 25 `HttpResponse.BodyHandlers.limiting` and ships as a Java 25 container and Mandrel 25 native distribution) targets `<maven.compiler.release>25</maven.compiler.release>` (`major version: 69`).

### 2. Recommended Java 25 LTS runtime and application defaults

- **Compiler readiness (`pipelineframework-compiler`):** `PipelineStepProcessor` reports `SourceVersion.latestSupported()` (at least `RELEASE_21`), eliminating `-source 25` annotation-processor warnings. Lombok is upgraded to `1.18.48` and JaCoCo to `0.8.14` across participating repositories, and stale `<enablePreview>true</enablePreview>` / `--enable-preview` flags are removed. Compiler tests verify `pipeline.tpl` projection, code generation, and zero compiler warnings for user code using finalised Java 22–25 language features (unnamed variables and patterns, stream gatherers, flexible constructor bodies, and module imports).
- **Container / Jib defaults:** Application and example parent POMs pin the multi-architecture `docker.io/library/eclipse-temurin:25-jre-noble` digest (`linux/amd64`, `linux/arm64/v8`) whilst preserving non-root UID `185` and `JAVA_TOOL_OPTIONS`.
- **AWS Lambda / `FUNCTION` defaults:** Parameterised AWS Durable deployment templates (`aws-durable-pinned-worker.yaml`, `aws-durable-shared-rest.yaml`) default to `java25` whilst retaining `AllowedValues: [java21, java25]`. Existing published profile contract identifiers (`aws-durable-java21-*`) remain unchanged so released deployment contracts are not broken.
- **Packaging and performance ergonomics:** Quarkus `fast-jar` remains the unconditional default POM packaging. OpenJDK 25 Project Leyden AOT (`-Dquarkus.package.jar.type=aot-jar` + runtime-trained `app.aot`) and `-XX:+UseCompactObjectHeaders` (JEP 519) remain opt-in runtime optimisations. When combining both, `-XX:+UseCompactObjectHeaders` must match identically between AOT cache training and runtime boot.

### 3. Runtime context propagation and `ScopedValue` / Multi-Release JAR decision

- An audit of all `ThreadLocal` usage across `contracts`, `runtime`, `connectors`, `compiler`, and `cli` confirmed that Quarkus execution-scoped context holders already delegate through `RuntimeAdapters` to Vert.x 5 `ContextLocal` (`RuntimeAdapterBootstrap.VertxContextLocalProvider`), with a cleaned `ThreadLocal` fallback only when no Vert.x context is active.
- The one remaining raw `ThreadLocal` execution-scope holder (`TransitionDispatchScopeHolder`) is migrated to `RuntimeAdapters` (and `QuarkusExecutionContextCarrier` removes empty fallback maps on clear/read), leaving `StreamStepConfigHolder` as the sole synchronous `try`/`finally` `ThreadLocal` scoped strictly to `Multi` assembly.
- **Bounded decision:** TPF does **not** introduce a Multi-Release JAR for `java.lang.ScopedValue` in this increment. Vert.x 5 `ContextLocal` plus explicit context capture/restoration in `BlockingExecutionSupport` (unpooled virtual threads) already prevents virtual-thread leaks on Java 21 bytecode without MR-JAR build, Jandex, or Quarkus augmentation complexity. `ScopedValue` will be revisited only if TPF later raises its minimum library bytecode to Java 25 or if a non-Vert.x structured-concurrency carrier exhibits measurable allocation overhead.

### 4. Upstream JDK 25 JVM flags transparently documented

Audit runs across `compiler`, `runtime`, `connectors`, `blocks`, `cli`, and packaged Quarkus 4 applications on OpenJDK `25.0.4.1` observed **zero** TPF-owned `sun.misc.Unsafe` or restricted native-access warnings. Three upstream flags/warnings are documented transparently:

| Source | Flag or diagnostic | Owner / handling |
| --- | --- | --- |
| AWS Lambda `java25` runtime | `JAVA_TOOL_OPTIONS=--add-opens=java.base/java.lang=ALL-UNNAMED` | Set automatically by TPF AWS Durable CloudFormation templates when `IsJava25` is true. |
| Quarkus 4 augmentation / test JVM (`io.quarkus.deployment.jvm`) | `Could not get access to jdk.internal.module API ... --add-opens=java.base/java.lang.invoke=ALL-UNNAMED` | Upstream Quarkus 4 build/test-time warning; does not affect packaged runtime execution. |
| Maven `3.9.x` bundled Guice (`HiddenClassDefiner`) | `WARNING: sun.misc.Unsafe::staticFieldBase` | Upstream Maven build tool warning; absent at application runtime. |

### 5. Dual-JDK CI and cross-repository verification

- Library repositories (`contracts`, `compiler`, `runtime`, `connectors`, `blocks`) run owner CI matrices on both **OpenJDK 21 and OpenJDK 25** whilst asserting Java 21 bytecode (`major version: 65`).
- `pipelineframework-cli` runs full verification (including container tests and Mandrel 25 native builds) on **OpenJDK 25**, asserts bytecode major versions (`65` for `tpf-deployment-*`, `69` for `tpf-cli`), and runs a dedicated OpenJDK 21 test job over the four shared deployment libraries.
- Cross-repository system tests execute application suites (`examples`, `references`, `csvPayments`, `ragTurnkey`) on **OpenJDK 25** (`suiteJavaVersion: 25` in `system-tests/components.yml`), whilst `system-test-plumbing.yml` verifies dual-JDK (`21` and `25`) BOM resolution via `test-bom-consumer.py` and the owner CI matrices plus `javap` bytecode checks prove real library bytecode (`major version: 65`) loads and passes tests on **OpenJDK 21**.

## Rationale

Separating **library bytecode compatibility** (Java 21) from **recommended application runtime** (Java 25 LTS) gives Java 25 adopters immediate access to modern Java syntax, Project Leyden AOT caching, Compact Object Headers, and Mandrel 25 native builds without stranding Java 21 enterprise consumers. Removing obsolete preview flags, upgrading Lombok and JaCoCo, fixing `PipelineStepProcessor.getSupportedSourceVersion()`, and moving `TransitionDispatchScopeHolder` onto Vert.x 5 `ContextLocal` resolve real, empirically reproduced JDK 25 defects with minimal blast radius and zero speculative MR-JAR complexity.

## Consequences

- **Positive:**
  - Applications can compile and run cleanly on OpenJDK 25 LTS with finalised Java 22–25 language features and zero TPF compiler warnings, whilst Java 21 library consumers remain fully supported.
  - Default Jib container images, AWS Lambda deployments, and cross-repository application suites align on Java 25 LTS and Quarkus 4's support posture.
  - Shared `tpf-deployment-*` libraries are usable directly from Java 21 host tooling and Maven plugins without `UnsupportedClassVersionError`.
- **Trade-offs & deferred follow-ups:**
  - Dual-JDK CI matrices add modest runner time on library repositories in exchange for continuous proof of both halves of the contract.
  - Raising published library bytecode to Java 25 and adopting `ScopedValue` directly remain explicitly deferred until Java 21 consumer support is retired in a future major release.
  - Legacy standalone `aws-durable-queue-async.yaml` retains its existing CloudFormation parameter schema until its next scheduled contract revision; active `aws-durable-pinned-worker.yaml` and `aws-durable-shared-rest.yaml` default to `java25` immediately.
