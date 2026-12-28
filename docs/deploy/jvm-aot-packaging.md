# JVM Packaging and Project Leyden AOT

TPF runs on Quarkus 4 with **Java 25 LTS as the recommended and default runtime** whilst keeping
published framework libraries at **Java 21 bytecode (`major version: 65`)** for Java 21 consumer
compatibility ([ADR-0106](/decisions/0106-java-21-minimum-java-25-lts-recommended)). How you
package and tune the resulting Quarkus application determines whether the JVM optimises for plain
startup (`fast-jar`), OpenJDK 25 Project Leyden AOT caching (`aot-jar`), Compact Object Headers, or
a native executable.

## Choosing a Packaging Mode

```mermaid
flowchart TD
    Q["Target runtime environment"]
    Q -->|"Plain JVM on Java 21 or 25 (no AOT cache)"| FAST["fast-jar (default)"]
    Q -->|"OpenJDK 25 JVM with Project Leyden AOT cache"| AOT["aot-jar + runtime-trained app.aot"]
    Q -->|"Sub-100 ms cold start / smallest RSS"| NAT["GraalVM / Mandrel 25+ native"]
    Q -->|"AWS Lambda JVM"| SNAP["AWS Lambda SnapStart"]
    AOT --> VER["Verify -Xlog:aot and -Xlog:class+load=info"]
```

| Mode | Quarkus property | When to use | Trade-off |
| --- | --- | --- | --- |
| **`fast-jar`** *(default)* | `quarkus.package.jar.type=fast-jar` | Default POM packaging for plain JVM runs on Java 25 LTS (recommended) or Java 21 without an AOT cache, local development, and default Jib container images | Uses Quarkus's `RunnerClassLoader` for fast uncached startup; Project Leyden cannot cache Quarkus or application classes loaded through a custom classloader. |
| **`aot-jar` + Leyden AOT** *(opt-in)* | `quarkus.package.jar.type=aot-jar` with runtime-trained `app.aot` | OpenJDK 25 deployments where fast JVM cold start (~3.8×–4.2× faster than uncached) is desired without native-image build constraints | Delegates class loading to the JDK system classloader and caches `ServiceLoader` resources. **Expected to be slower than `fast-jar` when booted without an AOT cache**; never set `aot-jar` as an unconditional POM default. |
| **Native executable** | `quarkus.native.enabled=true` | Extreme cold-start or memory budgets (requires GraalVM/Mandrel 25.0+) | Longer build times and closed-world reachability constraints; see [Dependency Management](/deploy/dependency-management). |
| **AWS Lambda SnapStart** | `quarkus.snapstart.enabled=true` | JVM-hosted AWS Lambda functions | Managed Firecracker snapshot/restore; see [AWS Lambda SnapStart](/operate/aws-lambda-snapstart). |

## Two Pitfalls That Silently Defeat Project Leyden in Quarkus 4

To realise full Project Leyden acceleration (~96%–99% shared classes, ~3.8×–4.2× faster startup),
**both** packaging and training must be configured correctly:

1. **Omitting `-Dquarkus.package.jar.type=aot-jar`:** In Quarkus `4.0.1`, enabling
   `-Dquarkus.package.jar.aot.enabled=true` alone does **not** switch `quarkus.package.jar.type`
   away from its `fast-jar` default. Because `fast-jar` loads Quarkus and application classes
   through `RunnerClassLoader`, Leyden caches only JDK/bootstrap classes (~44 MB `app.aot`) and
   startup improves by only ~1.3×–1.4×.
2. **Using build-phase static-init training (`-Dquarkus.package.jar.aot.phase=build`):** Quarkus's
   `build` phase runs the application with `-Dquarkus.appcds.generate=true`, which exits immediately
   after `STATIC_INIT`—before Vert.x, Netty, gRPC, REST, TLS Registry, OpenTelemetry, Micrometer,
   or TPF's `PipelineRunner` load. Even with `aot-jar`, `aot.phase=build` caches under 40% of
   loaded classes (~42 MB `app.aot`) and yields little or no startup benefit.

Using **`quarkus.package.jar.type=aot-jar`** together with **real runtime training**—either direct
OpenJDK 25 `-XX:AOTCacheOutput=app.aot` training or Quarkus's `integration-tests` phase—eliminates
both pitfalls, raising shared class loading to 96%–99% (`app.aot` ~84–87 MB) and cutting cold start
from ~1.8–2.1 s to ~430–550 ms on representative TPF services.

See the upstream [Quarkus AOT Guide](https://quarkus.io/guides/aot/) for full Quarkus packaging
background.

## Building and Training with Project Leyden AOT (No Maven Profiles)

TPF keeps a single canonical Maven reactor with no build-topology profiles. Opt into `aot-jar`
strictly through Maven `-D` properties on the build that produces an OpenJDK 25 deployment artefact.

### Recommended: Package `aot-jar` on Java 25 LTS (or Java 21), Train `app.aot` on OpenJDK 25

Because `PipelineStepProcessor` reports `SourceVersion.latestSupported()` and TPF POMs no longer
pass `--enable-preview`, you can package `aot-jar` directly on OpenJDK 25 LTS (targeting either
Java 25 or Java 21 bytecode via `<maven.compiler.release>`) or on Java 21, then train `app.aot` on
the target OpenJDK 25 runtime against a real startup and representative request or CLI invocation:

```bash
# 1. Package with Quarkus's aot-jar layout (preserves Java 21 or 25 release target)
./mvnw package \
  -DskipTests \
  -Dquarkus.package.jar.type=aot-jar \
  -Dmaven.repo.local="$PWD/.m2/repository"

# 2. Train app.aot on the target OpenJDK 25 runtime (exercise startup + one request, then exit cleanly)
#    If Maven ran on Java 21 above, set JAVA25_HOME (or switch PATH) to your OpenJDK 25 JDK.
cd target/quarkus-app
"${JAVA25_HOME:-${JAVA_HOME}}/bin/java" -XX:AOTCacheOutput=app.aot -jar quarkus-run.jar <representative-args>
```

For long-lived HTTP/gRPC services, wait until the readiness or API endpoint responds and stop the
training process cleanly with `SIGTERM` so OpenJDK 25 assembles `app.aot` on exit.

### Alternative: Quarkus Integration-Test Training (`aot.phase=integration-tests`)

When running Maven on OpenJDK 25 with `@QuarkusIntegrationTest` suites, Quarkus can drive runtime
training during `verify`:

```bash
./mvnw verify \
  -Dquarkus.package.jar.type=aot-jar \
  -Dquarkus.package.jar.aot.enabled=true \
  -Dquarkus.package.jar.aot.type=aot \
  -Dquarkus.package.jar.aot.phase=integration-tests \
  -DskipITs=false \
  -Dmaven.repo.local="$PWD/.m2/repository"
```

Explicitly setting `aot.type=aot` ensures Quarkus produces a Project Leyden `app.aot` cache instead
of falling back to `app-cds.jsa` when `aot.type=auto` inspects `<maven.compiler.release>21</maven.compiler.release>`.

### Booting the Trained Application

Run from `target/quarkus-app` using the **same OpenJDK 25 version** used during training:

```bash
cd target/quarkus-app
java -XX:AOTCache=app.aot -jar quarkus-run.jar
```

Or launch from the module root by passing the matching path:

```bash
java -XX:AOTCache=target/quarkus-app/app.aot -jar target/quarkus-app/quarkus-run.jar
```

The JVM defaults to `-XX:AOTMode=auto`, which falls back cleanly to normal class loading if runtime
flags diverge. Add `-XX:AOTMode=on` in verification scripts or hardened deployments when you want
fail-fast validation that the cache actually opened.

## Verifying That Quarkus and TPF Classes Load from the Cache

Checking `-Xlog:aot` alone (`Opened AOT cache app.aot.` and `Using AOT-linked classes: true`) is
**not sufficient**: that check also passes on a misconfigured `fast-jar` or a static-init-only
`aot.phase=build` archive.

Always verify both `-Xlog:aot` and `-Xlog:class+load=info`:

```bash
cd target/quarkus-app
java -XX:AOTMode=on -XX:AOTCache=app.aot \
  -Xlog:aot:file=aot.log \
  -Xlog:class+load=info:file=classload.log \
  -jar quarkus-run.jar <args>
```

Confirm in `aot.log` and `classload.log`:

1. `aot.log` reports `Opened AOT cache app.aot.` and `Using AOT-linked classes: true`.
2. More than 90% of all `class,load` lines in `classload.log` include `source: shared objects file`.
3. `io.quarkus.*` and `org.pipelineframework.*` classes load from `source: shared objects file`
   (>= 95%) rather than from JAR URLs under `lib/`.

In `pipelineframework-examples`, `scripts/verify-leyden-aot.sh` automates this check across
`stdio-object-demo` and `restaurant-approval/monolith-svc`.

## Compact Object Headers (`-XX:+UseCompactObjectHeaders`) on Java 25

Java 25 finalises Compact Object Headers (JEP 519), shrinking object headers from 96–128 bits to 64
bits (4–8 bytes per object depending on compressed class pointer configuration). Benchmark measurements on OpenJDK `25.0.4.1` (`arm64`, Quarkus `4.0.1`, Java 21 bytecode)
against representative TPF workloads confirm clean execution with zero warnings and meaningful
footprint savings when combined with Project Leyden AOT:

| Workload | Packaging & flags | Startup median | RSS median | `app.aot` size |
| --- | --- | --- | --- | --- |
| `stdio-object-demo` (one-shot CLI) | `fast-jar` (default) | `2,472 ms` wall | `208.6 MB` max RSS | — |
| `stdio-object-demo` (one-shot CLI) | `fast-jar` + `-XX:+UseCompactObjectHeaders` | `2,394 ms` wall (`-3.1%`) | `215.9 MB` max RSS | — |
| `stdio-object-demo` (one-shot CLI) | `aot-jar` + `app.aot` | `1,707 ms` wall | `186.4 MB` max RSS | `68 MB` |
| `stdio-object-demo` (one-shot CLI) | `aot-jar` + `-XX:+UseCompactObjectHeaders` + `app-coh.aot` | `1,571 ms` wall (`-8.0%` vs AOT; `268 ms` Quarkus start) | `179.0 MB` max RSS (`-14.2%` vs `fast-jar`) | `71 MB` |
| `restaurant-approval/monolith-svc` (HTTPS TLS + REST + gRPC) | `fast-jar` (default) | `1,735 ms` Quarkus start | `237.0 MB` live RSS | — |
| `restaurant-approval/monolith-svc` (HTTPS TLS + REST + gRPC) | `fast-jar` + `-XX:+UseCompactObjectHeaders` | `1,555 ms` Quarkus start (`-10.4%`) | `241.4 MB` live RSS | — |
| `restaurant-approval/monolith-svc` (HTTPS TLS + REST + gRPC) | `aot-jar` + `app.aot` | `420 ms` Quarkus start (`4.13×`) | `234.8 MB` live RSS | `88 MB` |
| `restaurant-approval/monolith-svc` (HTTPS TLS + REST + gRPC) | `aot-jar` + `-XX:+UseCompactObjectHeaders` + `app-coh.aot` | `423 ms` Quarkus start (`4.10×`) | `218.5 MB` live RSS (`-7.8%` vs `fast-jar`, `-6.9%` vs AOT) | `93 MB` |

::: warning Flag parity between AOT training and runtime boot
`-XX:+UseCompactObjectHeaders` changes archived heap object layouts and **must match identically**
between `-XX:AOTCacheOutput` training and `-XX:AOTCache` execution. Booting a cache trained without
the flag under `-XX:+UseCompactObjectHeaders -XX:AOTMode=on` fails fast with:
`The AOT cache's UseCompactObjectHeaders setting (disabled) does not equal the current UseCompactObjectHeaders setting (enabled).`
:::

Pass `-XX:+UseCompactObjectHeaders` via `JAVA_TOOL_OPTIONS` in containers or JVM launchers when
opting in, and include it in both training and runtime commands whenever pairing it with `aot-jar`.

## Containers, Jib, and Release Descriptors

- **OS, architecture, and JDK parity:** A Leyden `app.aot` cache is strictly tied to the exact OS,
  CPU architecture, OpenJDK 25 build, and layout-affecting flags (`-XX:+UseCompactObjectHeaders`)
  that produced it. Java 21 runtimes cannot load a JDK 25 AOT cache, and a cache trained on macOS
  arm64 cannot be copied into a Linux container.
- **Container / Jib builds:** Default Jib images use the digest-pinned Eclipse Temurin **Java 25 LTS**
  JRE (`eclipse-temurin:25-jre-noble`) on `fast-jar`. To produce an AOT-cached container image, pair
  `-Dquarkus.package.jar.type=aot-jar` with runtime training inside that same Linux OpenJDK 25 base
  image (either via Quarkus's `integration-tests` container AOT workflow or a multi-stage container
  build running `-XX:AOTCacheOutput=app.aot`).
- **Release descriptors (`application-archive`):** Because `aot-jar` preserves the directory-shaped
  `target/quarkus-app` layout, an `application-archive` release unit automatically includes `app.aot`
  when trained before packaging the descriptor. Treat such an archive as platform-bound to its
  training OS, CPU architecture, and OpenJDK 25 version rather than platform-neutral. See
  [Pipeline Release Descriptors](/deploy/release-descriptors#fast-jar).

## Operational Caveats

- **Profiling with JDK Flight Recorder (JFR):** Passing `-XX:StartFlightRecording` implicitly adds
  the `jdk.jfr` module, which invalidates an AOT cache trained without it when `-XX:AOTMode=on` is
  set. Train a separate profiling cache with `--add-modules=jdk.jfr` (for example `app-jfr.aot`),
  or run with the default `-XX:AOTMode=auto`.
- **Short-lived CLIs and functions on Quarkus 4:** When an application pulls in OpenTelemetry
  transitively but does not export telemetry in short-lived invocations (such as one-shot CLI tools),
  explicitly setting `quarkus.otel.sdk.disabled=true` (or `quarkus.otel.enabled=false`) avoids
  OpenTelemetry log-handler and JFR runtime-metrics initialisation overhead during boot. See
  [Observability Overview](/operate/observability/) for how TPF separates build capability, TPF
  telemetry policy, and runtime export.

## Related Docs

- [ADR-0106: Java 21 minimum library bytecode with Java 25 LTS as the recommended runtime](/decisions/0106-java-21-minimum-java-25-lts-recommended)
- [Dependency Management](/deploy/dependency-management)
- [Pipeline Parent POM Lifecycle](/deploy/pipeline-parent-pom-lifecycle)
- [Pipeline Release Descriptors](/deploy/release-descriptors)
- [AWS Lambda SnapStart](/operate/aws-lambda-snapstart)
- [Quarkus AOT Guide](https://quarkus.io/guides/aot/)
