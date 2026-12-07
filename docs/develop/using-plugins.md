# Using plugins

Plugins let you add cross-cutting capabilities (like persistence, metrics, or logging) without pushing that code into every business step.
You configure when the plugin should run through aspects; the framework generates the integration code and calls it at the right point.

## How plugins fit the flow

- **Steps**: your business functions.
- **Aspects**: declarations that say where and when a plugin should run, such as before or after a step; see the [aspect semantics reference](/evolve/aspects/semantics) for the formal rules.
- **Plugins**: implementation modules that do the cross-cutting work, such as persistence, cache, telemetry, or logging.

This keeps business logic focused while infrastructure concerns stay declared in configuration.

## What you configure

You decide:

- Which plugin aspects are enabled.
- Scope: `GLOBAL` or selected `STEPS`.
- Position: `BEFORE_STEP` or `AFTER_STEP`.
- Any plugin-specific parameters.

## What TPF handles for you

At build time and runtime, TPF handles:

- Adapter and client/server code generation.
- Transport-specific integration (gRPC/REST/LOCAL).
- Type-aware side-effect calls.
- Runtime injection for generated plugin code.

## Aspect naming and module mapping

Aspect names must be `lower-kebab-case` and map to the plugin module base name.
For example, aspect `persistence` maps to module `persistence-svc`.
This keeps dependency resolution deterministic.

## Side-effect transport contract

Side-effect plugins are modeled as unary services for the selected transport.
TPF generates type-indexed service contracts such as `ObservePaymentRecordSideEffectService` with shape `PaymentRecord -> PaymentRecord`.
It then inserts them at the configured aspect position.

## Build-time requirements

- A pipeline contract (`pipeline.tpl` or `pipeline.yaml`) must be discoverable so that output types can be resolved for side-effect adapters.
  The loader checks module root, `config/`, and `src/main/resources/` for `pipeline.tpl` or `pipeline.yaml`.
- For gRPC transport, protobuf/descriptor content must include the required `Observe<T>SideEffectService` definitions.

## Plugin host modules

If you want plugin-server artifacts generated in a dedicated module, add a marker class annotated with `@PipelinePlugin("name")` in that module.
That scopes plugin-server generation there and avoids leaking plugin implementation dependencies into regular service modules.

## Selecting and tuning a persistence provider

The foundational `persistence-plugin` defaults to `StatelessReactivePersistenceProvider` (backed by Hibernate Reactive 5 `Mutiny.StatelessSession`, see [ADR-0095](/decisions/0095-quarkus-data-stateless-persistence-driver) and [ADR-0099](/decisions/0099-demand-driven-intra-execution-persistence-batching)). Out of the box, streaming pipelines (`ONE_TO_MANY` and `MANY_TO_MANY`) persisting flat, self-contained snapshots get `RELAXED` / `SAFE` parallelism hints, `@PrePersist`/`@PreUpdate` entity lifecycle callback execution, and demand-driven intra-execution batch writes with zero extra configuration:

- Runtime properties (`application.properties`):

  ```properties
  persistence.duplicate-key=ignore
  # Demand-driven intra-execution batching (enabled by default for batch-capable providers)
  persistence.batch.enabled=true
  persistence.batch.max-size=64
  # Optional: override provider ordering when row write order matters (RELAXED | STRICT_ADVISED | STRICT_REQUIRED)
  # persistence.ordering=STRICT_ADVISED
  ```

- Opting in to managed JPA (`ReactivePanachePersistenceProvider`) when entities genuinely require JPA cascades, dirty-checking, `@EntityListeners`, or lazy relationships — keep both runtime and build-time configuration aligned:

  ```properties
  # application.properties
  persistence.provider.class=org.pipelineframework.plugin.persistence.provider.ReactivePanachePersistenceProvider
  ```

  ```text
  # maven-compiler-plugin
  -Apersistence.provider.class=org.pipelineframework.plugin.persistence.provider.ReactivePanachePersistenceProvider
  ```

```mermaid
flowchart LR
    BUILD["Build Time\n(Default: StatelessReactivePersistenceProvider)"] --> VAL["StatelessPersistenceEntityValidator\nRejects @OneToMany / @ManyToMany / @ElementCollection /\n@OneToOne-@ManyToOne (cascade, LAZY) / @EntityListeners / @Post*"]
    VAL --> GEN["Generated LocalClientStep + SideEffect Bean\nDelegates ParallelismHints &\nStepSideEffect.applyStream(Multi)"]
    GEN --> RUN["Runtime\npersistence.batch.enabled=true\npersistence.batch.max-size=64"]
    RUN -->|"Multi stream"| BATCH["DemandDrivenBatchOperator\nStatelessSession.insertMultiple"]
    RUN -->|"Scalar Uni"| UNARY["Single-item persistRepresentation"]
```

### What happens at compile time vs runtime

- **Compile-time validation:** By default (whenever `-Apersistence.provider.class` and aspect `providerClass` are unset or select `StatelessReactivePersistenceProvider`), the compiler inspects every targeted persistence `@Entity` on the compilation classpath and fails the build if it finds `@OneToMany`, `@ManyToMany`, `@ElementCollection`, `@EntityListeners`, `@PostPersist`, `@PostUpdate`, or `@OneToOne`/`@ManyToOne` with non-empty `cascade` or `fetch = LAZY`. `@PrePersist` and `@PreUpdate` callbacks are supported and invoked in superclass-first order. Map canonical types to flat snapshot entities for stateless persistence, or opt in to `ReactivePanachePersistenceProvider` when managed JPA graphs are required.
- **Demand-driven batching:** On intra-execution `Multi` streams, batch-capable providers (`StatelessReactivePersistenceProvider` and `VThreadPersistenceProvider`) coalesce items arriving while a database transaction is in flight up to `min(persistence.batch.max-size, downstreamDemand)`. Sparse or single-item flows commit immediately with zero timer delay, and scalar `Uni` inputs (such as durable itemised Await continuations) execute directly on the unary path. Set `persistence.batch.enabled=false` or `persistence.batch.max-size=1` to disable batching at any time.
- **Parallelism and ordering:** `StatelessReactivePersistenceProvider` and `VThreadPersistenceProvider` default to `RELAXED` ordering and `SAFE` thread safety so `pipeline.parallelism=AUTO` does not force flat snapshot writes into sequential execution. When batching is active, `DemandDrivenBatchOperator` executes one batch in flight at a time in arrival order. If you disable batching (`persistence.batch.enabled=false` or `max-size=1`) on a `RELAXED` provider and your workload depends on same-key write order, set `pipeline.parallelism=SEQUENTIAL` (`persistence.ordering=STRICT_ADVISED` keeps `AUTO` sequential while allowing `PARALLEL` to override, whereas `STRICT_REQUIRED` requires `pipeline.parallelism=SEQUENTIAL` and fails under `AUTO` or `PARALLEL`).
- **Startup configuration guardrails:** `PersistenceConfigurationGuard` validates `persistence.duplicate-key`, `persistence.batch.max-size >= 1`, `persistence.vertx-context-timeout-seconds >= 1`, `persistence.ordering`, and `persistence.provider.class` eagerly at application startup, failing fast on typos and logging startup warnings when batching runs with `duplicate-key=fail` or when batching is disabled on a `RELAXED` provider without an explicit `persistence.ordering` override under `pipeline.parallelism=AUTO` or `PARALLEL` (suppressed under `SEQUENTIAL`).

For the architectural trade-offs and Await boundary interactions, see [Persistence Plugin](/architecture/persistence) and [Persistence Configuration](/develop/configuration/all-settings#persistence-configuration).

## Example

Without a plugin:

```tpl
pipeline of ProcessedOrder: main
  process Order
    as "ProcessOrder"
```

With the persistence plugin attached after the step (`AFTER_STEP`):

```tpl
plugin persist = org.pipelineframework.plugin.persistence.PersistenceService

pipeline of ProcessedOrder: main
  process Order and persist
    as "ProcessOrder"
```

To attach a plugin at pipeline ingress (`BEFORE_STEP`), place `and <plugin>` on the `pipeline of ...` header instead (for example, `pipeline of ProcessedOrder: main and persist`).
