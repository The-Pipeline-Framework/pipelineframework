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

## Selecting a persistence provider

The foundational `persistence-plugin` defaults to `ReactivePanachePersistenceProvider`, which uses a managed Hibernate Reactive `Mutiny.Session` and preserves JPA cascade behaviour.

For high-throughput streaming pipelines (`ONE_TO_MANY` and `MANY_TO_MANY`) persisting self-contained entity snapshots without JPA cascades or first-level cache accumulation, you can opt into `StatelessReactivePersistenceProvider` (backed by Hibernate Reactive `Mutiny.StatelessSession`, see [ADR-0095](/decisions/0095-quarkus-data-stateless-persistence-driver)). Keep both runtime and build-time configuration aligned:

- Runtime property (`application.properties`):

  ```properties
  persistence.provider.class=org.pipelineframework.plugin.persistence.provider.StatelessReactivePersistenceProvider
  ```

- Build-time annotation processor option (`maven-compiler-plugin`):

  ```text
  -Apersistence.provider.class=org.pipelineframework.plugin.persistence.provider.StatelessReactivePersistenceProvider
  ```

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
