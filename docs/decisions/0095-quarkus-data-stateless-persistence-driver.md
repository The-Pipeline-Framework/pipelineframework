---
title: Quarkus Data stateless sessions own the default reactive persistence plugin driver
status: draft
---

# ADR-0095: Quarkus Data stateless sessions own the default reactive persistence plugin driver

## Context

TPF's foundational persistence plugin records domain step outputs across configured aspect boundaries
(typically `AFTER_STEP` side effects) without changing pipeline business semantics. On Quarkus 3.x,
the default reactive driver (`ReactivePanachePersistenceProvider` / `PersistenceService` in
`pipelineframework-runtime`) relies on a managed Hibernate Reactive `Mutiny.Session` backed by
Vert.x duplicated contexts and `VertxContextSafetyToggle`.

In high-throughput streaming pipelines (`ONE_TO_MANY` and `MANY_TO_MANY`), a managed persistence
context adds overhead that the persistence aspect rarely needs:

1. Every persisted step output is tracked in a first-level session cache for dirty-checking and
   lazy-loading proxies, even though TPF persistence side effects write immutable snapshots.
2. Managed session lifecycle rules require explicit Vert.x context hopping and safety toggles across
   reactive boundaries, creating fragile coupling to Vert.x context internals during the Vert.x 5
   upgrade.
3. Quarkus 4 introduces **Quarkus Data** (`quarkus-data-hibernate`) alongside Hibernate ORM 8,
   Jakarta Persistence 4.0, and Jakarta Data 1.1, exposing four explicit execution modes including
   injectable **Stateless Reactive** sessions (`Mutiny.StatelessSession`) with reactive
   `@Transactional` support and build-time validated Jakarta Data repositories.

At the same time, [ADR-0008](./0008-separate-state-and-replay-authorities.md) keeps aspect
persistence distinct from durable control-plane stores (Command effects, Query capture, Await state,
and execution state), and existing applications whose entities depend on JPA cascade graphs or
dirty-checking still need an explicit managed-session path.

## Decision

The Quarkus 4 foundational persistence plugin in `pipelineframework-runtime` adopts **Quarkus Data
`Mutiny.StatelessSession`** as the primary stateless reactive persistence driver, while retaining
an explicit managed Hibernate Reactive provider behind the existing provider selection contract.

```mermaid
flowchart LR
    STEP["Pipeline Step Output\n(AFTER_STEP persistence aspect)"] --> SEL{"persistence.provider.class\n(-Apersistence.provider.class)"}
    SEL -->|"Default (Quarkus 4)"| STATELESS["Quarkus Data Stateless Driver\n(Mutiny.StatelessSession)\nNo 1st-level cache or dirty-checking"]
    SEL -->|"Explicit Managed Opt-In"| MANAGED["Managed Hibernate Reactive Driver\n(Mutiny.Session)\nJPA cascade and dirty-checking"]
    STATELESS --> DB[("Relational Database\n(PostgreSQL 14+)")]
    MANAGED --> DB
```

### 1. Explicit stateless semantics for aspect persistence

- The stateless reactive driver uses `Mutiny.StatelessSession` via `quarkus-data-hibernate` to write
  domain records directly without first-level cache retention, automatic dirty-checking, or
  implicit JPA relationship cascades.
- Failure rollback, duplicate/conflict surfacing, and transaction boundaries remain explicit and
  reactive (`@Transactional` / `Mutiny.StatelessSession` transaction scope) without blocking Vert.x
  event-loop threads.
- This decision governs the foundational persistence plugin only. Durable control-plane stores
  ([ADR-0018](./0018-command-effects-use-immutable-durable-revisions.md),
  [ADR-0020](./0020-query-capture-uses-immutable-durable-observation-revisions.md),
  [ADR-0044](./0044-durable-effect-and-await-stores-are-portable-runtime-spi.md),
  [ADR-0045](./0045-query-capture-store-is-portable-runtime-spi.md),
  [ADR-0046](./0046-execution-state-store-is-portable-runtime-spi.md)) and Hibernate `find.many`
  Query providers ([ADR-0022](./0022-hibernate-find-many-provider-strategy.md)) retain their own
  separate contracts and authorities.

### 2. Dual-surface provider selection stays unchanged

- Applications continue to select the active persistence provider through both aligned surfaces:
  - runtime configuration: `persistence.provider.class`
  - build-time compiler option: `-Apersistence.provider.class=<fqcn>`
- Applications whose persisted entities rely on JPA `CascadeType`, lazy-loaded associations, or
  managed dirty-checking opt into the managed Hibernate Reactive provider explicitly rather than
  expecting stateless sessions to emulate managed cascades.

### 3. Acceptance gate before promoting from `draft` to `accepted`

- Promotion to `accepted` requires Wave 3 integration evidence in `pipelineframework-runtime`
  verifying `ONE_TO_MANY` bulk streaming inserts, transaction rollback on step failure, conflict
  handling, schema DDL stability under Hibernate ORM 8, and clean managed-provider opt-in fallback.
- Because `quarkus-bom:4.0.1` ships pre-Final Hibernate CR artefacts (`hibernate-core:8.0.0.CR2` and
  `hibernate-reactive-core:5.1.0.CR3`), production promotion also tracks upstream Hibernate ORM 8 /
  Hibernate Reactive 5.1 Final alignment in a subsequent Quarkus `4.0.x` patch release.

## Rationale

- **Natural match for immutable pipeline persistence:** Persisting step outputs in an `AFTER_STEP`
  aspect is an append/upsert-style projection, not an ORM unit-of-work graph mutation. Removing
  first-level cache retention prevents unbounded session memory growth during `ONE_TO_MANY` streams.
- **Reduced Vert.x coupling:** Eliminating managed session context-hopping simplifies the Vert.x 5
  runtime surface alongside the `ExecutionContextCarrier` consolidation.
- **Build-time contract alignment:** Quarkus Data and Jakarta Data 1.1 validate repository queries
  at build time, matching TPF's core invariant of surfacing contract failures before deployment.
- **Safe migration path:** Preserving the managed provider behind `persistence.provider.class`
  prevents silent breakage for existing JPA entity graphs that require cascades.

## Consequences

- **`pipelineframework-runtime`:** Implements the `quarkus-data-hibernate` `Mutiny.StatelessSession`
  persistence provider alongside the retained managed provider, plus integration tests covering
  high-volume streaming writes, rollback, conflict surfacing, and provider switching.
- **`pipelineframework`:** Updates [Using plugins](/develop/using-plugins) and
  [Quarkus 4.0 migration](/evolve/quarkus-4.0-migration) once Wave 3 lands and this ADR advances
  from `draft` to `accepted`.
- **Applications & reference implementations:** Applications persisting flat or self-contained
  records benefit from lower memory overhead automatically on Quarkus 4; applications relying on JPA
  cascades must configure the managed provider explicitly or make child writes explicit.
