---
title: "Why did TPF delete Hibernate from core persistence if JPA was not a crime?"
faq:
  id: "orm-trojan-horse-for-immutability"
  track: "bring-your-existing-app"
  question: "Why did TPF remove Hibernate and JPA from core snapshot persistence while still supporting JPA Query connectors?"
  added: "2026-12-13"
coffeeMachine:
  personas:
    - persona: "jpa-jane"
      text: "You said JPA was not a crime, and then you changed the locks on persistence-plugin."
    - persona: "framework-fred"
      text: "Just keep Hibernate on the classpath; 30 JARs is practically weightless."
    - persona: "codegen-carl"
      text: "Why generate SQL adapters when a stateful ORM can inspect annotations at runtime?"
social:
  poll:
    question: "Why evict Hibernate from core writes?"
    options:
      - "ORM fought immutable records"
      - "SQL is vintage and cool"
      - "JPA queries are now illegal"
      - "Too few XML files"
    preferred: "ORM fought immutable records"
fortune:
  quote: "An ORM in a Query adapter is diplomacy; an ORM in the snapshot writer is a Trojan horse."
related:
- "jpa-is-not-a-crime"
- "why-upsert-sends-an-invoice"
- "batch-writes-without-breaking-boundaries"
tags:
- "bring-your-existing-app"
- "persistence"
- "immutability"
- "orm"
- "sql"
---

# Why did TPF delete Hibernate from core persistence if JPA was not a crime?

## Elevator answer

**Because reading a legacy JPA schema behind a Query adapter is diplomacy; putting Hibernate inside an append-only snapshot writer is a Trojan horse. Core persistence only writes flat immutable records — keeping an ORM there meant paying 30 JARs and 66.5 MB of RSS just to fight `@Entity` mutability hooks.**

<CoffeeMisconceptions />

## The real explanation

There is no U-turn on existing JPA estates. If your application already owns JPA or Hibernate repositories over legacy tables, keep them behind Query connectors (`query-jpa` and `query-hibernate-reactive`) where read-side observations enter the pipeline explicitly. What TPF removed in ADR-0100 was Hibernate inside `persistence-plugin` — the framework’s own core write path for durable pipeline snapshots.

In that write path, an ORM behaved like a Trojan horse for mutability. Canonical TPF domain values are immutable Java `record`s with deterministic primary keys computed at construction or mapping time. Yet even after TPF restricted Hibernate to `StatelessSession` and forbade `@OneToMany`, lazy loading, cascades, and managed persistence contexts, keeping JPA in core persistence still forced applications to maintain parallel mutable `@Entity` classes with no-arg constructors, setters, `BaseEntity` inheritance, and `@PrePersist` hooks mutating `id` right before flush. Teams were paying full ORM ceremony, bytecode enhancement, and ~30 JARs for a tiny fraction of ORM functionality while actively fighting its design assumptions.

```mermaid
flowchart LR
    LEGACY[("Existing Relational\nEstate")] --> QRY["Query Connector\n(query-jpa / query-hibernate-reactive)"]
    QRY -->|"typed read facts"| CORE["Immutable Pipeline\nCanonical Java Records"]
    CORE --> ADP["Compile-Time\nSnapshotSqlAdapter"]
    ADP -->|"Vert.x Pool or JDBC\nnative batch & ON CONFLICT"| SNAP[("Snapshot Table\n(zero ORM, zero @Entity)")]
```

ADR-0100 replaced that mismatch with compile-time-generated `SnapshotSqlAdapter<T>` beans and deterministic SQL DDL (`META-INF/pipeline/sql/*.sql`). At runtime, `ReactiveSqlPersistenceProvider` executes direct batches over Vert.x Mutiny `Pool`, and `JdbcSqlPersistenceProvider` executes the same contract over a plain `DataSource` and JDBC for Virtual Threads, Spring foreign hosts, and portable JVM runtimes — with zero reflection, zero `@Entity` classes, and native PostgreSQL `INSERT ... ON CONFLICT (<pk>) DO NOTHING` that Hibernate’s `StatelessSession.insertMultiple` could not emit.

The measured payoff on a 100,000-row live PostgreSQL 17 benchmark was not subtle: **1.93× faster fresh inserts** (`6.48 s` vs `12.47 s`), **28.33× faster 100%-duplicate `ignore` redrives** (`3.86 s` vs `109.21 s`, eliminating 100,000 rolled-back transactions), **−21.2 MB** packaged distribution size (30 fewer JARs), **−66.5 MB** JVM startup RSS, and **−490 ms** faster cold start. Deleting the ORM made the architecture simpler, the footprint smaller, and the dataflow honest all at once.

## Trade-offs

Removing Hibernate from core persistence gives up runtime `hbm2ddl.auto` convenience and managed relational entity graphs inside `persistence-plugin`, moving schema changes explicitly to generated DDL with Flyway or Liquibase and custom type mappings to `ColumnCodec<T, S>`. In exchange, teams persist canonical immutable `record`s directly with compile-time contract validation, native conflict SQL, leaner JVM and native footprints, and portable JDBC execution.

## When TPF is not a good fit

If your write path genuinely relies on deep mutable ORM aggregate graphs, cascading multi-table joins, and session-level dirty checking, do not force that model into `persistence-plugin`. Keep it behind an explicit Command boundary or a custom `PersistenceProvider` where the application owns the ORM transaction deliberately.
