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

**Because reading a legacy JPA schema behind a Query adapter is diplomacy; putting Hibernate inside TPF's core snapshot writer is a Trojan horse. Core persistence writes flat immutable snapshot values — append-only when duplicate-key ignore is used, or updating an existing row when duplicate-key upsert is configured — and keeping an ORM in that path meant paying 30 JARs and 66.5 MB of RSS just to fight entity mutability hooks.**

<CoffeeMisconceptions />

## The real explanation

There is no U-turn on existing JPA estates. If your application already owns JPA or Hibernate repositories over legacy tables, keep them behind Query connectors where read-side observations enter the pipeline explicitly. What TPF removed in ADR-0100 was Hibernate inside the framework's own core persistence write path.

In that write path, an ORM behaved like a Trojan horse for mutability. Canonical TPF domain values are immutable snapshot records with deterministic keys computed up front. Yet even after restricting Hibernate to stateless sessions and forbidding managed entity graphs, keeping JPA in core persistence still forced applications to maintain parallel mutable entity classes with no-arg constructors, setters, and pre-save hooks mutating identifiers right before flush. Teams were paying full ORM ceremony, bytecode enhancement, and roughly 30 extra JARs while fighting the ORM's own design assumptions.

ADR-0100 replaced that mismatch with compile-time SQL snapshot adapters and generated schema scripts, backed directly by either a reactive SQL connection pool or plain JDBC for virtual threads and portable JVM hosts. With the ORM gone, applications persist immutable snapshot values directly with compile-time validation and dialect-native duplicate handling, while keeping row-write semantics governed explicitly by the configured duplicate-key policy rather than session dirty checking. See the canonical persistence documentation for the exact adapter contracts, dialects, and configuration keys.

The measured payoff on a 100,000-row live PostgreSQL 17 benchmark was not subtle: 1.93× faster fresh inserts (6.48 s vs 12.47 s), 28.33× faster 100%-duplicate ignore redrives (3.86 s vs 109.21 s, eliminating 100,000 rolled-back transactions), −21.2 MB packaged distribution size (30 fewer JARs), −66.5 MB JVM startup RSS, and −490 ms faster cold start. Deleting the ORM made the architecture simpler, the footprint smaller, and the dataflow honest all at once.

## Trade-offs

Removing Hibernate from core persistence gives up runtime automatic schema mutation and managed relational graphs inside core snapshot writes, moving schema evolution to explicit migration tooling and custom value mappings to explicit codecs. In exchange, teams persist immutable snapshot values directly with compile-time validation, leaner JVM and native footprints, and portable database drivers.

## When TPF is not a good fit

If your write path genuinely relies on deep mutable ORM aggregate graphs, cascading multi-table joins, and session-level dirty checking, do not force that model into core snapshot persistence. Keep it behind an explicit Command boundary or a custom persistence provider where the application owns the ORM transaction deliberately.
