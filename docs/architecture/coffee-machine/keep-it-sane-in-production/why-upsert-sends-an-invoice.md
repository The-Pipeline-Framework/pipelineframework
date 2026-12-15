---
title: "Why is upsert on a mutable key so much harder than append-only ignore?"
faq:
  id: "why-upsert-sends-an-invoice"
  track: "operations"
  question: "Why are version-scoped immutable IDs with duplicate-key ignore safer and faster than upsert on a shared mutable key?"
  added: "2026-12-13"
coffeeMachine:
  personas:
    - persona: "jpa-jane"
      text: "Put ON CONFLICT DO UPDATE everywhere; last write wins sounds very fair."
    - persona: "retry-rita"
      text: "Redriving yesterday's failed batch under upsert is safe if we glance at the table first."
    - persona: "jpa-jane"
      text: "MySQL ON DUPLICATE KEY UPDATE is basically PostgreSQL ON CONFLICT with a different accent."
social:
  poll:
    question: "Safe redrive on a mutable key needs…"
    options:
      - "Upsert and good vibes"
      - "One SELECT before starting"
      - "Versioned IDs plus ignore"
      - "A bigger retry counter"
    preferred: "Versioned IDs plus ignore"
fortune:
  quote: "An unconditional upsert does not reconcile history; it simply hands the pen to whoever arrived last."
related:
- "external-identity-vs-internal-facts"
- "idempotency-after-lost-response"
- "orm-trojan-horse-for-immutability"
tags:
- "operations"
- "persistence"
- "immutability"
- "idempotency"
- "redrive"
---

# Why is upsert on a mutable key so much harder than append-only ignore?

## Elevator answer

**Because `ON CONFLICT DO NOTHING` over a versioned ID never clobbers newer state and runs 28× faster on duplicate redrives. An unconditional `upsert` on a shared mutable key happily lets yesterday's retry overwrite today's truth — and charges you a hefty coordination invoice to stop it.**

<CoffeeMisconceptions />

## The real explanation

When every snapshot carries a deterministic, version-scoped primary key — say `order-42@v1` and `order-42@v2` — pairing it with `persistence.duplicate-key=ignore` turns recovery into a non-event. If a pod crashes mid-commit and a redrive replays 100,000 rows that are already stored, PostgreSQL executes `INSERT ... ON CONFLICT (<pk>) DO NOTHING` in one batch transaction with zero rollbacks and **28.33× faster** redrive throughput than rollback-driven fallback, while still surfacing secondary `UNIQUE`, `CHECK`, or `NOT NULL` errors cleanly. Nothing newer can ever be overwritten because a newer revision never shares the older key.

Switch to `persistence.duplicate-key=upsert` on a shared mutable business key (just `order-42`), and the invoice arrives in three instalments. First, unconditional primary-key `upsert` has no domain revision predicate. If revision 2 is already live and an operator redrives a failed batch containing revision 1, `upsert` cheerfully overwrites revision 2 back to revision 1. Neither a pre-redrive check alone (a concurrent writer can commit revision 2 the millisecond after your check) nor pausing concurrent writers alone (revision 2 may already be sitting in the table) closes that hole — and even with both in place, out-of-order revisions inside the replay itself (for example revision 2 replayed before revision 1) will still regress the row. To redrive safely on a shared mutable key without a revision guard, you must verify no newer revision is stored, freeze concurrent writers to affected keys for the full redrive, *and* apply replayed revisions strictly in revision order (or deduplicate to the latest revision) — or stop using a bare mutable key and scope IDs per revision or enforce a revision guard.

```mermaid
flowchart LR
    VER["Version-Scoped Immutable ID\n(order-42@v1, order-42@v2)"] -->|"ON CONFLICT (pk) DO NOTHING"| SAFE["Zero Rollbacks\n28.33x Redrive Speed\nNo Newer State Overwritten"]
    MUT["Shared Mutable Key\n(order-42)"] -->|"Unconditional UPSERT\nduring delayed redrive"| REG["Silent Regression\n(rev 1 overwrites rev 2)"]
    MUT -->|"MySQL secondary UNIQUE\nor same-batch PK duplicate"| TAX["Per-Item Fallback,\nLock Contention, & Dialect Traps"]
```

Second, `upsert` fights batching and concurrency inside the database engine. Even on PostgreSQL, two records with the same primary key inside one batch fail `ON CONFLICT DO UPDATE` (`SQLSTATE 21000`), forcing rollback and sequential per-item replay, while concurrent pods upserting overlapping key ranges invite row-lock contention and deadlocks.

Third, SQL dialects do not agree on what "duplicate key" means. PostgreSQL lets you target the primary key explicitly (`ON CONFLICT (<pk>) DO UPDATE`). MySQL’s `ON DUPLICATE KEY UPDATE` has no primary-key-only target clause — it matches *any* secondary unique index too — and error `1062` can arrive with localised message text depending on server configuration. That is why TPF’s `MySqlDialect` refuses direct batch upsert shortcuts and falls back per item after plain `INSERT`, issuing single-row update only when the conflict is positively confirmed as `PRIMARY` and failing closed on secondary unique indexes or ambiguous localised errors.

## Trade-offs

Version-scoped immutable snapshots with `ignore` store more historical rows over time and ask readers that want "latest state" to query the latest revision or maintain a read projection. In return, redrives stay rollback-free, concurrent pods never regress newer revisions, and historical evidence remains intact for audit and replay.

## When TPF is not a good fit

If your application owns an interactive CRUD table where users edit one mutable row in place and require optimistic locking (`WHERE version = ?`) on every update, model that update behind an explicit Command adapter rather than stretching snapshot persistence into an in-place state mutator.
