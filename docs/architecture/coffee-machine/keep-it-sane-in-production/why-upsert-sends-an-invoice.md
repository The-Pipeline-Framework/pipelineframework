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
      text: "Put upsert everywhere; last write wins sounds very fair."
    - persona: "retry-rita"
      text: "Redriving yesterday's failed batch under upsert is safe if we glance at the table first."
    - persona: "jpa-jane"
      text: "MySQL upsert is basically PostgreSQL upsert with a different accent."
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

**Because duplicate-key `ignore` over a versioned ID never clobbers newer state and runs about 2.6× faster than `upsert` on a 100% duplicate redrive in the same Vert.x path. An unconditional `upsert` on a shared mutable key happily lets yesterday's retry overwrite today's truth — and charges you a hefty coordination invoice to stop it.**

<CoffeeMisconceptions />

## The real explanation

When every snapshot carries a deterministic, version-scoped primary key — say `order-42@v1` and `order-42@v2` — pairing it with the duplicate-key `ignore` policy turns recovery into a non-event. If a pod crashes mid-commit and a redrive replays rows that are already stored, PostgreSQL skips primary-key conflicts directly inside a single batch transaction with zero rollbacks — avoiding rollback-driven fallback and running about 2.6× faster than `upsert` on a full duplicate redrive in the same reactive path — while still surfacing secondary uniqueness and data-integrity errors cleanly. Nothing newer can ever be overwritten because a newer revision never shares the older key.

Switch to duplicate-key `upsert` on a shared mutable business key (just `order-42`), and the invoice arrives in three instalments. First, unconditional primary-key `upsert` has no domain revision predicate. If revision 2 is already live and an operator redrives a failed batch containing revision 1, `upsert` cheerfully overwrites revision 2 back to revision 1. Neither a pre-redrive check alone (a concurrent writer can commit revision 2 the millisecond after your check) nor pausing concurrent writers alone (revision 2 may already be sitting in the table) closes that hole — and even with both in place, out-of-order revisions inside the replay itself (for example revision 2 replayed before revision 1) will still regress the row. To redrive safely on a shared mutable key without a revision guard, you must verify no newer revision is stored, freeze concurrent writers to affected keys for the full redrive, *and* apply replayed revisions strictly in revision order (or deduplicate to the latest revision) — or stop using a bare mutable key and scope IDs per revision or enforce a revision guard.

Second, `upsert` fights batching and concurrency inside the database engine. Even on PostgreSQL, two records targeting the same primary key inside one batch cannot be updated in a single batch statement, forcing a rollback and sequential per-item replay, while concurrent pods upserting overlapping key ranges invite row-lock contention and deadlocks.

Third, relational databases do not agree on what "duplicate key" means. PostgreSQL lets a write target the primary key explicitly, whereas MySQL's native upsert matches any secondary unique index as well and can report duplicate errors with localised server text. Because of that, TPF avoids direct batch upsert shortcuts on MySQL and falls back item by item, issuing a single-row update only when a primary-key conflict is positively identified — failing closed on secondary unique indexes or ambiguous errors, though without guaranteeing safety if a concurrent delete occurs between the failed insert and the follow-up update. The canonical persistence documentation covers the exact dialect mechanics and SQL details.

## Trade-offs

Version-scoped immutable snapshots with `ignore` store more historical rows over time and ask readers that want "latest state" to query the latest revision or maintain a read projection. In return, redrives stay rollback-free, concurrent pods never regress newer revisions, and historical evidence remains intact for audit and replay.

## When TPF is not a good fit

If your application owns an interactive CRUD table where users edit one mutable row in place and require version-checked optimistic locking on every update, model that update behind an explicit Command adapter rather than stretching snapshot persistence into an in-place state mutator.
