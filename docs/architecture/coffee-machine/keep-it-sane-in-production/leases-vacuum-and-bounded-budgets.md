---
title: "If snapshots are immutable, why do leases, VACUUM, and admission budgets still mutate?"
faq:
  id: "leases-vacuum-and-bounded-budgets"
  track: "runtime"
  question: "Why does an immutable pipeline architecture still rely on mutable leases, admission budgets, and database compaction?"
  added: "2026-12-13"
coffeeMachine:
  personas:
    - persona: "functional-fran"
      text: "If the worker lease never mutates, the crashed pod's claim remains mathematically pure forever."
    - persona: "kubernetes-kai"
      text: "An OOM-killed pod will politely release its distributed lock on the way out."
    - persona: "platform-priya"
      text: "An append-only table only runs out of disk if nobody expands the volume on Sunday."
social:
  poll:
    question: "Crashed pod holds an immutable lease…"
    options:
      - "Frame it as art"
      - "Wait for resurrection"
      - "Expire via control plane"
      - "Add more immutability"
    preferred: "Expire via control plane"
fortune:
  quote: "Business facts can stay immutable; mortal pods, finite disks, and bank rate limits cannot."
related:
- "backpressure-is-a-promise"
- "batch-writes-without-breaking-boundaries"
- "when-refusing-to-mutate-is-the-bug"
tags:
- "runtime"
- "immutability"
- "leases"
- "backpressure"
- "operations"
---

# If snapshots are immutable, why do leases, VACUUM, and admission budgets still mutate?

## Elevator answer

**Because business facts can live forever, whereas containers die, disks fill up, and partner banks lose patience at request 65. TPF keeps domain snapshots append-only while quarantining liveness and capacity mutations — leases, admission budgets, and database maintenance — where they cannot rewrite business truth.**

<CoffeeMisconceptions />

## The real explanation

"No mutation anywhere" sounds spotless on an architecture slide until a container is OOM-killed halfway through an execution, a downstream partner caps concurrent pending requests, or an append-only snapshot disk hits 95% capacity. Liveness and finite hardware make a small set of operational mutations unavoidable. The discipline is not pretending physics disappeared; it is drawing a hard boundary between mutable coordination machinery and immutable business facts.

Three operational surfaces explain why that boundary pays for itself. First, worker leases and fencing tokens govern crash recovery in distributed execution: when a worker claims work, it holds a time-bounded lease and a monotonic fence. If that container dies or freezes, another worker must expire the old lease, advance the fence, and reject late completions from the zombie worker, otherwise one crashed pod stalls the flow indefinitely.

Second, active reservation budgets protect rate-limited downstream partners across Await boundaries. Before dispatching work to an external provider, the runtime reserves a pending slot and releases it on completion or timeout, translating finite provider capacity directly into backpressure so upstream steps stop pulling instead of overwhelming the partner.

Third, compaction and retention keep finite disks alive. Even PostgreSQL's own storage is append-only at the tuple level, yet it still relies on VACUUM to freeze transaction IDs, reclaim dead tuples, and keep index scans healthy, while finite storage still requires partition retention or archival drops so append-only snapshot tables do not grow without bound.

Quarantining those mutations into dedicated operational and control-plane surfaces keeps the rest of the system sane. Operators can expire a stuck lease, tighten an admission budget, or drop an expired 90-day partition without rewriting what the business decided. See the canonical runtime and state-model documentation for the exact lease, admission, and storage mechanics.

## Trade-offs

Keeping immutable business snapshots separate from mutable control-plane machinery means operating distinct surfaces for lease expiry, admission saturation, and database autovacuum or partition schedules. In exchange, crash recovery, backpressure, and storage hygiene stay observable and tunable without corrupting historical business evidence.

## When TPF is not a good fit

If you are running an ephemeral, single-shot batch script with no crash-recovery guarantees, no external concurrency quotas, and no long-lived audit store, leases, fencing tokens, and partition retention are unnecessary weight. Run a plain process and restart it cleanly from scratch when it fails.
