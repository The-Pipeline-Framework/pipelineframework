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

**Because business facts can live forever, whereas containers die, disks fill up, and partner banks lose patience at request 65. TPF keeps domain snapshots append-only while quarantining liveness and capacity mutations — leases, admission budgets, and `VACUUM` — where they cannot rewrite business truth.**

<CoffeeMisconceptions />

## The real explanation

"No mutation anywhere" sounds spotless on an architecture slide until a Kubernetes pod is OOM-killed halfway through an execution, a downstream partner caps you at 50 concurrent pending requests, or an append-only snapshot disk hits 95% capacity. Liveness and finite hardware make a small set of operational mutations unavoidable. The discipline is not pretending physics disappeared; it is drawing a hard boundary between mutable coordination machinery and immutable business facts.

Three operational surfaces explain why that boundary pays for itself:

- **Worker leases and fencing tokens (`QUEUE_ASYNC`):** When a distributed worker claims an `ExecutionRecord` or continuation, it acquires a time-bounded `QueueAsyncExecutionLease` and a monotonic generation fence. If that pod dies or freezes in a long pause, another worker *must* expire the old lease, advance the fencing token, and reject late completions from the zombie pod — otherwise one crashed container stalls the flow indefinitely.
- **Active reservation budgets (`AwaitAdmissionCoordinator`):** Before dispatching work across an `await:` boundary to a rate-limited external provider, `AwaitAdmissionCoordinator` tracks a live pending-slot budget. Reservations are acquired on admission and released on completion or timeout, translating finite provider capacity directly into Reactive Streams backpressure so upstream steps stop pulling instead of overwhelming the partner.
- **Compaction and retention (`VACUUM` and partitioning):** Even PostgreSQL’s own MVCC storage is append-only at the tuple level, yet it still relies on `VACUUM` to freeze transaction IDs, clean dead tuples, and maintain visibility maps for index-only scans — and finite disks still require partition retention or archival drops so append-only snapshot tables do not grow without bound.

```mermaid
flowchart LR
    subgraph FACTS["Immutable Business Surfaces"]
        SNAP["Business Snapshots\n(append-only records)"]
        OBS["Captured Query & Await Facts\n(durable replay evidence)"]
    end
    subgraph CTRL["Isolated Mutable Control Surfaces"]
        LEASE["QUEUE_ASYNC Leases\n& Fencing Tokens\n(liveness after pod crash)"]
        BUDGET["AwaitAdmissionCoordinator\nPending Slot Budget\n(provider backpressure)"]
        STOR["PostgreSQL VACUUM\n& Partition Retention\n(finite disk & XID health)"]
    end
    LEASE -->|"governs who executes"| SNAP
    BUDGET -->|"bounds dispatch into"| OBS
    STOR -->|"reclaims storage for"| SNAP
```

Quarantining those mutations into dedicated runtime and operational surfaces keeps the rest of the system sane. Operators can expire a stuck lease, tighten an admission budget, or drop an expired 90-day partition without rewriting what the business decided — and even inside new control-plane stores, TPF prefers conditional writes and append-only event records over casual in-place updates. Mutation is allowed only where liveness or finite capacity genuinely requires it, never smuggled back into business records.

## Trade-offs

Keeping immutable business snapshots separate from mutable control-plane machinery means operating distinct surfaces — lease expiry, admission saturation, and database autovacuum or partition schedules. In exchange, crash recovery, backpressure, and storage hygiene stay observable and tunable without corrupting historical business evidence.

## When TPF is not a good fit

If you are running an ephemeral, single-shot batch script with no crash-recovery guarantees, no external concurrency quotas, and no long-lived audit store, leases, fencing tokens, and partition retention are unnecessary weight. Run a plain process and restart it cleanly from scratch when it fails.
