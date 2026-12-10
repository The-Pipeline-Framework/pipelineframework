---
title: "Why not just batch every database write across the whole service?"
faq:
  id: "batch-writes-without-breaking-boundaries"
  track: "runtime"
  question: "Why does TPF batch persistence writes within a single execution rather than pooling writes across the whole service?"
  added: "2026-12-03"
coffeeMachine:
  personas:
    - persona: "jpa-jane"
      text: "Just put a 500-row buffer in front of Postgres and flush it every second."
    - persona: "async-andy"
      text: "Drop a fixed-size buffer into the reactive stream; backpressure will look after itself."
    - persona: "retry-rita"
      text: "If one row hits a duplicate key, retry the whole chunk until the database gives in."
social:
  poll:
    question: "Where does persistence batching belong in a durable pipeline?"
    options:
      - "Global shared buffer"
      - "Fixed 500-row timer"
      - "Intra-execution demand batch"
      - "One tx per row forever"
    preferred: "Intra-execution demand batch"
fortune:
  quote: "A write batch is a commit optimisation, not a durable execution boundary."
related:
- "backpressure-is-a-promise"
- "reactive-not-a-personality-test"
- "retry-is-not-for-rejection"
tags:
- "runtime"
- "persistence"
- "batching"
- "backpressure"
- "await"
---

# Why not just batch every database write across the whole service?

## Elevator answer

**Because a database write batch is a local commit optimisation, not a shared execution boundary. Once a buffer mixes unrelated executions or ignores downstream admission limits, one poison row or pod restart corrupts leases, backpressure, and tracing across everybody else’s work.**

<CoffeeMisconceptions />

## The real explanation

In the early reactive JPA days, teams were often pushed into the opposite extreme: bind every single `INSERT` to its own transaction and duplicated Vert.x context so a context-bound managed `Session` could never be touched concurrently. That kept things safe, and it also shaped conservative defaults (`STRICT_ADVISED`, single-item SPIs, one transaction per row). On a 100,000-record file, though, it means 200,000 separate database round-trips, WAL `fsync` commits, and duplicated context allocations.

The tempting overcorrection is to swing straight to a global buffer or a fixed-count timer (`group().intoLists().of(500, 1s)`). Both break real boundaries in TPF:

- **Fixed-count and timer buffers fight backpressure:** Right downstream of a pre-await persistence step sits `AwaitAdmissionCoordinator`, enforcing a provider-facing pending budget. A fixed-count batcher eagerly pulls 500 items even when downstream only has 10 admission slots open, then bursts them at once — and stalls single-item requests waiting for the timer.
- **Cross-execution buffers fight durable execution:** After an `await:` boundary in distributed `QUEUE_ASYNC` mode, each completed `AwaitInteractionRecord` resumes as its own scalar child `ExecutionRecord` (`Uni`) with its own queue lease, `ItemRejectRouter` scope, and OpenTelemetry trace. Pooling unrelated child executions into one shared persistence buffer couples their failure fates and stalls leases when a pod restarts mid-flush.

```mermaid
flowchart LR
    BAD["Global / Timer Buffer"] -->|"over-prefetches past admission"| BP["Broken Backpressure"]
    BAD -->|"mixes independent ExecutionRecords"| LEASE["Coupled Leases & Failures"]
    GOOD["Demand-Driven Intra-Execution Batcher"] -->|"request <= min(max-size, downstream demand)"| SAFE["Honours AwaitAdmissionCoordinator"]
    GOOD -->|"1 stateless tx, commit before emit,\nper-item fallback on conflict"| DUR["Isolated Durability & Rejection"]
```

TPF’s answer ([ADR-0099](/decisions/0099-demand-driven-intra-execution-persistence-batching), [ADR-0100](/decisions/0100-compile-time-sql-snapshot-persistence)) keeps the three boundaries distinct:

1. **Pages (`paging.maxRecords`)** own coarse durable execution chunking.
2. **Await units (`AwaitUnitRecord`)** own external correlation, admission budgets, and timeouts.
3. **Persistence batches (`DemandDrivenBatchOperator`)** own non-durable intra-execution commit coalescing on `Multi` streams — requesting no more than `min(persistence.batch.max-size, downstreamDemand)`, starting immediately when idle with zero timer delay, coalescing items that arrive while a SQL batch transaction is in flight, committing before emitting downstream, using native `ON CONFLICT` for `ignore`/`upsert` where supported, and falling back per item only when a chunk hits an unhandled conflict (`fail`) or non-transient constraint error.

Scalar post-await continuations stay unary (`StepOneToOne`) so they never create a hidden cross-execution queue; if distributed HA continuations ever need batching, that belongs to chunked continuation dispatch in `ItemizedAwaitContinuationFlow`, not inside `persistence-plugin`.

## Trade-offs

TPF gives up cross-request write pooling inside the persistence plugin. In return, it keeps Reactive Streams backpressure honest against Await admission, guarantees durability before downstream emission, preserves per-item duplicate and rejection isolation, and keeps every execution lease self-contained.

## When TPF is not a good fit

If your service is a pure bulk ETL loader dumping raw rows into a warehouse with no per-record external correlation, admission budgets, or durable continuation semantics, PostgreSQL `COPY` or a dedicated bulk-ingest tool will beat any record-oriented pipeline framework.
