---
title: "If a real business changes constantly, why avoid SQL UPDATE?"
faq:
  id: "external-identity-vs-internal-facts"
  track: "domain-modelling"
  question: "How can an immutable pipeline model a constantly changing business without overwriting rows with SQL UPDATE?"
  added: "2026-12-15"
coffeeMachine:
  personas:
    - persona: "jpa-jane"
      text: "History is what the backup tape is for; the live row only needs how the story ended."
    - persona: "ddd-diego"
      text: "An order, a bank account, and a human being are all aggregates in my diagram."
    - persona: "functional-fran"
      text: "If the real world insists on mutating, the real world can wait outside."
social:
  poll:
    question: "Best way to model a changing order?"
    options:
      - "UPDATE the row and pray"
      - "Author new immutable facts"
      - "Keep a history_v2_final table"
      - "Blame the database"
    preferred: "Author new immutable facts"
fortune:
  quote: "Pure functions work in the core because the core authors internal facts; mutable external identities belong to the shell."
related:
- "same-boundary-different-shell-partners"
- "why-upsert-sends-an-invoice"
- "event-sourcing-not-required"
tags:
- "domain-modelling"
- "immutability"
- "fcis"
- "sql"
- "boundaries"
---

# If a real business changes constantly, why avoid SQL UPDATE?

## Elevator answer

**Because growing is not mutating, and internal facts are not external identities. Your pipeline moves forward by authoring new facts (`OrderPlaced` to `RefundIssued`) instead of overwriting yesterday's row, while external identities that mutate on their own schedule stay behind `Query` and `Command` boundaries.**

<CoffeeMisconceptions />

## The real explanation

Very few engineers pause to question a SQL `UPDATE`. It matches how humans intuitively picture change: *one* order morphing from `DRAFT` to `PAID` to `REFUNDED`. Yet in biology, a living creature changes constantly while keeping its DNA intact; rewriting DNA in place does not produce growth, it corrupts the organism. In software, overwriting yesterday's row throws away how the system reached today's state, forces locking and cache invalidation, and turns retries or 03:00 debugging into guesswork.

The architectural key behind Functional Core, Imperative Shell (FCIS) is separating internal facts from external identities:

- Internal facts are what our own pipeline authors: an order submission, a risk assessment, a payment instruction, a settlement receipt. We define their structure and identity. Rather than mutating one row in place, each stage emits a new immutable fact, keeping the core chain auditable and cacheable across any implementation language (whether Java, Rust, or another foreign host). Immutable facts alone do not make an entire flow replay-safe, however: replay also depends on external observations captured by `Query`. Because the default in-memory capture store does not survive process restarts, durable `Query` capture is required wherever replay and audit must survive a restart.
- External identities live outside our system and change on their own schedule: a user in WorkOS or Microsoft Entra ID, a Stripe customer, a bank account, or a file in a partner's object bucket. Pure functions inside the core are possible *precisely because the core never owns or mutates external identities directly*.

Whenever a flow needs to read an external identity, a `Query` connector captures what was true at that moment as an immutable observation for the functional core, which authors new internal facts (`OrderPlaced` to `PaymentAuthorised` to `RefundIssued`) and stores them as append-only snapshots rather than overwriting rows in place. Whenever the flow must change an external system, the core emits an explicit intent and a `Command` connector carries that mutation across the boundary. Idempotency at that boundary depends on both the connector and the external system — for example, a pinned HTTP `Command` advertises idempotency only when the provider key is mapped to a header, and without that mapping an ambiguous outcome may remain unresolved and is not safe to retry. Need a "current status" view for a UI or API? Project or query the latest immutable fact on the read side instead of destroying historical evidence on the write side.

## Trade-offs

Modelling state evolution as internal facts rather than in-place `UPDATE`s requires designing versioned or append-only tables and explicit read-side queries for "latest view". In return, concurrency, caching, audit trails, and crash recovery become structural properties of the flow rather than defensive code scattered across every service.

## When TPF is not a good fit

If an application is straightforward single-table CRUD where users edit mutable records interactively and nobody needs durable multi-step flows, audit lineage, or replayable recovery, an ordinary transactional `UPDATE` behind a web controller is simpler and cheaper.
