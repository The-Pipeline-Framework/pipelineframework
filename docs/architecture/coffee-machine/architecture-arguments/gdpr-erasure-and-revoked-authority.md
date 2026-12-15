---
title: "How do immutable pipelines handle GDPR erasure and instant access revocation?"
faq:
  id: "gdpr-erasure-and-revoked-authority"
  track: "governance"
  question: "How does an immutable pipeline satisfy GDPR Right to Erasure and mid-Await access revocation without contradicting append-only replay?"
  added: "2026-12-13"
coffeeMachine:
  personas:
    - persona: "enterprise-edna"
      text: "Append CustomerErased to the ledger and close the GDPR ticket; nobody looks at old partitions."
    - persona: "workflow-wendy"
      text: "Alice was authorised when the Await started at 09:00, so firing the payout at 11:00 is just resuming."
    - persona: "platform-priya"
      text: "Clear the in-memory cache first so the UI looks responsive; the database delete can catch up later."
social:
  poll:
    question: "Employee fired mid-Await. On resume?"
    options:
      - "Trust the 09:00 snapshot"
      - "Delete the 09:00 audit row"
      - "Re-check authority at T1"
      - "Approve faster next time"
    preferred: "Re-check authority at T1"
fortune:
  quote: "An immutable record proves what was permitted at T0; it never grants permission to act at T1."
related:
- "when-refusing-to-mutate-is-the-bug"
- "entra-id-doesnt-have-time-travel"
- "security-and-compliance"
tags:
- "governance"
- "gdpr"
- "security"
- "immutability"
- "await"
---

# How do immutable pipelines handle GDPR erasure and instant access revocation?

## Elevator answer

**Naive append-only dogma fails both compliance and security: a tombstone does not erase readable PII, and yesterday's approval does not survive a firing. TPF isolates erasable PII so durable deletion commits *before* memory updates, and separates historical audit truth at `T0` from live execution authority at `T1`.**

<CoffeeMisconceptions />

## The real explanation

Two hard legal and security boundaries quickly separate disciplined immutability from append-only dogma. The first is **GDPR Right to Erasure**. If a customer's name, address, and tax identifier are copied inline into every immutable event, execution record, and replay snapshot, appending a `CustomerErased` tombstone does not satisfy the law — the personal data remains readable in plain sight. Real erasure requires isolating personal payloads outside the permanent flow ledger — via an erasable `PayloadReference` or subject-scoped PII store — so the system can either physically delete those bytes or destroy the subject's encryption key, leaving non-personal execution lineage intact while rendering personal data irrecoverable.

The order of operations during erasure matters just as much as the storage layout. If an application clears in-memory caches or marks local state erased *before* the backing store durably commits the deletion or key destruction, a crash or transient write failure leaves memory insisting the data is gone while durable storage still holds live PII — silently desynchronising memory and storage. Durable erasure must commit at the storage shell first; only after durable confirmation should in-memory state and caches reflect the erasure, with idempotent retries covering any post-commit cleanup failure.

The second boundary is **instant access revocation** across a durable `Await`. Imagine Alice submits a high-value payout at `T0`, and a `Query` against Microsoft Entra ID or WorkOS confirms she holds `finance-approver`. The pipeline suspends at an `Await` waiting for dual-control sign-off or a bank callback. Two hours later, Alice is dismissed and her account is revoked instantly. At `T1`, the `Await` completes and the pipeline is ready to dispatch the outbound payment `Command`.

```mermaid
sequenceDiagram
    participant Dir as WorkOS / Entra ID
    participant Pipe as TPF Pipeline
    participant Store as Durable PII Store
    participant Cmd as Command Boundary
    Dir-->>Pipe: T0 captured Query snapshot (Alice authorised)
    Note over Pipe: Pipeline pauses at durable Await
    Dir->>Dir: Access revoked (Alice dismissed)
    Pipe->>Dir: T1 live authority check before Command
    Dir-->>Pipe: Denied (revoked)
    Pipe--xCmd: Block outbound Command, keep T0 audit intact
    Note over Pipe,Store: GDPR erasure commits durably in Store first, then updates memory
```

Separating *historical fact* from *live authority* resolves the tension cleanly. The captured `T0` `Query` snapshot stays immutable: investigators can still prove Alice was legitimately authorised when the workflow entered the system. Yet an immutable `T0` fact is never a standing licence to execute side effects at `T1`. Before a consequential `Command` fires, the shell evaluates live authority against current directory or policy state, blocking the payout and routing the execution to a clear rejection or escalation path without rewriting history.

## Trade-offs

TPF gains auditable execution history that still honours privacy law and instant revocation. It gives up copying raw PII straight into every replay payload and trusting admission-time permissions across long `Await` windows, so teams must separate erasable personal data and declare live re-authorisation checks before sensitive post-`Await` `Command` boundaries.

## When TPF is not a good fit

If every operation finishes synchronously inside a single short-lived authenticated request with no durable `Await` window — or if statutory record-keeping forbids erasing any part of the payload — neither crypto-shredding indirection nor split `T0`/`T1` authority checks will earn their operational overhead.
