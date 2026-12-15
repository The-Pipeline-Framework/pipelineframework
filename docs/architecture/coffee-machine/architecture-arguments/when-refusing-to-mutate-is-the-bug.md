---
title: "Is there a case when mutating state is actually mandatory?"
faq:
  id: "when-refusing-to-mutate-is-the-bug"
  track: "governance"
  question: "When is refusing to mutate state an actual bug or compliance failure rather than architectural purity?"
  added: "2026-12-13"
coffeeMachine:
  personas:
    - persona: "functional-fran"
      text: "If we never mutate or delete anything, bugs become mathematically illegal."
    - persona: "enterprise-edna"
      text: "Append a deleted=true event and explain to the regulator that the PII is spiritually gone."
    - persona: "consultant-nigel"
      text: "An infinite append-only table is simply a cloud-spend growth opportunity."
social:
  poll:
    question: "When is refusing to mutate the bug?"
    options:
      - "Never — append forever"
      - "Erasure, leases & card holds"
      - "Only in legacy code"
      - "Only on Fridays"
    preferred: "Erasure, leases & card holds"
fortune:
  quote: "Extreme immutability does not abolish change; it forces every necessary mutation to wear a high-visibility vest."
related:
- "gdpr-erasure-and-revoked-authority"
- "leases-vacuum-and-bounded-budgets"
- "why-upsert-sends-an-invoice"
tags:
- "governance"
- "immutability"
- "mutation"
- "compliance"
- "boundaries"
---

# Is there a case when mutating state is actually mandatory?

## Elevator answer

**Yes. Standing completely motionless in football is an obstruction foul, and stopping on a motorway causes a pile-up. Legal erasure, instant access revocation, dead worker leases, storage compaction, and releasing a stuck €500 card hold all require real mutation — ordered by immutable intent and quarantined at a named shell boundary.**

<CoffeeMisconceptions />

## The real explanation

Extreme immutability is often caricatured as a vow that nothing may ever change. In production, standing still can violate law, security policy, storage physics, and basic customer fairness. On a fast motorway, refusing to move is not careful driving; it creates a pile-up. In a distributed application, refusing to mutate where reality demands change turns architectural purity into a bug.

Five concrete realities make state mutation mandatory. GDPR erasure requires personal data to become genuinely deleted or cryptographically unreadable, not merely hidden behind an appended tombstone. Instant security revocation requires cutting off a dismissed employee or compromised credential immediately rather than politely honouring yesterday's snapshot. Dead worker leases must expire and transfer so crashed workers do not strand executions forever. Retention and database compaction must physically reclaim dead tuples and expired records before infinite append-only tables exhaust storage. And external holds — such as a €500 pre-authorisation sitting on a customer's payment card after fulfilment fails — must be actively voided, because appending a cancellation event to an internal log does not give the customer their available balance back.

None of those five cases is an excuse to scatter mutable setters and surprise updates across business logic. In TPF, the business core still emits an immutable decision carrying deterministic identity and hands it across a named boundary. The imperative shell owns the actual mutation: sending an idempotent Command to release the card hold, committing physical erasure or key destruction, enforcing a live revocation check, or running bounded lease and retention housekeeping.

Extreme immutability therefore never meant "nothing changes". It means quarantine with accountability: every mandatory mutation is dragged out of hidden method bodies, bounded by explicit ownership, and audited alongside the immutable intent that justified it.

## Trade-offs

TPF gains clear separation between the immutable reason a state change was ordered and the controlled shell operation that mutates reality. It gives up both naive "append forever" dogma and casual in-place mutation inside domain steps, requiring teams to design compensating Commands, retention budgets, and revocation boundaries explicitly.

## When TPF is not a good fit

If the core problem itself is continuous in-memory mutation — such as a real-time physics engine, game loop, or ultra-low-latency mutable order-book cache where in-place updates are the domain algorithm rather than a bounded external effect — an immutable pipeline architecture will work against the grain.
