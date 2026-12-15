---
title: "How do immutable flows deal with mutable SaaS directories like WorkOS and Entra ID?"
faq:
  id: "entra-id-doesnt-have-time-travel"
  track: "connectors"
  question: "How can an immutable pipeline stay reproducible when SaaS identity directories like WorkOS and Microsoft Entra ID have no historical query API?"
  added: "2026-12-13"
coffeeMachine:
  personas:
    - persona: "enterprise-edna"
      text: "Just ask Entra ID during next year's audit what roles Alice had on Tuesday morning."
    - persona: "hexagonal-helen"
      text: "Hide the WorkOS SDK behind UserDirectoryPort and the domain will never notice."
    - persona: "kafka-frank"
      text: "SCIM webhooks obviously arrive in strict causal order; the internet is polite like that."
social:
  poll:
    question: "Where do Tuesday's roles come from?"
    options:
      - "Live Graph API lookup"
      - "Captured Query snapshot"
      - "Hoping Alice never left"
      - "Asking IT on Slack"
    preferred: "Captured Query snapshot"
fortune:
  quote: "A live directory tells you who someone is now; a captured Query snapshot tells you why the flow trusted them then."
related:
- "same-boundary-different-shell-partners"
- "gdpr-erasure-and-revoked-authority"
- "connectors-not-stationery"
tags:
- "connectors"
- "immutability"
- "identity"
- "replay"
- "query"
---

# How do immutable flows deal with mutable SaaS directories like WorkOS and Entra ID?

## Elevator answer

**They do not ask Entra ID to remember Tuesday. WorkOS and Entra ID answer who Alice is *now*, not why your pipeline trusted her three hours ago — so TPF captures directory lookups at a Query boundary as immutable snapshots while keeping vendor quirks and webhook ordering discipline explicitly in the shell.**

<CoffeeMisconceptions />

## The real explanation

SaaS identity providers answer one question very well: what does this user look like right now? They do not offer a historical query API for who held an approver role at 09:14 when an invoice entered the pipeline. Users change teams, get renamed across tenants, lose roles, or disappear completely. If a business step calls a WorkOS or Microsoft Graph client directly, a retry ten minutes later — or an Await resumption after lunch — quietly evaluates a different person, or fails when an account that legitimately existed earlier is gone.

Inbound directory events carry the opposite trap. SCIM provisioning requests and directory webhooks from independent WorkOS or Entra ID deliveries do not arrive in neat causal order: a newer role removal can overtake an earlier group assignment across retries, or an account deletion can outrun a profile edit. Applying each webhook as a blind in-place overwrite against shared state turns ordinary network jitter into silent privilege drift.

TPF treats outbound reads and inbound events as separate shell responsibilities rather than domain assumptions. Outbound lookups cross a declared Query connector whose result is captured as an immutable, timestamped principal snapshot bound to the execution lineage. Retries within the same execution reuse that exact captured observation instead of asking Entra ID to reconstruct history it never stored; when audit or replay must survive a process restart, teams must back Query capture with a durable capture store, because the default in-memory store does not survive restarts and replay would call the directory again and potentially observe newer state.

For independent inbound WorkOS and Entra ID webhooks, TPF does not automatically guarantee causal ordering or reject older events at admission. Applications must treat each delivery as an immutable observed event and enforce event ordering, deduplication, and stale-event rejection themselves using provider event identity, versions, or timestamps.

Vendor dialect stays quarantined in that same shell: directory pagination, organisation memberships, tenant claim quirks, and soft-delete flags are mapped into stable application-owned value types before any business step sees them. Crucially, capturing a T0 snapshot buys reproducibility and auditability, not blind trust forever: when a pipeline resumes an Await hours later to perform a sensitive Command, it can explicitly run a fresh live authority Query without rewriting the original T0 fact.

## Trade-offs

Teams gain auditable replay and protection against silent directory drift during retries, provided they configure a durable capture store where restart-safe replay matters. They give up treating the live identity API as a shortcut inside domain code, so applications must model explicit snapshot types, enforce ordering on independent webhook deliveries, and decide where a captured T0 observation suffices versus where a fresh live check is required.

## When TPF is not a good fit

If you are building an interactive login flow or real-time directory admin screen where every request simply reads and edits current identity state with no durable multi-step flow or replay requirement, calling the WorkOS or Entra ID SDK directly at your web boundary is simpler and faster.
