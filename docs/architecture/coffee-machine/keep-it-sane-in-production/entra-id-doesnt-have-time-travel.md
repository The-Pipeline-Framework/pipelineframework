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

**They do not ask Entra ID to remember Tuesday. WorkOS and Entra ID answer who Alice is *now*, not why your pipeline trusted her three hours ago — so TPF captures directory lookups as immutable `Query` snapshots and admits webhooks as ordered events at the shell.**

<CoffeeMisconceptions />

## The real explanation

SaaS identity providers answer one question very well: *what does this user look like right now?* They do not offer a historical query API for *who was in the finance-approvers group at 09:14 when this invoice entered the pipeline?* Users change teams, get renamed across tenants, lose roles, or disappear completely. If a business step injects a WorkOS or Microsoft Graph client directly, a retry ten minutes later — or an `Await` resumption after lunch — quietly evaluates a different person, or crashes on a `404` for an account that legitimately existed when the flow began.

Inbound directory events carry the opposite trap. SCIM provisioning requests and directory webhooks do not arrive in neat causal order: a `v2` role removal can overtake a `v1` group assignment across retries, or an account deletion can outrun an earlier profile edit. Applying each webhook as an in-place overwrite against a shared mutable record turns ordinary network jitter into silent privilege drift.

```mermaid
flowchart LR
    DIR["WorkOS / Entra ID (Mutable Live Graph)"] -->|"Query at T0"| Q["Directory Query Connector"]
    Q -->|"Immutable snapshot + lineage"| CORE["Pure Business Step"]
    DIR -->|"SCIM / Webhooks (v2 before v1)"| ING["Webhook Admission Shell"]
    ING -->|"Ordered immutable events + mapping"| CORE
    CORE -->|"Explicit decision"| CMD["Command Boundary (Live Check if Needed)"]
```

TPF treats both directions as shell responsibilities rather than domain assumptions. Outbound lookups cross a declared `Query` connector whose result is captured as an immutable, timestamped observation bound to the execution lineage. On audit or replay, the flow reads the exact `DirectoryPrincipalSnapshot` it acted on instead of asking Entra ID to reconstruct history it never stored. Inbound WorkOS and Entra ID webhooks enter through an admission connector as ordered, deduplicated immutable events — keyed by provider event identity and version or sequence — so stale `v1` deliveries cannot clobber `v2` state.

Vendor dialect stays quarantined in that same shell. Entra ID `memberOf` pagination, WorkOS organisation memberships, tenant claim quirks, and soft-delete flags are mapped into stable application-owned value types before any business step sees them. Crucially, capturing a `T0` snapshot buys reproducibility and auditability, not blind trust forever: when a pipeline resumes an `Await` hours later to perform a sensitive `Command`, it can explicitly run a fresh live authority `Query` without pretending the original `T0` fact never happened.

## Trade-offs

TPF gains auditable replay and protection against silent directory drift during retries and out-of-order webhook bursts. It gives up treating the live identity API as a shortcut inside domain code, so teams must model explicit snapshot types and decide where a captured `T0` observation suffices versus where a fresh live check is required.

## When TPF is not a good fit

If you are building an interactive login flow or real-time directory admin screen where every request simply reads and edits current identity state with no durable multi-step flow or replay requirement, calling the WorkOS or Entra ID SDK directly at your web boundary is simpler and faster.
