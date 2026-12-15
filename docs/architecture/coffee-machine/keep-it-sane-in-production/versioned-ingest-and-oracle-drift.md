---
title: "What if an S3 file is overwritten or an LLM gives a different answer on replay?"
faq:
  id: "versioned-ingest-and-oracle-drift"
  track: "connectors"
  question: "How does TPF stop an overwritten S3 object or a non-deterministic LLM response from corrupting retries and replay?"
  added: "2026-12-13"
coffeeMachine:
  personas:
    - persona: "retry-rita"
      text: "Re-read s3://bucket/payments.csv on retry; if the partner fixed a typo mid-run, bonus!"
    - persona: "ai-ada"
      text: "Pin temperature to zero and the model will obviously return the exact same JSON next Thursday."
    - persona: "mock-molly"
      text: "Both S3 and the LLM are deterministic in our unit tests, so production is sorted."
social:
  poll:
    question: "Partner overwrote payments.csv mid-run…"
    options:
      - "Read whatever is there now"
      - "Pin the original ETag"
      - "Blend both files quietly"
      - "Blame the S3 eventual elves"
    preferred: "Pin the original ETag"
fortune:
  quote: "Replay should repeat the evidence you acted on, not roll fresh dice against a moving world."
related:
- "same-boundary-different-shell-partners"
- "ai-and-boundary-safety"
- "dlq-and-replay"
tags:
- "connectors"
- "replay"
- "object-ingest"
- "llm"
- "immutability"
---

# What if an S3 file is overwritten or an LLM gives a different answer on replay?

## Elevator answer

**Without a boundary, a retry silently turns into a completely different execution — half morning file, half afternoon file, plus a fresh coin flip from the LLM. TPF pins object inputs to an `ETag` and `VersionId` and captures oracle answers as immutable `Query` observations so replay repeats the actual evidence.**

<CoffeeMisconceptions />

## The real explanation

Pure Java steps do not stop the outside world from editing your inputs mid-flight. The first classic surprise is the silent S3 overwrite: a partner uploads `payments.csv`, your pipeline admits it and starts processing rows, and before a transient failure retries, the partner uploads a corrected file to the exact same key. If a step re-reads `payments.csv` by bare key name, half the execution reflects the morning file and the rest reflects the afternoon file — under one execution ID that now cannot explain either half.

The second surprise is oracle drift. Re-invoking an LLM — or a live foreign-exchange pricing API — during a retry or DLQ replay can produce a different classification, rationale, or rate even when the prompt and `temperature=0` stay identical. Hosted model weights roll forward quietly, GPU batching introduces floating-point non-determinism, and FX quotes move every second. Calling the oracle again on replay turns incident recovery into an unrepeatable experiment.

```mermaid
sequenceDiagram
    participant S3 as S3 / Object Store
    participant Shell as TPF Shell (Ingest & Query)
    participant Core as Pure Pipeline Step
    participant LLM as LLM / FX Oracle
    S3->>Shell: Admit payments.csv (ETag + VersionId)
    Shell->>Core: Pass immutable PayloadReference
    Core->>Shell: Request LLM / FX Query
    Shell->>LLM: Invoke oracle once
    LLM-->>Shell: Capture typed response as immutable observation
    Note over Shell,Core: Later retry or replay reuses pinned ETag/VersionId and captured observation
```

TPF closes both holes at the shell boundary. With `Object Ingest`, admission identity incorporates provider, container, key, and `ETag` (alongside `VersionId` where bucket versioning is enabled), passing the flow an immutable `PayloadReference` rather than a mutable path string. When large documents travel out of line through `Field Materialization` claim-checks, `PayloadMaterializer` dereferences that exact pinned reference and verifies checksum integrity — failing loudly if the bytes vanished or changed instead of silently substituting newer content. The partner's overwritten `payments.csv` becomes a distinct new admission with its own lineage, never a covert edit to an in-flight run.

Probabilistic and market-driven oracles follow the same discipline through the ordinary `kind: query` path, including TPF's LLM Query connector. The shell records the typed answer as an immutable observation linked to the execution, while the model itself holds no direct authority to invoke side effects. On retry or replay, TPF serves the captured observation rather than re-rolling the dice; if the business genuinely wants a fresh inference or a new FX quote, that happens as an explicit new decision rather than an accidental side effect of recovery.

## Trade-offs

TPF gains reproducible retries and honest post-incident replay across mutable object stores and probabilistic external APIs. It gives up zero-storage blind re-fetching: teams must enable bucket versioning or snapshot retention where keys can be overwritten, and manage storage and retention budgets for captured `Query` observations.

## When TPF is not a good fit

If a failure genuinely should always pull the newest live file and generate a brand-new model answer — such as a stateless exploratory search or interactive draft preview with no audit or replay promise — pinning object versions and capturing oracle observations adds storage policy you do not need.
