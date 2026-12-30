# Operate TPF

Operate a Pipeline by following typed execution state, boundary health, and durable ownership rather
than treating every failure as an undifferentiated retry.

```mermaid
flowchart LR
    M["Metrics and health"] --> D{"Diagnose"}
    T["Traces and replay"] --> D
    D --> R["Retry or redrive"]
    D --> A["Resume Await"]
    D --> Q["Repair connection or dependency"]
    D --> X["Reject non-retryable item"]
```

Start with [Observability](./observability/) for metrics, traces, logging, health, and replay. Use
[Persistence](./persistence) for snapshot write monitoring, pool sizing, and schema rollouts,
[Error Handling and DLQ](./error-handling) for retry/redrive decisions, [Await Boundaries](./await-boundaries)
for parked interactions, and [Circuit Protection](./circuit-breakers) for dependency admission.

Keep state authorities distinct during recovery: execution state coordinates work; Await state owns
suspension; Query capture owns observations; Command effect state owns external effect identity;
persistence stores business output. Repair the authority that owns the failure.

<Callout type="info" title="Operating yourself vs. managed hosting">
  When self-hosting, your team operates these coordination, Await, and recovery surfaces directly.
  If you prefer a visual Console with live execution overlays, built-in human/webhook Await
  resumption, isolated logs, and drain-safe rollbacks operated for you, see
  <a href="/deploy/managed-hosting">Managed Hosting</a> or compare responsibilities at
  <a href="https://runtpf.com/docs/self-hosting" target="_blank" rel="noopener noreferrer">runtpf.com/docs/self-hosting ↗</a>.
</Callout>
