# Managed Hosting

The Pipeline Framework is open-source software licensed under the Apache-2.0 License. You can always
build, package, and self-host your compiled TPF applications on your own cloud account, Kubernetes
cluster, or function provider using the [Deploy](./) and [Operate](/operate/) guides.

If your team would rather focus on product logic than operate orchestration queues, checkpoint
stores, Await callback gateways, and rollout consoles, managed hosting for TPF is available at
[runtpf.com](https://runtpf.com).

```mermaid
flowchart LR
    TPL["pipeline.tpl & business logic"] --> REL["Immutable Compiled Release"]
    REL --> SELF["Self-Hosted (AWS / Azure / GCP / K8s)"]
    REL --> HOSTED["Managed Hosting (runtpf.com)"]
```

## Same open-source codebase, zero lock-in

Your `pipeline.tpl` source, typed domain records, connectors, and tests stay strictly standard
open-source TPF regardless of where you deploy them:

- **Portable compiled releases:** Managed hosting verifies and executes the same compiled
  [Pipeline Release Descriptors](./release-descriptors) produced by `pipelineframework-compiler`.
- **Your application stays yours:** Managed hosting runs the durable backend behind a single
  HTTPS endpoint (`POST https://api.runtpf.com/v1/executions`); it never hosts your frontend or
  takes over your custom domain, end-user authentication, or billing account.
- **No waiting on custom adapters:** Any external database, LLM, or HTTPS API reachable over
  outbound TLS works on day one via Environment App Config and encrypted write-only secrets read
  through standard MicroProfile Config—no platform intervention or custom adapter required.

## Self-hosting vs. managed hosting

| Operational area | Self-hosting TPF | Managed hosting (`runtpf.com`) |
| --- | --- | --- |
| **Orchestration & checkpoints** | Provision and maintain queues, durable state tables, retries, and dead-letter recovery yourself. | Operated regional Coordinator with durable checkpoints and automatic transition recovery. |
| **HTTP & event contracts** | Build and maintain your own HTTP gateway, idempotency checks, short-wait loop, and OpenAPI / AsyncAPI specs. | Single-secret `POST /v1/executions` (`Prefer: wait=15`) plus live OpenAPI 3.1 and AsyncAPI 3.0 contracts generated from compiled truth. |
| **Human & webhook Awaits** | Wire callback endpoints, correlation stores, timeout sweeps, and version pinning across releases. | Native durable Awaits that suspend without holding workers awake and resume on the exact release that started the run. |
| **Observability & rollbacks** | Assemble metrics, traces, isolated worker logs, status views, and replay scripts. | Visual compiled blueprint with live execution overlays, Typed Run Bench, isolated logs, and instant drain-safe rollbacks. |
| **Multi-tenant SaaS tracing** | Build your own customer-attribution columns and cross-release lookup queries. | Optional opaque `X-RunTPF-Customer-Id` header with per-customer filtering and cross-release lookup—without adding SaaS coupling to `pipeline.tpl`. |
| **Dependencies & safeguards** | Manage secret rotation, TLS/SSRF guards, and runaway-loop circuit breakers yourself. | Day-one Environment App Config & write-only secrets (`€0`), optional guided presets or managed Neon Postgres / Upstash Redis, and Throttle-Not-Bill limits by default. |

## Next steps

- **Continue self-hosting:** Start with [Runtime Layouts](./runtime-layouts/) and
  [Orchestrator Runtime](./orchestrator-runtime/).
- **Explore managed hosting:** See [runtpf.com](https://runtpf.com), try the live hosted Product
  Video demo at [runtpf.com/demo](https://runtpf.com/demo), or inspect the
  [self-hosting vs. managed comparison](https://runtpf.com/docs/self-hosting).
