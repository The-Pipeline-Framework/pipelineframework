# Managed Hosting

The Pipeline Framework is open-source software licensed under the Apache-2.0 License. You can always
build, package, and self-host your compiled TPF applications on your own cloud account, Kubernetes
cluster, or function provider using the [Deploy](./) and [Operate](/operate/) guides.

Open-source TPF already compiles `pipeline-contract.json` and ships `pipelineframework-runtime-aws`
for self-hosted orchestration. If your team would rather focus on product logic than operate the
regional coordinator stack, `/v1/*` Plain Typed JSON and read-query gateways, credential rotation,
and rollout Console yourself, managed hosting for TPF is available at
[runtpf.com](https://runtpf.com).

```mermaid
flowchart LR
    TPL["pipeline.tpl & business logic"] --> REL["Immutable Compiled Release"]
    REL --> SELF["Self-Hosted (AWS / Azure / GCP / K8s)"]
    REL --> HOSTED["Managed Hosting (runtpf.com)"]
```

## What makes managed hosting more than a job runner

- **Full CQRS SaaS backend (writes + fast read queries):** Alongside durable multi-step executions
  (`POST https://api.runtpf.com/v1/executions`, `Prefer: wait=15`), managed hosting runs
  process-isolated read queries (`/v1/queries/{queryId}`) from the **same compiled Release**, with
  read-only database/table isolation, sub-100 ms (~83 ms typical) warm latency, and automatic
  OpenAPI 3.1 projection—so your Next.js, Cloudflare Worker, or mobile frontend reads tables without
  burning workflow steps or holding database credentials.
- **Zero-secret managed stores + `€0` day-one connectivity:** Any outbound-TLS service (LLMs,
  Stripe, email providers, internal APIs, your own databases) works on day one at `€0` via
  Environment App Config and encrypted write-only secrets read through standard MicroProfile Config.
  When you want managed plumbing, attach autowired **Managed PostgreSQL**, **Managed Redis**, or
  zero-secret **Managed DynamoDB (`IAM_GRANT`)**, plus `€0` guided Postgres/S3/HTTP presets—complete
  with dual-active credential rotation and non-destructive `SUSPEND` (never silent `PURGE`).
  Underlying infrastructure providers are disclosed in the
  [Subprocessors notice](https://runtpf.com/subprocessors) (incorporated into the
  [Terms of Service](https://runtpf.com/terms)).
- **One-secret BFF DX & per-customer spend allocation:** Your application server talks to
  `https://api.runtpf.com` (separated from the `https://app.runtpf.com` Console) with one
  environment-scoped secret (`RUNTPF_EXECUTE_TOKEN`). Passing an optional opaque
  `X-RunTPF-Customer-Id` header enables per-customer Console filtering, cross-release lookup, and
  per-customer compute spend allocation—without coupling `pipeline.tpl` to SaaS tenancy.

## Self-hosting vs. managed hosting

| Operational area | Self-hosting TPF | Managed hosting (`runtpf.com`) |
| --- | --- | --- |
| **Coordinator & release routing** | OSS ships `pipeline-contract.json` and `pipelineframework-runtime-aws`; your team provisions and operates the ~58-resource regional stack (coordinator Lambdas, DynamoDB state/outbox tables & streams, SQS/DLQs) and immutable per-release routing. | Operated regional Coordinator, checkpoint state, automatic transition recovery, and immutable per-release routing with zero infrastructure to manage. |
| **1-secret API, read queries & specs** | Expose your own Plain Typed JSON gateway, short-wait loop, read-query endpoints, and OpenAPI / AsyncAPI publishing. | Single-secret `POST /v1/executions` (`Prefer: wait=15`), process-isolated low-latency read queries (`/v1/queries/{queryId}`), and live OpenAPI 3.1 + AsyncAPI 3.0 contracts. |
| **Durable pause & resume APIs** | Operate Await correlation stores, timeout sweeps, signed resume verification, and exact-release pinning across deploys. | Durable pause/resume APIs with exact-release pinning, signed resume tokens, and human completion in the Console. |
| **Stores, IAM & credential rotation** | Provision databases/caches, wire least-privilege IAM roles, build dual-active credential rotation, and protect against accidental data deletion. | Day-one outbound-TLS Environment config (`€0`), autowired Managed PostgreSQL, Managed Redis & zero-secret Managed DynamoDB (`IAM_GRANT`), plus `€0` guided presets with dual-active rotation and non-destructive `SUSPEND`. |
| **Multi-tenant SaaS & spend** | Build your own customer-attribution indexes, cross-release lookups, and per-customer compute metering. | Optional opaque `X-RunTPF-Customer-Id` header with per-customer Console filtering, cross-release lookup, and per-customer compute spend allocation (shared managed stores remain environment-level). |
| **Ops Console & cost guardrails** | Assemble traces, isolated worker logs, visual status tools, drain-safe rollbacks, and runaway-loop spend caps. | Compiled Blueprint overlays, Typed Run Bench, isolated logs, instant drain-safe rollbacks, and Throttle-Not-Bill limits by default. |

### Three technical boundaries worth knowing up front

- **External provider webhooks (Stripe, GitHub, etc.):** Managed hosting provides durable
  pause/resume APIs with signed resume tokens, not raw third-party webhook ingestion. Your BFF
  still receives the provider webhook, verifies the provider signature (such as `Stripe-Signature`),
  resolves the execution's `correlationId` and `resumeToken`, and forwards the completion call with
  a `tpf:complete` token.
- **SSRF guards vs. arbitrary outbound calls:** SSRF and DNS-rebinding guards protect guided
  bring-your-own adapters during binding and connectivity probing—not arbitrary HTTP clients inside
  your own worker steps. For arbitrary outbound-TLS services configured through Environment App
  Config & Secrets, managed hosting provides zero-plaintext encrypted secret custody, version
  pinning, and automatic MicroProfile Config hydration rather than an egress SSRF proxy.
- **AsyncAPI 3.0 scope:** `GET /v1/asyncapi.json` is synthesised faithfully from your compiled
  contract. For standard HTTP pipelines without declared message-broker capabilities, it documents
  the async HTTP submit/result and Await channels; managed Kafka or SQS broker hosting is not yet
  included.

## Moving between managed hosting and self-hosting

Your `pipeline.tpl` source, typed domain records, pure steps, connectors, MicroProfile Config
keys, and tests stay strictly standard open-source TPF—there is zero framework lock-in.

To keep that portability promise completely honest, leaving managed hosting for self-hosting does
not require rewriting your pipeline logic, **but your team will recreate or adapt the managed
edge conveniences your BFF relies on**:

| Managed convenience | What changes when moving back to self-hosting |
| --- | --- |
| **`pipeline.tpl`, domain records, steps & tests** | **Zero change.** Compile and package the exact same immutable Release artefact. |
| **`POST /v1/executions` (`Prefer: wait=15`)** | Point your BFF at your self-hosted TPF REST/gRPC entry point or `pipelineframework-runtime-aws` orchestrator API (or put a thin BFF/edge shim in front of it for short-wait `200` / `202` semantics). |
| **Hosted Read Queries (`/v1/queries/{queryId}`)** | Expose the same read-only query handlers on a self-hosted read-only REST service or function pointing at a read-only database role/replica—still separate from durable workflow execution. |
| **`X-RunTPF-Customer-Id` & spend allocation** | Keep your opaque customer ID in your BFF, propagate it via OpenTelemetry attributes or application tables, and drive metering from your own telemetry pipeline. |
| **Managed stores & `IAM_GRANT` bindings** | Provision equivalent Postgres/Redis/DynamoDB resources and least-privilege IAM roles in Terraform/CDK, and supply standard MicroProfile Config properties—no `pipeline.tpl` change required. |

## Next steps

- **Continue self-hosting:** Start with [Runtime Layouts](./runtime-layouts/) and
  [Orchestrator Runtime](./orchestrator-runtime/).
- **Explore managed hosting:** See [runtpf.com](https://runtpf.com), try the live hosted Product
  Video demo at [runtpf.com/demo](https://runtpf.com/demo), or inspect the
  [self-hosting vs. managed comparison](https://runtpf.com/docs/self-hosting).
- **Talk with the team:** Join `#runtpf` on [Slack](https://runtpf.com/slack) for managed-hosting
  questions or early-access onboarding.
