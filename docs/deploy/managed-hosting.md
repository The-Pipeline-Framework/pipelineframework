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

## What is live on managed hosting today

- **Polyglot managed hosting with least-privilege isolation:** Author once in `pipeline.tpl` and
  deploy **Java 25 (Quarkus + SnapStart)**, **TypeScript (Node.js 22)**, or **Python 3.13** steps
  onto the exact same managed regional Coordinator, HTTP/webhook gateway, and Ops Console. Pure
  compute functions (`*-fn`) hold zero database or secret IAM permissions, while connectors
  (`*-conn`) run isolated with version-pinned secret custody.
- **US & EU regional data residency:** Deploy Environments in **US East (Ohio, `us-east-2`)** or
  **EU Central (Frankfurt, `eu-central-1`)**. Durable execution state, checkpoints, worker logs,
  and version-pinned secrets stay strictly inside your chosen execution region.
- **Decoupled gateway, native cron, inbound webhooks & fast read queries:** The dedicated
  `https://api.runtpf.com` gateway is decoupled from the control-plane database (zero Postgres
  dependency on the execution hot path; scoped `tpf_tok_...` API tokens validated directly at the
  edge). It serves Plain Typed JSON `POST /v1/executions` (`Prefer: wait=15`), process-isolated
  Hosted Read Queries (`/v1/queries/{queryId}`, ~83 ms typical warm, read-only database/table
  isolation), **native cron schedules**, **signed/scoped inbound webhooks** (all scaling to zero
  when idle), and live OpenAPI 3.1 + AsyncAPI 3.0 contracts synthesised from compiler truth.
- **BYOD on day one + optional US & EU managed stores:** Connect your own PostgreSQL, S3-compatible
  storage, or any outbound-TLS HTTP API on day one at `€0` via Environment App Config and encrypted
  write-only secrets (plus optional `€0` guided presets with binding-time TLS/SSRF guards). For
  upcoming paid tiers and add-ons (not included on the `€0` Free tier), attach optional **Managed
  PostgreSQL**, **Managed Redis**, **Managed Search**, or zero-secret **Managed DynamoDB
  (`IAM_GRANT`)** in both US and EU regions—complete with dual-active credential rotation and
  non-destructive `SUSPEND` (never silent `PURGE`). Underlying infrastructure providers are
  disclosed in the [Subprocessors notice](https://runtpf.com/subprocessors) (incorporated into the
  [Terms of Service](https://runtpf.com/terms)).
- **One-secret BFF DX & per-customer spend allocation:** Your application server talks to
  `https://api.runtpf.com` (separated from the `https://app.runtpf.com` Console) with one
  environment-scoped secret (`RUNTPF_EXECUTE_TOKEN`). Passing an optional opaque
  `X-RunTPF-Customer-Id` header enables per-customer Console filtering, cross-release lookup, and
  per-customer compute spend allocation—without coupling `pipeline.tpl` to SaaS tenancy.
- **Invitation-only Free tier soft launch (`€0/mo`, no credit card):** BYOD-only dependencies, 1
  active Environment (US East or EU Central), up to 5 retained Deployments per Environment, bounded
  per-invocation worker logs, and built-in **Throttle-Not-Bill** runaway protection. Invited teams
  sign in immediately or join the waitlist at [app.runtpf.com](https://app.runtpf.com).

## Self-hosting vs. managed hosting

| Operational area | Self-hosting TPF | Managed hosting (`runtpf.com`) |
| --- | --- | --- |
| **Polyglot runtimes & isolation** | Package and wire Java 25 (Quarkus + SnapStart), TypeScript (Node.js 22), and Python 3.13 function artefacts plus per-step least-privilege IAM roles yourself. | Single `pipeline.tpl` deploying Java 25 (Quarkus + SnapStart), TypeScript (Node.js 22), and Python 3.13 onto one regional Coordinator. Pure compute (`*-fn`) holds zero DB/secret IAM; connectors (`*-conn`) stay isolated with version-pinned secrets. |
| **US & EU regional residency** | Provision, secure, and replicate full regional stacks across every target region yourself. | Deploy Environments in **US East (Ohio, `us-east-2`)** or **EU Central (Frankfurt, `eu-central-1`)** with execution state, checkpoints, worker logs, and version-pinned secrets strictly in-region. |
| **Coordinator & release routing** | OSS ships `pipeline-contract.json` and `pipelineframework-runtime-aws`; your team provisions and operates the ~58-resource regional stack (coordinator Lambdas, DynamoDB state/outbox tables & streams, SQS/DLQs) and immutable per-release routing. | Operated regional Coordinator, checkpoint state, automatic transition recovery, and immutable per-release routing with zero infrastructure to manage. |
| **Decoupled gateway, cron, webhooks & specs** | Operate your own execution gateway, edge token auth, external cron runners/polling loops, inbound webhook endpoints, read-query endpoints, and OpenAPI / AsyncAPI publishing. | Decoupled `api.runtpf.com` gateway (zero control-plane DB on hot path; edge-validated `tpf_tok_...` tokens), `POST /v1/executions` (`Prefer: wait=15`), `/v1/queries/{queryId}` (~83 ms typical), native cron schedules, signed/scoped inbound webhooks (scale-to-zero), and live OpenAPI 3.1 + AsyncAPI 3.0. |
| **Durable pause & resume APIs** | Operate Await correlation stores, timeout sweeps, signed resume verification, and exact-release pinning across deploys. | Durable pause/resume APIs with exact-release pinning, signed resume tokens, and human completion in the Console. |
| **BYOD, managed stores & rotation** | Provision databases/caches, wire least-privilege IAM roles, build dual-active credential rotation, and protect against accidental data deletion. | BYOD out of the box (including the `€0` Free tier) via day-one outbound-TLS Environment config & guided presets, plus optional US & EU Managed PostgreSQL, Managed Redis, Managed Search, and zero-secret Managed DynamoDB (`IAM_GRANT`) add-ons for paid tiers with dual-active rotation and non-destructive `SUSPEND`. |
| **Multi-tenant SaaS & spend** | Build your own customer-attribution indexes, cross-release lookups, and per-customer compute metering. | Optional opaque `X-RunTPF-Customer-Id` header with per-customer Console filtering, cross-release lookup, and per-customer compute spend allocation (shared managed stores remain environment-level). |
| **Ops Console & cost guardrails** | Assemble traces, isolated worker logs, visual status tools, drain-safe rollbacks, and runaway-loop spend caps. | Compiled Blueprint overlays, Typed Run Bench, isolated regional logs, instant drain-safe rollbacks, and Throttle-Not-Bill limits by default. |

### Four technical boundaries worth knowing up front

- **Current execution scope:** Managed hosting executes on AWS today (US East `us-east-2` and EU
  Central `eu-central-1`) for compiled Java 25, TypeScript (Node.js 22), and Python 3.13 TPF
  workloads—not multi-cloud execution or arbitrary Docker containers. The soft launch is an
  invitation-only `€0` Free tier (BYOD-only, no self-serve Stripe checkout yet).
- **Inbound trigger webhooks vs. third-party Await callbacks:** Signed/scoped inbound webhooks
  trigger new pipeline runs directly on `api.runtpf.com`. When resuming a parked `Await` from a
  third-party provider webhook (such as Stripe or GitHub), your BFF still verifies the provider
  signature (such as `Stripe-Signature`), resolves the execution's `correlationId` and
  `resumeToken`, and forwards completion with a `tpf:complete` token.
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
- **Launch on managed hosting:** Join the Free tier waitlist or sign in at
  [app.runtpf.com](https://app.runtpf.com), explore [runtpf.com](https://runtpf.com), or try the
  live hosted Product Video demo at [runtpf.com/demo](https://runtpf.com/demo).
- **Talk with the team:** Join `#runtpf` on [Slack](https://runtpf.com/slack) for managed-hosting
  questions or early-access onboarding.
