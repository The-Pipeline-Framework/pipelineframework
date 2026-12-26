# Hosted SaaS architecture & read queries (Single-DB CQRS)

Read this reference when building a web or multi-tenant SaaS application fronted by an
edge/web BFF (such as Cloudflare Workers, Next.js, or a thin server-rendered frontend)
on top of TPF pipelines and a hosted runtime such as RunTPF. Verify exact support against
the application's pinned TPF release (`27.1.1-SNAPSHOT`+ for `@ReadQuery` and hosted read
queries). The RunTPF-specific hosting contracts referenced below — **RunTPF ADR 0012**
(`X-RunTPF-Customer-Id` attribution) and **RunTPF ADR 0013** (hosted read queries) — are
external RunTPF Cloud platform decisions and are distinct from this repository's
`docs/decisions/` ADRs (such as OSS TPF `ADR-0013` and `ADR-0100`).

## Keep OSS TPF tenant-free

The TPF compiler, runtime, and durable coordinator intentionally do **not** define a
built-in "SaaS tenant" primitive. Multi-tenancy belongs at the application boundary:

- The frontend/edge BFF authenticates end users and organizations (for example via WorkOS
  AuthKit or OIDC) and derives an immutable, opaque, non-PII `customerId`
  (`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$` — never raw emails or organization names).
- The BFF attaches that server-derived `customerId` as `X-RunTPF-Customer-Id` for
  hosting-level attribution and passes it explicitly inside typed execution and read-query
  inputs for application-level tenant isolation (`WHERE customer_id = ...`).
- Never trust a browser-supplied tenant/workspace header, hidden field, or query parameter
  without verifying it against the authenticated server session.

## Hard invariant: zero DB credentials in the front-end / BFF

Never put `DATABASE_URL`, Neon/PostgreSQL connection strings, or direct SQL clients into
Cloudflare Workers, Next.js, or other edge/frontend BFFs to serve UI reads or shadow-persist
receipts. Direct DB access from the BFF duplicates SQL schemas, widens credential blast
radius, and creates split-brain state between durable pipelines and UI tables.

Instead, use **single-DB CQRS over one Release ZIP** with process-isolated, least-privilege
runtime modes stamped automatically by the hosting platform:

```text
Edge / Web BFF (0 DB credentials)
  Secrets: ONLY one RunTPF Bearer token ([tpf:execute, tpf:query]) + edge auth/billing secrets

  ├─ Writes / workflows ──► POST /v1/executions     ──► *-worker (persistence_runtime write + app_query_ro) ──► App DB
  └─ UI / Admin reads   ──► POST/GET /v1/queries/*  ──► *-read   (app_query_ro strictly read-only)          ──► App DB
```

- **Write / workflow mode (`*-worker`, `TPF_AWS_DURABLE_PINNED_REST_WORKER=true`):**
  Runs durable `pipeline.tpl` workflows and zero-ORM SQL persistence (ADR-0100) using the
  autowired write binding (`application-db.persistence_runtime`). Serves `/pipeline/worker/*`
  and must suppress `/app/queries/*` with `404` (verify this route suppression explicitly
  against your pinned runtime version; see step 7 below).
- **Read-only query mode (`*-read`, `PIPELINE_HOST_READ_ONLY=true` / `pipeline.host.read-only=true`):**
  Boots the **same** Release ZIP while skipping durable worker and write-persistence
  bootstrap, auto-hydrating the single read-only Postgres binding (`application-db.app_query_ro`)
  into Quarkus's datasource. Serves `/app/queries/*` and returns `404` on `/pipeline/worker/*`.
- **Avoid half-migrated CQRS:** When adopting hosted read queries, move **both** the write
  path (into the TPF pipeline over `persistence_runtime`) and the read path (into
  `@ReadQuery` over `app_query_ro`) together, and delete any direct SQL client or
  `DATABASE_URL` secret from the BFF. Migrating reads while leaving writes in the BFF
  produces empty or divergent views.

## Authoring `@ReadQuery` endpoints (RunTPF ADR 0013)

Keep read handlers inside the same Maven/TPF application alongside the pipeline so the
compiler projects one unified contract with zero hand-written JSON Schema:

1. **Annotate read-only Quarkus JAX-RS endpoints** with
   `@org.pipelineframework.annotation.ReadQuery("<query-id>")` where `<query-id>` matches
   `^[a-z][a-z0-9-]{1,63}$`, mapped at exact `@Path("/app/queries/<query-id>")`.
   - Prefer `@POST` with typed JSON filter/pagination request records.
   - Use `@GET` only for scalar `@QueryParam` inputs.
2. **Enforce read-query request authentication:** Depend on
   `io.tpfcloud:runtpf-read-query-guard` (enforces `v1-query` HMAC-SHA256 verification on
   `/app/queries/*` automatically when `pipeline.host.read-only=true`, and acts as a no-op
   otherwise; disable in local dev only via `runtpf.read-query-guard.enabled=false`).
   Because the guard is a no-op outside read-only mode, write-worker protection against
   unauthenticated `/app/queries/*` calls depends on the pinned runtime suppressing
   `/app/queries/*` with `404` in worker mode **and** keeping the write worker behind
   platform-managed IAM/ingress isolation (never directly exposed to untrusted callers).
3. **Verify generated metadata:** Compiling emits `META-INF/pipeline/read-queries.json`
   (schema v1, Draft 2020-12 / OpenAPI 3.1). Verify the descriptor is emitted and identical
   across release entries.
4. **Tolerate absent write-only config in read-only mode:** In `PIPELINE_HOST_READ_ONLY=true`,
   write-only bindings and third-party API secrets may be absent. Keep read-mode startup
   free of eager write-only initializers.
5. **Respect hosted read bounds:**
   - Strictly read-only SQL (`SELECT`) against `app_query_ro`, always scoped by explicit
     tenant/workspace parameters (`WHERE customer_id = ...`).
   - Paginated responses `<= 256 KB`, request bodies `<= 16 KB`, indexed SQL well under
     the `10s` hard ceiling.
6. **Generate typed BFF clients:** Once deployed, regenerate frontend/BFF types directly
   from `GET /v1/openapi.json` (for example with `openapi-typescript`), which projects both
   `/v1/executions` and `/v1/queries/{queryId}` automatically.
7. **Verify both runtime modes locally against your pinned runtime (security gate):**
   - `pipeline.host.read-only=true`: confirms `/app/queries/*` requires valid
     `ReadQueryGuardFilter` HMAC signatures (rejecting unsigned requests) and returns `404`
     on `/pipeline/worker/*`.
   - `TPF_AWS_DURABLE_PINNED_REST_WORKER=true`: confirms `/pipeline/worker/*` is served
     and `/app/queries/*` returns `404` (required before relying on `runtpf-read-query-guard`
     being a no-op outside read-only mode).

## The 3-Console Split (no overlap, no security leaks)

When building a multi-tenant SaaS on TPF + a hosted runtime, keep three distinct consoles
strictly separated by audience, credentials, and responsibility:

| Console | Audience & Auth | Owns | Must NEVER contain |
| --- | --- | --- | --- |
| **1. Hosting / Runtime Tenant Console** (e.g. RunTPF Console) | Product engineering & infra operators (platform auth) | Compiled Pipeline Blueprint, Typed Run Bench, Releases, Deployments, Logs/Retries, Managed Dependencies, App Config/Secrets, API Tokens, `?customerId=` cross-release execution lookup, per-customer allocated compute spend | End-customer UI or SaaS product billing |
| **2. SaaS Customer Console** (product domain, thin edge BFF) | End-customers (WorkOS AuthKit / OIDC, pinned to 1 workspace) | End-customer domain UX (`POST /v1/executions`, `POST/GET /v1/queries/*`), workspace onboarding & repo/resource config, customer-facing commercial billing (Checkout / Customer Portal / signed webhooks) | Hosting console links, `/admin` links, cross-workspace data, raw execution logs, or compute spend/margin figures |
| **3. SaaS Platform Admin Console** (`/admin` on the SaaS) | Internal SaaS operators ONLY (separate fail-closed `PLATFORM_ADMIN` credential) | Customer directory & workspace provisioning, non-destructive standing toggles (`ACTIVE` ↔ `SUSPENDED` + audit), deep-links to Hosting Console `?customerId=...` for infra debugging, exact minor-unit reconciliation of allocated hosting compute spend vs. SaaS subscription revenue | Customer session access (must return `403` when unconfigured or called by any customer session, including `/admin/login` and JSON exports), hosting provider wholesale COGS, or silent data `PURGE` |

- **Never rebuild pipeline ops inside the SaaS app:** Do not build generic execution
  debuggers, raw payload benches, release badges, or Await admin tools in the Customer
  Console when the hosting console already provides them for operators.
- **Never call `GET /v1/executions` for end-user history:** Treat Data-Plane execution
  endpoints as write/command submission (`POST /v1/executions`, `Prefer: wait=...`, plus
  workspace-scoped async status/result fallback on `202 Accepted`). Serve end-user
  history from domain read-models via `@ReadQuery` (`POST/GET /v1/queries/{queryId}`).

## Hardening checklist for multi-tenant SaaS BFFs

- **Identity & session isolation:**
  - Pin every customer session cryptographically to its authorized `customerId`
    (`boundCustomerId`). Return `403` on cross-workspace actions and `404` on
    cross-workspace detail reads.
  - Disable open-access fallbacks whenever an external IdP (e.g. WorkOS AuthKit) is
    configured; fail closed `503` on partial/weak auth config.
  - For AuthKit/OIDC, configure and verify all three distinct application URLs (Redirect
    URI, public Sign-out URI such as `/signed-out`, and SDK-backed Initiate login URI),
    use CSRF-protected `POST /logout` + `Clear-Site-Data`, preserve stable session-bound
    CSRF tokens across transparent JWT refresh, and apply session-refresh / CSP headers on
    denied `403` HTML pages as well as `200` pages.
- **Commercial billing & webhook integrity:**
  - Verify webhooks with constant-time Web Crypto HMAC-SHA256 + replay tolerance over a
    bounded streaming body read (reject oversized bodies `413` before buffering).
  - Enforce event-ID idempotency, atomic SQL event ordering (`event.created`), and
    terminal canceled-plan monotonicity so delayed or concurrent webhooks can never
    restore a canceled subscription.
  - Prevent duplicate subscriptions across concurrent browser tabs: reject checkout with
    `409` when an active/open subscription exists, and persist a single pending-checkout
    idempotency key + saved checkout URL per workspace.
  - Use exact integer minor units (`cents`) everywhere — never IEEE-754 float64 USD. For
    annual or multi-month prices, store unrounded unit amounts + billing interval,
    multiply `unitAmountCents * seatQuantity` first, and round the final monthly total
    once. Enforce currency matching (never silently subtract foreign currencies as USD).
  - Keep cancellation non-destructive: zero monthly revenue without silently mutating
    workspace `standing` or purging customer records.
- **Browser CSP & migrations:**
  - Keep strict nonce-based CSP and Fetch Metadata filtering on browser routes (exempting
    HMAC-verified server-to-server webhook endpoints). When a `POST` form redirects to
    external Checkout, Billing Portal, or IdP logout hosts, scope CSP `form-action` to
    those exact origins only on the pages that need them (`form-action 'self'` everywhere
    else).
  - Load and execute the actual checked-in SQL migration files in integration tests rather
    than duplicating DDL strings.
