# Connector Development and Contribution

Read this reference when building a custom Connector boundary for your own application, packaging a reusable Connector for your organisation, or contributing a Connector to [`The-Pipeline-Framework/pipelineframework-connectors`](https://github.com/The-Pipeline-Framework/pipelineframework-connectors).

A Connector owns external I/O (HTTP, provider SDKs, messaging, object storage, or external service APIs) behind a typed TPF boundary so ordinary business steps stay pure and transport-neutral.

> **Database anti-pattern warning:** Do **not** default to writing a custom database Connector—and treat any Connector that **writes to a database** as a strong anti-pattern until a closer examination proves otherwise. For durable application writes, TPF's **Persistence plugin/aspect** should normally suffice (mapping canonical values to persistence representations/entities without inventing a DB-writing Command Connector). For SQL/relational reads, use the existing **JPA Query Connector** (`query-jpa` / `query-hibernate-reactive`) rather than querying a database directly from a step or building a custom SQL reader. Not every database is SQL (document, graph, vector, or proprietary external stores may still warrant a typed Query or specialised Connector when nothing in the catalogue fits), but always examine Persistence and JPA Query first.

## 1. Choose the lightest Connector tier first

Before creating a new Connector module, check the [Connector Catalogue](/develop/connectors/catalogue) and choose the lightest tier that owns the boundary cleanly:

1. **Tier 1 — Built-in, existing, or imported Connectors (prefer first):** Reuse capabilities already supplied by TPF and `pipelineframework-connectors`—including `http.client` v1 (compiled into the engine and native `tpf` CLI), **JPA Query** (`query-jpa` / `query-hibernate-reactive` for SQL/JPA reads), and imported OpenAPI, GraphQL, or MCP operations (plus catalogue connectors such as object ingest, LLM, embeddings, and pgvector). Zero custom adapter code is required, and credentials stay inside the engine/host via `ConnectionResolver`. (Remember: durable application DB writes belong in the **Persistence aspect**, not a custom Connector.)
2. **Tier 2 — App-owned custom foreign or Spring Connector host:** When an application needs a provider-specific SDK in **TypeScript**, **Python**, **PHP 8.2+**, or **Spring Boot** (`@TpfQueryConnector`, `@TpfCommandConnector`, `@TpfCommandReconciler`), implement a thin Tier-2 Connector host behind the single TPF execution engine (ADR-0092 / ADR-0094).
   - The TPF engine retains full authority over `CommandEffectStore`, `QueryCaptureStore`, `providerIdempotencyKey`, pre-send `CommandRecoveryBinding`, `RETURN_RECORDED` replay, and `AMBIGUOUS` reconciliation.
   - Deploy pure business function hosts and Tier-2 custom Connector hosts in **separate processes/services with distinct HMAC secrets** so pure business logic never sees provider credentials.
3. **Tier 3 — Reusable JVM ecosystem Connectors (`pipelineframework-connectors`):** Build a new reusable JVM Connector module only when no existing catalogue Connector or Persistence aspect fits and the capability should be shared across applications as a Maven artifact, relies on JVM ecosystem libraries (non-SQL stores, enterprise Java SDKs), contributes reusable canonical protocol types or representation providers, or is intended for upstream OSS contribution.

## 2. Respect ownership boundaries

Keep responsibilities cleanly separated across the three owners:

- **Core owners (`pipelineframework-contracts`, `pipelineframework-compiler`, `pipelineframework-runtime`):** SPI contracts, canonical DSL validation, generated adapters, invocation lifecycle, trusted context, Query capture, Command effects, and Await semantics. Do not conceal a missing framework capability inside brittle adapter glue.
- **Connector owner:** Typed provider operations, contributed protocol vocabulary, mappers/representations, provider adapter implementation, supported configuration, build-time discovery/packaging, and connector-level consumer proof.
- **Application / host owner:** Business state and pipeline topology, named connection bindings, credentials, tenant/owner context, endpoint policy, consent, retention choices, approvals, and Command authority. The Connector enforces the supplied authorised scope; a browser- or model-supplied identifier must never grant authority.

## 3. Establish the bounded contract before code

Define the smallest cohesive deliverable before writing adapter code:

- **Operation & provider identity:** Stable operation name, provider identifier, semantic step kind (`query` vs `command`, plus `await:` if completion is deferred via callback/interaction), and cardinality.
- **Typed shapes:** Canonical input/output types, contributed protocol types (if reusable), and explicit mappings/representations. Keep provider SDK/session DTOs inside the adapter rather than leaking them into durable pipeline state.
- **Authority & limits:** Required connection/scope, configuration lifetime (build-time vs runtime), size/pagination budgets, timeout/cancellation behaviour, and classified error/conflict outcomes.
- **Honest durability semantics:** Preserve native Query capture, Command logical effect identity, and Await admission. State explicitly what the provider guarantees under retries, ambiguous outcomes, and concurrent calls—do not claim exactly-once effects from duplicate suppression alone, and never hide extra retrieval, model calls, or private retry loops inside a declared operation.

Pure deterministic transformation or context assembly belongs in an ordinary authored step, not a Connector.

## 4. Build and verify a Tier-3 reusable Connector

When authoring a reusable JVM Connector (internally or for `pipelineframework-connectors`):

1. **Inspect the component seams and closest precedent:**
   - `pipelineframework-contracts`: public SPI and descriptor contracts.
   - `pipelineframework-compiler`: contributed-type discovery, canonical validation, and generated adapters.
   - `pipelineframework-runtime`: provider lifecycle, Query capture, Command effect authority, and Await integration.
   - `pipelineframework-connectors`: closest existing Query, Command, representation-provider, or host-adapter precedent.
2. **Prove it through a compiling consumer:** Provider unit tests alone do not prove build-time discovery, contributed-type resolution, mapping compatibility, or packaging. Add a minimal compiling consumer test/fixture exercising real `pipeline.tpl` (or `pipeline.yaml`) compilation and runtime execution.
3. **Challenge real external-boundary hazards:** Where applicable, test pagination/cardinality, unknown/nullable fields, size/budget limits, timeouts and cancellation, resource cleanup, duplicate or ambiguous Command outcomes (`RETURN_RECORDED` and reconciliation), replay under changed external state, schema evolution, and foreign-scope rejection.
4. **Distinguish fixture evidence from live provider evidence:** Local stub/container tests prove contract mechanics; do not present them as live commercial-provider verification when live integration is required.

## 5. Document and contribute upstream

Community and organisational contributions to [`The-Pipeline-Framework/pipelineframework-connectors`](https://github.com/The-Pipeline-Framework/pipelineframework-connectors) are encouraged:

- Follow the target repository's `AGENTS.md` and contribution guide (isolated Maven local repo `-Dmaven.repo.local="$PWD/.m2/repository"`, no extra Maven profiles, deterministic builds).
- Put user-facing Connector usage, contributed types, configuration, and guarantees in the canonical docs site under `The-Pipeline-Framework/pipelineframework/docs/develop/connectors/` (compose `$tpf-docs-writer` when editing docs; reserve ADRs under `docs/decisions/` for shared ownership or semantic decisions). Keep repository `README.md` focused on artifacts, build commands, and links to canonical docs.
- If a Connector requires a coordinated change in contracts, compiler, or runtime, follow the [cross-repository system-test runbook](https://github.com/The-Pipeline-Framework/pipelineframework/blob/main/docs/evolve/cross-repository-system-tests.md) using matching branch names rather than publishing intermediate snapshots.

Search order: `docs/develop/connectors/`, `docs/develop/polyglot/`, `docs/develop/spring-support.md`, `pipelineframework-connectors` precedent modules, and `docs/evolve/cross-repository-system-tests.md`.
