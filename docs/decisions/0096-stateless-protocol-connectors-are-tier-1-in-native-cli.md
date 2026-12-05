---
title: Stateless protocol Connectors belong in Tier 1 of the native tpf CLI
status: accepted
---

# ADR-0096: Stateless protocol Connectors belong in Tier 1 of the native `tpf` CLI

## Context

[ADR-0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md) established the
three-tier Connector architecture for polyglot applications executed by the standalone native
`tpf` CLI: built-in Tier-1 Connectors inside `tpf`, Tier-2 custom polyglot Connectors
(`polyglot.connector`), and Tier-3 distributed JVM ecosystem Connector services.

Initially, only `http.client`, `mcp.client`, and `object.ingest` were bundled as Tier-1
Connectors in `pipelineframework-cli`. Other widely used, pure-protocol Connectors — notably
`llm.query`, `embedding.query`, `graphql`, and `google.gmail` — existed only as JVM ecosystem
modules in `pipelineframework-connectors` backed by heavyweight Java libraries (LangChain4j,
SmallRye GraphQL, and `google-api-services-gmail`).

In practice, leaving stateless HTTP/JSON protocol Connectors out of Tier 1 creates friction for
polyglot applications:

1. Non-Java applications (PHP, Python, TypeScript, Go, or non-Quarkus JVM hosts per
   [ADR-0094](./0094-non-quarkus-jvm-frameworks-use-foreign-function-host.md)) have to
   re-implement LLM, embedding, GraphQL, or SaaS REST clients inside Tier-2 custom Connector
   handlers just to run locally or in lean zero-JVM containers.
2. Those apps cannot share the same declarative `pipeline.yaml` provider bindings (such as
   `provider: llm.query` or `provider: graphql`) between `tpf dev`, single-container
   deployments, and distributed Quarkus / TPF Cloud deployments.
3. Because Tier 2 crosses a process boundary, every call incurs an extra loopback HTTP hop,
   HMAC request signing, JSON round-trip, and scoped credential transmission that is
   unnecessary for standard wire protocols.

At the same time, pulling ORM, CDI, JDBC, Netty, LangChain4j, SmallRye, or vendor Java SDK
stacks directly into GraalVM Native Image would bloat native binary size, CI build RAM, and
reflection metadata maintenance.

## Decision

TPF adopts **protocol-vs-framework dependency hygiene** as the durable cut line for Tier-1
Connectors in the native `tpf` CLI, refining Section 4 of
[ADR-0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md) and complementing
[ADR-0040](./0040-portable-connector-contracts.md):

```mermaid
flowchart TD
    New["New or existing Connector capability"] --> Q0{"TPF-owned reusable provider contract?"}
    Q0 -- "No (application-specific)" --> T2["Tier 2 — App-owned polyglot.connector host (or use Tier-1 http.client / mcp.client)"]
    Q0 -- "Yes" --> Q1{"Stateless wire protocol expressible over JDK HttpClient / NIO + Jackson + CanonicalTypeCatalogue?"}
    Q1 -- "Yes" --> T1["Tier 1 — Built-in native tpf Connector"]
    Q1 -- "No" --> Q2{"Tied to JVM ORM, CDI, JDBC, LangChain4j, SmallRye, or heavy Java SDK?"}
    Q2 -- "Yes" --> T3["Tier 3 — Distributed JVM / Quarkus Connector service"]
    Q2 -- "No" --> T2
```

### 1. Tier-1 eligibility rule

Any **TPF-owned, reusable** stateless wire-protocol Connector (one with a canonical provider
contract owned by TPF) that can be implemented cleanly over JDK `HttpClient` or NIO, Jackson,
and `CanonicalTypeCatalogue` — with **no** CDI, ORM/JPA, JDBC, Netty, LangChain4j, SmallRye,
or heavy vendor SDK dependencies — belongs in **Tier 1** of `tpf-cli`.

Application-specific Connectors and tools do **not** enter Tier 1 even when they speak stateless
HTTP/JSON; they remain in **Tier 2** (`polyglot.connector`), or consume a generic Tier-1
Connector such as `http.client` or `mcp.client` when pinned HTTP or MCP suffices.

Accordingly, in addition to `http.client`, `mcp.client`, and `object.ingest`, TPF bundles the
following stateless protocol Connectors directly into `tpf-cli`:

| Tier-1 provider ID | Accepted portability aliases | Wire protocol scope |
| --- | --- | --- |
| `http.client` | — | Generic pinned HTTP / OpenAPI operations ([ADR-0034](./0034-pinned-http-operations-execute-as-ordinary-connector-capabilities.md)). |
| `mcp.client` | — | MCP Streamable HTTP JSON-RPC 2.0 tools. |
| `object.ingest` | `filesystem.objects` | Sandboxed local object read/publish operations. |
| `llm.query` | — | OpenAI-compatible (`/v1/chat/completions`), Ollama (`/api/chat`), and Anthropic (`/v1/messages`) structured-output Queries projected from `CanonicalTypeCatalogue`. |
| `embedding.query` | `embedding.query.ollama` | OpenAI-compatible (`/v1/embeddings`) and Ollama (`/api/embed`) embedding Queries. |
| `graphql` | `graphql.client`, `graphql.smallrye` | GraphQL-over-HTTP Queries (`kind: query`) and idempotent Mutations (`kind: command`). |
| `google.gmail` | `gmail.query` | Read-only Gmail REST API v1 (`list.messages`, `search.messages`, `get.message`) over host-owned OAuth2 bearer tokens. |

Future stateless HTTP/JSON protocol Connectors (including S3-compatible object storage over
SigV4 + `HttpClient`, additional SaaS REST APIs, or vector HTTP APIs) follow the same Tier-1
eligibility rule.

### 2. Required invariants for every Tier-1 Connector

Every Tier-1 Connector bundled in `tpf-cli` adheres to six invariants:

1. **Canonical contract parity:** Uses the canonical provider ID, operation IDs, and canonical
   v3 payload boundaries defined by `pipelineframework-connectors` so `pipeline.yaml` and
   foreign-language steps remain unchanged when graduating from `tpf dev` or single-container
   runtimes to Quarkus or TPF Cloud.
2. **Lazy instantiation:** `TpfLocalDevRuntime` instantiates and starts a Tier-1 provider only
   when referenced by at least one binding in `pipeline.yaml`; idle Tier-1 Connectors incur
   zero runtime memory or startup cost.
3. **Host-owned credential isolation:** API keys, bearer tokens, and OAuth credentials are
   resolved exclusively inside the engine via `ConnectionResolver`
   ([ADR-0021](./0021-host-owned-connector-authentication.md)). They are transmitted only to the
   intended upstream provider (such as Gmail, OpenAI, or Anthropic) over the configured
   transport and never reach foreign function hosts or application step payloads.
4. **Multi-step and multi-binding dispatch:** Standard operation IDs (such as `decide`, `embed`,
   `execute.query`, `execute.mutation`, and `get.message`) support multiple steps and multiple
   bindings in one pipeline by grouping operations per `(operationId, kind, majorVersion)` and
   dispatching per-step canonical types and configuration using
   `ConnectorExecutionContext.stepId()`.
5. **Bounded I/O and fail-closed validation:** Every upstream response enforces a configured
   byte ceiling (`maxResponseBytes`), every input and output `JsonNode` is validated and
   canonicalised against `CanonicalTypeCatalogue`, and Command operations forward
   `CommandDispatchIdentity.providerIdempotencyKey()` when an idempotency header is configured.
6. **Closed-world Native Image hygiene:** Configuration and operation-configuration records are
   explicitly registered in `reachability-metadata.json` and gated by
   `NativeReachabilityMetadataTest` without introducing reflection-heavy third-party frameworks.

### 3. Boundaries that remain Tier 2 and Tier 3

- **Tier 2 (`polyglot.connector`)** remains the right home for application-specific Connectors
  and tools (including bespoke HTTP/JSON adapters not owned by TPF, unless generic `http.client`
  or `mcp.client` suffices), local media or system binaries (such as FFmpeg or native image
  libraries), and proprietary language SDKs that TPF does not own.
- **Tier 3 (JVM ecosystem Connector services)** remains the right home for Connectors tied to
  JVM runtime frameworks — such as `query-jpa`, `query-hibernate-reactive`,
  `vector-store-pgvector`, `llm-query-langchain4j`, `embedding-query-langchain4j`, and
  `graphql-smallrye-connector` — which deploy inside Quarkus applications or dedicated JVM
  Connector hosts.

## Rationale

- **Runtime performance improves rather than degrades:** Active Tier-1 Connectors run
  in-process inside the TPF engine, avoiding loopback HTTP round-trips, HMAC signing, extra
  JSON re-encoding, and cross-process secret transport. Idle Tier-1 Connectors are never
  instantiated.
- **Native-image footprint stays flat:** Pure JDK `HttpClient` + Jackson Connectors add tens of
  kilobytes rather than tens of megabytes and require only trivial record-constructor metadata,
  preserving ~20 ms native startup and lean CI build memory.
- **True write-once polyglot portability:** PHP, Python, TypeScript, and non-Quarkus JVM
  applications author pure business steps and declare standard `llm.query`, `embedding.query`,
  `graphql`, `google.gmail`, `http.client`, `mcp.client`, and `object.ingest` bindings in
  `pipeline.yaml` — eliminating bespoke per-language HTTP client glue while keeping seamless
  promotion to Quarkus / TPF Cloud.

## Consequences

- **`pipelineframework-cli`:** Owns lightweight, GraalVM-native-safe Tier-1 implementations for
  stateless protocol Connectors, shared bounded-HTTP helpers (`DevConnectorHttp`), multi-step
  `stepId` operation dispatch, and native reachability metadata tests.
- **`pipelineframework-connectors`:** Remains the semantic owner of canonical provider IDs,
  operation contracts, and Tier-3 JVM/Quarkus framework adapters (`llm-query-langchain4j`,
  `embedding-query-langchain4j`, `graphql-smallrye-connector`, `query-jpa`, `query-hibernate-reactive`,
  `vector-store-pgvector`).
- **Polyglot applications and demos:** Can declare `llm.query`, `embedding.query`, `graphql`,
  and `google.gmail` directly in `pipeline.yaml` with zero foreign HTTP client code, reserving
  Tier-2 `polyglot.connector` handlers for genuinely app-specific local tools and SDKs.

See [ADR-0021](./0021-host-owned-connector-authentication.md),
[ADR-0034](./0034-pinned-http-operations-execute-as-ordinary-connector-capabilities.md),
[ADR-0040](./0040-portable-connector-contracts.md),
[ADR-0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md), and
[ADR-0094](./0094-non-quarkus-jvm-frameworks-use-foreign-function-host.md).
