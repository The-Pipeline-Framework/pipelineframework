---
name: tpf-authoring
description: Design, author, or migrate applications built with The Pipeline Framework (TPF). Use for The Pipeline Language (pipeline.tpl), pipeline.yaml, canonical types, pure inline expressions, parallel/join, authored services/operators, mappings, deployment shape, and application architecture; not for maintaining TPF compiler/runtime internals.
---

# TPF authoring

Use this Skill as the architectural prior for TPF application work. It prevents ordinary Java, Spring, Express/FastAPI/Laravel/Symfony, repository, queue-worker (Celery/BullMQ/Messenger), and workflow-engine patterns from displacing a TPF mechanism that already owns the job. This is not API documentation, a support matrix, or guidance for maintaining TPF itself.

This Skill defines architectural priors. Evidence for syntax or capability must match the application's exact pinned TPF release. Verify release support before inventing an application workaround.

## The TPF shape

TPF is a functional core with a framework-owned imperative shell:

- Authored services are small typed transformations by default; trivial projections, guards, union routing, and `await` completion projectors should be authored as pure inline expressions in `.tpl` (ADR-0097) rather than boilerplate micro-services.
- `pipeline.tpl` (The Pipeline Language, lowering to canonical v3 alongside `pipeline.yaml`, ADR-0096) and canonical types own flow shape, branching (`match`), concurrency (`parallel`/`join`, ADR-0098), composition, cardinality (`*`), and supported I/O shells.
- The compiler validates the model and generates adapters, routing, metadata, and runtime boundaries.
- Connector/provider setup, suspension, durability, replay, retries, telemetry, and placement stay around the authored function.

```text
known execution-local data         -> carry immutably through typed pipeline state
large immutable content            -> PayloadReference / representation
trivial projection / guard / route -> pure inline expression in .tpl (ADR-0097)
independent pure / Query reads     -> structured parallel / join in .tpl (unary, single-segment; no Commands; ADR-0098)
fresh external observation         -> Query
external side effect               -> Command
deferred external completion       -> await modifier on the initiating operation
orthogonal persistence/history     -> plugin + `and <plugin>` (or persistence aspect in YAML)
UI / BFF read-only queries         -> `@ReadQuery("<query-id>")` + `PIPELINE_HOST_READ_ONLY=true` (single-DB CQRS)
pipeline-result replay             -> generic cache
external-observation replay        -> Query capture
external-effect authority          -> CommandEffectStore
distributed business consistency   -> typed checkpoints + idempotent handoff + compensation
branching                          -> typed unions + `match` (or `accepts` in YAML)
one input to many outputs          -> `*` stream transition (`ONE_TO_MANY`)
local composition                  -> `pipeline <Type> using <child>` (nested pipeline)
reusable packaged composition      -> Block (`use block ns/name` + `bind <cap> to <conn>`)
capability distribution            -> Expansion package
typed iteration / agentic looping  -> `pipeline <Type> using self` (bounded self-call)
Node/TS, Python, PHP, or Spring    -> thin Foreign Function Host behind the single TPF engine (ADR-0092 / ADR-0094)
custom polyglot / Spring Connector -> Tier-2 Connector Host (isolated process & HMAC secret from pure functions)
```

Do not introduce repositories/services/providers as architectural seams merely because implementation APIs exist. In TPF applications, first express persistence, Queries, Commands, pure inline projections/guards/routing, `parallel`/`join`, nested pipelines and other execution semantics in `pipeline.tpl` (or `pipeline.yaml` when targeting an older pinned release). Application code should implement domain transformations and adapters behind those compiler-owned boundaries.

Prefer **The Pipeline Language (`pipeline.tpl`)** as the default authoring surface for new pipelines and Blocks whenever the pinned TPF release supports it: use `<verb> <InputType>[*]`, parentheses `(key = value)` strictly for parameters, conventional Java service discovery, `using <capability>/<operation>@<version>` for dotted Block capabilities, `plugin` + `and <plugin>` (never `before`/`after`). Keep `blocks.json` in its existing format. `pipeline.yaml` (DSL v3) remains fully supported as the canonical interchange format and shares `pipeline.idl.json`.

These are different jobs with different authorities. Do not collapse them into an application registry.

## Author the functional core

For a step with a Java-bound input or output, name a pure Java service `Process<Verb><Noun>Service` in the declared module package. `parse ByodS3Invocation` resolves to `ProcessParseByodS3InvocationService`. Use `bind <TypeOrSymbol> = java <FQCN>` for explicit binding overrides.

The step input should contain what the decision needs. The service transforms it; it does not rediscover known data, open storage, call a model, perform the external effect, update a workflow row, or select a runtime.

```java
record ApprovedPayment(PaymentState payment, ApprovalId approvalId) {}

final class BuildReceipt implements ReactiveService<ApprovedPayment, Receipt> {
    public Uni<Receipt> process(ApprovedPayment input) {
        return Uni.createFrom().item(receiptFrom(input));
    }
}
```

Do not inject repositories, connector clients, object stores, materializers, workflow registries, retry ledgers, or LLM clients into authored steps unless current TPF capabilities have been searched and a genuine gap is proven. If the pipeline already knows a fact, carry it. Query is only for a new/current/historical observation.

## Choose the authored shape before code

- One input -> one result is `ONE_TO_ONE`; one input -> stream is `ONE_TO_MANY`; stream -> one result is `MANY_TO_ONE`; stream -> stream is `MANY_TO_MANY`.
- Put cardinality in pipeline topology. Do not hide a stream boundary inside an arbitrary `List`, TypeScript array, Python list, or PHP array merely because in-memory collections are convenient.
- Prefer reactive or incremental streaming shapes (`Multi`, `Flux`, async generators, `Iterator`, PHP `Generator`) for async work and end-to-end backpressure. Use an explicit blocking shape when the underlying library is synchronous; list forms materialize, while iterator/generator shapes stay incremental.
- Use an ordinary service for an application transformation. Use an operator when a reusable/delegated execution unit owns its own model or genuinely needs an independently selectable boundary. A helper method or one application's policy is not an operator.
- Query and Command are semantic I/O boundaries, not operator variants. `await:` is an orthogonal
  deferred-completion modifier on an ordinary authored operation, not a standalone step kind.
- Use `ONE_TO_MANY` for one-input-to-stream cardinality. Do not call that shape an Expansion; compatibility code may still parse the historical uppercase `EXPANSION` token.
- A Block is a compile-time dependency containing reusable pipeline definitions. The application still owns connector bindings and Command authority.
- An Expansion is a versioned distribution package of related Blocks, Connectors, and supporting assets. It does not introduce a runtime step kind or transfer application-owned bindings and authority into the package.
- Repeated fields are value shape, not stream/cardinality semantics. Use unions and `accepts` for compiler-known branch applicability, not `instanceof` or ad-hoc language switch dispatch.
- Within each pipeline definition, resolve aliases, unions and `accepts` to concrete canonical types. Each type may have at most one ordinary consumer and one self-call continuation. Operations and calls to other definitions share the ordinary-consumer namespace; calls to the enclosing definition share the continuation namespace. Overlap is forbidden within either namespace, but permitted between them. Reuse in separate definitions is independent.
- Express bounded recursion as a LOCAL unary pipeline step with `pipeline: self`, including at the root. The enclosing nested definition’s name is equivalent. Self-calls return through remaining caller steps; they still require compatible boundaries and valid ordered routing. Do not use the removed definition-level `recur` declaration. Verify support in the pinned release.
- A later ordinary operation needing different authority or behaviour should consume a distinct canonical type. Do not introduce a nominal wrapper merely to distinguish a self-call from the ordinary consumer of the same type.
- Put nested Await on the meaningful initiating operation inside a LOCAL unary invocation chain, not on the pipeline invocation. The runtime resumes the child and returns through caller steps; the owning root retains terminal publication.
- Keep Await request state, external evidence and final output explicit. Project the final value deterministically from retained inputs. Coordination owns admission, fencing and recovery, while the typed runtime owns conversion and projection. This ownership holds when roles share a process. Verify the pinned release before selecting independently packaged workers. See [Await architecture](../../../docs/architecture/await-boundaries.md).
- Do not add an identity service merely to attach `await:` or a plugin. An authored operation should produce a meaningful new value; a plugin observes a value without changing it, while `await:` decorates the operation that initiates deferred completion. If current compiler support leaves no honest operation to decorate, record the missing authoring capability instead of inventing a pass-through business step.

Read [authoring-model.md](references/authoring-model.md) for types, operators, cardinality, backpressure, unions, nested pipelines, recursion, failure channels, or tests.

## Keep value identities separate

```text
canonical pipeline value
    != necessarily authored Java representation
    != necessarily persistence representation
    != necessarily wire representation
```

A `Path` can be a local representation of canonical `payload_ref`; it should not leak into durable state. `java:` binds the Java execution type. A type's `mappings:` describes a named external representation for a consumer. A representation provider may generate the boundary. Connector mappers adapt admission/publication. None of these declarations automatically defines wire identity.

Inspect representation-provider support before adding glue, changing canonical types to suit a local API, or carrying ORM entities, provider DTOs, `Path`, bytes, or storage locations through the pipeline. Core TPF persistence (`persistence-plugin`, ADR-0100) is zero-ORM: canonical immutable Java `record`s with an `id` component persist directly via compile-time-generated `SnapshotSqlAdapter<T>` beans and `META-INF/pipeline/sql/*.sql` DDL (use lightweight `@SnapshotTable`/`@SnapshotId`/`@SnapshotColumn` + `ColumnCodec<T, S>` only when overriding defaults, never `@Entity` / Hibernate).

Read [representations-and-runtime-mappings.md](references/representations-and-runtime-mappings.md) for Java bindings, mappers, persistence/file representations, object ingest/publish, materialization, or wire/local/durable identity.

## Keep execution, configuration, and placement explicit

Connector operation configuration selects one capability; it must not become a second pipeline language. Prefer generated/framework boundaries over generic executors, service locators, provider factories, or application glue.

```text
portable semantic choice      -> pipeline.tpl (or pipeline.yaml) / canonical types
generated contract or adapter -> build-time configuration, then rebuild
framework policy/provider     -> runtime or deployment configuration
dynamic business fact         -> typed pipeline input
```

Do not inject settings registries into authored steps. Telemetry boundary metadata and available instrumentation are build-produced; enablement, exporters, backends, and operational thresholds are runtime/deployment concerns.

### Hosted App Config & Secrets (MicroProfile Config — never `System.getenv()`)

Hosted RunTPF / AWS Durable REST workers (`pipelineframework-runtime-aws`) materialize Console-managed App Config and Secrets from version-pinned SSM parameters directly into **MicroProfile Config** (`SmallRye Config`) at startup — never into OS process environment variables and with zero AWS Lambda Layers. Read them in one line via MicroProfile Config:

```java
@ConfigProperty(name = "OPENAI_API_KEY") String apiKey; // or ConfigProvider.getConfig().getValue("OPENAI_API_KEY", String.class)
```

- **Do NOT call `System.getenv(...)` for hosted App Config or Secrets.** It will silently return `null` on RunTPF workers because App Config and Secrets are loaded into MicroProfile Config, not OS environment variables.
- Keys support normalized lookup (`OPENAI_API_KEY` or `openai.api.key` / `openai.api-key`) and preserve literal `${...}` characters without SmallRye expression expansion.
- Standard worker builds depending on `pipelineframework` + `pipelineframework-runtime-aws` + `quarkus-amazon-lambda-http` include the config factory automatically and fail closed at startup if bound parameters cannot be resolved.

Start with the simplest supported deployment shape. Add runtime/deployment separation only for a real isolation, scaling, security, failure, or ownership need. Runtime layout describes logical placement. Maven builds the deployable artifacts and transport governs calls across boundaries. On releases supporting inline layout, a standalone `via rest on function` TPL application defaults to monolith placement. Use `runtime (layout = monolith)` to state that default or an external `pipeline.runtime.yaml` for deployment overrides. Require the TPF-generated `PipelineRunFunctionHandler` for the application Lambda entry point.

- Read [execution-and-replay.md](references/execution-and-replay.md) for Query/Command/Await, connectors, aspects, persistence/cache/capture/effects, resilience, retry/DLQ, or checkpoint handoff.
- Read [connector-development.md](references/connector-development.md) when building a custom Tier-2 foreign/Spring Connector host, packaging a reusable Tier-3 JVM Connector, or contributing a Connector to `pipelineframework-connectors`.
- Read [deployment-and-packaging.md](references/deployment-and-packaging.md) for configuration lifetime, telemetry, runtime placement, transport/platform, generated artifacts, bootstrap, testing, or single-unit packaging.
- Read [hosted-saas-and-read-queries.md](references/hosted-saas-and-read-queries.md) for hosted single-DB CQRS (`@ReadQuery` / `/v1/queries/*`), zero-DB-credentials edge BFFs, and the 3-Console Split for multi-tenant SaaS applications.
- Read [verification.md](references/verification.md) for requirements-first verification, contract-surprise probing, economic test selection, and zero-credit local security passes.

## Author polyglot and Spring Boot hosts cleanly

TPF runs **one canonical execution engine** — the standalone native `tpf` CLI (`tpf generate`, `tpf dev`) for JVM-free local development and crash-safe disk recovery, and Quarkus + `QueueAsyncCoordinator` in production — and invokes thin, authenticated Foreign Function & Connector Hosts over HTTPS + HMAC-SHA256 + canonical JSON/NDJSON ([ADR-0092](/decisions/0092-polyglot-java-execution-engine-and-foreign-function-host), [ADR-0094](/decisions/0094-non-quarkus-jvm-frameworks-use-foreign-function-host)).

- **Same canonical contract, idiomatic host code:** Author plain typed business functions in Node/TypeScript (`async function` / `async function*`), Python (`def` / `Iterator` generators), PHP 8.2+ (`final readonly` classes, `FunctionHandlers`, `Generator`), or Spring Boot (`@TpfFunction` on ordinary `@Service` beans via `pipelineframework-spring-host-starter`, with zero Quarkus, Vert.x, or Mutiny dependencies). All four cardinalities (`ONE_TO_ONE`, `ONE_TO_MANY`, `MANY_TO_ONE`, and full-duplex `MANY_TO_MANY`) run behind the single TPF engine and may be mixed across languages and frameworks in one `pipeline.tpl` (or `pipeline.yaml`).
- **Never re-host the execution engine:** Do not rebuild graph sequencing, retry loops, Await stores, or effect ledgers inside Node, Python, PHP, or Spring Boot. The legacy `pipelineframework-runtime-spring` adapter and `-Apipeline.codegen.rendererProfile=spring` compiler renderers are retired.
- **Exact numeric fidelity across languages:** Preserve canonical `int64` and `decimal` precision without IEEE-754 float64 coercion (`bigint` + exact decimal strings via `JSON.rawJSON` in TypeScript/Node 22+, `int` + `decimal.Decimal` in Python, 64-bit `int` + exact base-10 decimal `string` via raw JSON tokens in PHP 8.2+, `long` + `BigDecimal` in Java/Spring).
- **Use the three-tier Connector boundary:** Prefer Tier 1 built-in pinned Connectors (`http.client` v1 — credentials stay inside the engine), use Tier 2 custom foreign/Spring Connector hosts (`@TpfQueryConnector`, `@TpfCommandConnector`, `@TpfCommandReconciler` or TS/Python/PHP handlers) only for provider-specific SDKs while letting the engine retain `CommandEffectStore`, `QueryCaptureStore`, `providerIdempotencyKey`, and `ConnectionResolver`, and reserve Tier 3 for distributed JVM ecosystem Connector services (JPA, pgvector, enterprise Java SDKs).
- **Enforce strict secret isolation:** Pure business functions never receive provider credentials, resolved connections, or durable stores. Deploy pure function hosts and Tier-2 custom Connector hosts in separate processes/services with distinct HMAC secrets in production.

## Author conversation context deliberately

For an LLM Query that needs earlier dialogue, use the
[conversation context authoring walkthrough](/develop/connectors/conversation-context). The LLM Query has no
cross-request memory; the conversation-context connector contributes values and a pure selector, not a
transcript store, SQL schema, storage fallback, or automatic model input.

1. Decide which admitted owner and agent turns become durable application records. Define stable event IDs,
   tenant/owner/conversation scope, provenance, ordering, retention and erasure. Derive scope from a trusted
   host or application value, never from model output.
2. If durable recall is needed, map the accepted canonical value through a selected TPF persistence aspect
   to an application-owned store using zero-ORM SQL snapshots (ADR-0100: immutable `record`s or flat `@SnapshotTable`
   types with deterministic IDs computed at construction/mapping time, persisted via default `ReactiveSqlPersistenceProvider`
   on PostgreSQL or explicitly offloaded `JdbcSqlPersistenceProvider` on embedded H2 / virtual threads). Manage
   production schemas with Flyway/Liquibase from `META-INF/pipeline/sql/*.sql` (`persistence.schema.auto-create=true`
   for dev/test only).
3. Implement a finite, authorised application Query over earlier turns (plain JDBC `DataSource` or Vert.x `Pool` over
   the quoted `snake_case` snapshot table, or `query-jpa` only when reading a legacy JPA database). Within that Query, supply eligible
   candidates and explicit window, overhead, output and entry-size budgets to `ContextAssembler`; handle
   cannot-fit and skipped entries. Put selected history in a typed input field for the next one-turn LLM Query.
   The portable `ConversationTurn` and page types are optional contracts, not mandatory JPA entities.
4. Tell the model how to treat current text, corrections and provenance, but keep history untrusted and
   non-authoritative. Validate proposals and retain approval and Command authority outside the model.
5. Check compile-time mappings, bindings and aspect targets; then test restart, duplicates, owner isolation,
   ordering, budget limits, erasure and a later-turn correction with the actual model. Compilation cannot
   prove runtime authorisation, retention compliance, exact token use or model recall.

For current authoring journeys, prefer the [Connector](/develop/connectors/), [Block](/develop/blocks/),
[Expansion](/develop/expansions/), [Polyglot Development](/develop/polyglot/),
[Spring Boot Integration](/develop/spring-support), and [experimental OAuth connection](/develop/oauth-connections/)
Guides over reconstructing a contract from implementation classes.

When an OpenAPI Command completes through a provider callback, use the imported callback identity
from [Import OpenAPI operations](/develop/connectors/openapi-import) in that Command's native
`await:` declaration. Keep the immediate provider acknowledgement, callback input, and final
projected output as separate types. Do not create a second Await step, accept an arbitrary callback
URL from business input, or move callback authentication and admission into an authored service.

OpenAPI mapping must fail the build by default when no valid mapping exists. Guide authors towards
one of three explicit choices: deterministic `options.fields`, a curated representation and
`Mapper`, or an authored runtime LLM Query that performs the mapping. Never imply that the importer
silently invokes a model. The runtime choice adds an expensive model call for every item that
crosses the step; describe it as useful for local or staging experimentation and as
something to replace with deterministic mapping in a stable production Pipeline.

When authoring that runtime choice, use a wire-shaped canonical type that maps directly at the
imported HTTP boundary, then place the LLM Query before or after it to translate to or from the
application's stable business type. This keeps the model call as an explicit typed Pipeline step;
do not claim that it repairs an unresolved representation mapping inside the HTTP provider.

Retain the existing OpenAPI representation-mapper Block as a possible future authoring optimisation,
not as today's usable fallback. The OpenAPI Maven goals do not invoke it or surface its terminal
value; do not promise a Maven report, CLI, review UI, or ready-made host that does not exist.

GraphQL's packaged agent is a separate, deliberately runtime use of LLM-backed argument mapping. It
may ask its LLM Query to select a pinned operation and produce `operationKey` plus `variablesJson`
on each agent turn. The proposal is validated and invoked during the running agent loop, so its
per-turn model cost is part of the application's chosen agentic behaviour.

Do not load every reference. Search `docs/architecture/` for meaning, `docs/develop/` for authoring, and `docs/deploy/` for runtime mechanics, then the relevant compiler/runtime code and focused tests. `docs/decisions/` is not general application-authoring documentation; consult the relevant decision records only when an authoring change affects semantic ownership, identity, or a durable contract. Examples prove compatibility, but may contain historical or application-specific residue.

## Repository reconnaissance

Use the GitNexus `tpf` group as the first-pass structural index when evidence may cross TPF repositories. Query the
specific owning repository when the boundary is already known.

- Use natural-language `query` to locate candidate symbols or implementations.
- Once candidates are known, prefer structural operations such as symbol context, implementations, callers/callees, imports, impact analysis, or targeted graph traversal.
- Do not repeatedly reformulate abstract natural-language searches when results are noisy; narrow to concrete symbols and traverse from them.
- For new functionality, search for the closest existing TPF precedent before designing a new pattern.
- Treat GitNexus relationships as structural evidence, not as authority for TPF semantics. DI, interfaces, generated code, reflection, and other dynamic boundaries may make graph results incomplete.
- GitNexus represents indexed canonical `main` branches. Inspect the current worktree directly for unmerged or
  uncommitted changes, and never edit the managed index clones.

The Skill remains the architectural prior.

Confirm the application's exact pinned TPF release before relying on a capability. Choose the smallest matching-release evidence that resolves the question. For declared shape, use the compiler and inspect the relevant generated contract when needed. For runtime behavior, use a focused test or reproduction. Consult matching docs or source for questions those checks leave open. If evidence is unavailable, record the gap.

Implementation classes prove capability; they do not define application architecture. Prefer canonical authoring docs/ADRs/DSL examples for design.

## Make the product runnable early

1. Define one observable user outcome and a meaningful failure case. Sketch the complete journey from entry point to visible result in `pipeline.tpl` (or `pipeline.yaml` on older pinned releases) and canonical types. Identify the data, observations, effects, inline projections/guards/routing, `parallel`/`join` concurrency, and suspension, then choose their TPF boundaries.
2. Use the pinned TPF release and load only the relevant reference. Compile the authored shape and probe the hardest uncertain behavior early. When the evidence answers the question, continue building. Isolate confirmed framework gaps in a focused reproduction and keep building the parts that can proceed independently.
3. Connect the whole journey with the smallest authored code (Java services/operators for Quarkus-native steps, or thin `@TpfFunction` / TypeScript / Python / PHP foreign host handlers) and supported local bindings. For non-JVM polyglot slices, `tpf generate --lang <typescript|python|php>` plus `tpf dev` delivers a runnable, crash-testable vertical slice immediately with no JDK, Maven, or Quarkus scaffold required. Put a runnable version in front of the user as soon as they can exercise the flow. Label fixture bindings, known defects and pending acceptance checks so early feedback is grounded in what actually runs.
4. Identify required deployment bindings and their owners early. Apply [verification.md](references/verification.md) during authoring — derive tests from requirements and contracts (probing contract surprises and final authoritative state rather than mirroring code), run zero-credit local security checks on changed trust boundaries, and run every applicable acceptance gate on the integrated slice, including full verification, packaging and hosted verification where required. Reuse evidence that still applies to the current inputs. Acceptance and release require all applicable gates to pass.

For example, let a developer run a ready feature node, see its result and retry using the same receipt. Connect the typed Query, Command, Await and persistence aspect with local bindings. Probe nested Await continuation early if it is uncertain on the pinned Runtime. Run the full suite, PostgreSQL receipt proof and applicable package checks once the journey is connected.

## Common wrong-but-normal architecture

```text
repository.find(id)                          vs carry the already-known typed fact
service injects filesystem/S3/materializer   vs PayloadReference + generated representation boundary
service calls LLM                            vs Query with typed input/output and capture
service sends email/payment/archive          vs Command with stable logical effect identity
mutable workflow registry                    vs typed flow + distinct durability/replay/effect/Await stores
hand-written Lambda RequestHandler (banned)  vs TPF-generated PipelineRunFunctionHandler
System.getenv("API_KEY") in hosted worker    vs @ConfigProperty / ConfigProvider (MicroProfile Config)
DATABASE_URL / SQL client in frontend BFF    vs 0 DB creds in BFF: POST /v1/executions (persistence_runtime) + @ReadQuery /v1/queries/* (app_query_ro)
durable pipeline execution abused for reads  vs @ReadQuery("<query-id>") on PIPELINE_HOST_READ_ONLY=true (META-INF/pipeline/read-queries.json)
rebuilding pipeline ops/blueprint UI in app  vs 3-Console Split (Hosting Console / Customer Console / fail-closed /admin)
browser-echoed tenant/customer ID trusted    vs server-derived opaque customerId pinned in X-RunTPF-Customer-Id + typed input
mutable @ApplicationScoped context or vault  vs immutable typed pipeline records and narrow stateless I/O ports
record toString() exposes secrets             vs redacted toString() for secret-bearing records
Java instanceof/switch branching             vs unions + accepts + compiler-known routing
generic executor/service locator              vs ordinary service, operator, or nested pipeline as intended
List used to conceal streaming                vs explicit cardinality + matching reactive/blocking contract
Path/ORM entity/provider DTO in durable state vs canonical value + flat SQL snapshot / local / wire representation
mutable @Entity + @PrePersist for persistence vs immutable record (or @SnapshotTable) + deterministic ID + SnapshotSqlAdapter (ADR-0100)
retry variants in every happy-path type       vs typed failure plus runtime retry or separate redrive entrypoint
browser/model echoes trusted context          vs framework combines trusted state with untrusted observation
connector config sequences business logic     vs pipeline.tpl / pipeline.yaml owns flow; connector config selects capability
boilerplate service for trivial projection    vs pure inline expression / guard / route in pipeline.tpl (ADR-0097)
manual CompletableFuture/Uni fan-out glue     vs structured parallel / join in pipeline.tpl (ADR-0098)
layout flag assumed to create JARs             vs align runtime layout with the intended build topology
re-hosting TPF engine in Spring/Node/Py/PHP  vs single TPF engine + thin Foreign Function Host (ADR-0092 / ADR-0094)
function host shares process/secret w/ Tier-2 vs separate hosts and HMAC secrets; pure functions stay credential-free
IEEE-754 float64 number for int64 or decimal  vs exact bigint/int/long and exact decimal string/Decimal/BigDecimal
```

## Migrate ownership, not just files

When TPF gains a native boundary, remove the application glue, registry, client, dispatch/retry code, duplicated configuration, and obsolete tests whose responsibility it replaces. A migration that only adds files and deletes nothing may be installing a second architecture.

Do not overfit. TPF is not mandatory for simple local code; existing controllers, JPA, Kafka, Spring/Quarkus code, and monoliths can remain. Do not turn every method into a step or add a framework abstraction for one application's policy. Keep portable semantics separate from provider/runtime configuration and verify current release support.

## Final self-check

- What can the user run end to end now, and what defects or acceptance checks are still open?
- Did every applicable acceptance gate pass on the integrated change before claiming completion?
- Did I verify requirements and contract surprises (limits, ordering, precision, error classification, ambiguous completion, concurrency) against final authoritative state rather than mirroring the implementation?
- For changed trust boundaries, auth, secrets, external I/O, or scripts, did I run a zero-credit local security pass (e.g. `opengrep`/`osv-scanner` plus bounded trust-boundary inspection)?
- Did I introduce hidden I/O into an authored step?
- Did I query data the pipeline already knew?
- Did I confuse result replay, observation replay, persistence, and effect authority?
- Did I make large payloads durable as raw application state rather than references?
- Did I use Java routing where TPF already knows the type branch?
- Did I introduce provider/runtime detail into portable pipeline semantics?
- Did I trust model/browser input to echo authoritative context?
- Did I put database URLs or direct SQL clients in a frontend/BFF instead of using pipeline writes (`persistence_runtime`) + `@ReadQuery` read-only hosts (`app_query_ro`)?
- Did I add application infrastructure instead of reporting a framework gap?
- Did this migration remove obsolete application responsibility?
- Did I verify current TPF reality before claiming a missing capability?
- Did I impose one local ACID transaction across independently durable business boundaries instead of modeling stable progress, idempotent handoff and compensation?
- Did I declare a framework gap merely because TPF intentionally keeps persistence, external-effect authority, execution durability and distributed business recovery as separate authorities?
