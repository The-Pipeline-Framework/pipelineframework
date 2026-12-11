# Execution and replay

Read this reference only for external observations/effects/suspension, connectors,
aspects, persistence/replay authorities, resilience, retry/DLQ, or checkpoint handoff.
Verify exact configuration and release support in current docs/source/tests.

## Execution boundary

`PipelineExecutionService` is an external application-entry boundary, not an orchestration primitive.

- Call it only to start or resume a root TPF execution from an external application boundary.
- Code already participating in a TPF execution must not call `PipelineExecutionService` to continue, decompose, dispatch, persist, or otherwise re-enter TPF.
- Express internal work through pipeline composition: steps, Query, Command, operations with
  `await:` deferred completion, nested pipelines, bounded recursion, and configured aspects as
  appropriate.
- Do not introduce application services, repositories, providers, or generic executors merely to orchestrate work that belongs in `pipeline.tpl` (or `pipeline.yaml`).

When reviewing an authored design, ask:
- What is the external stimulus that starts each root execution?
- Which work is nested/composed inside that execution?
- Is anything internally re-entering `PipelineExecutionService`?
- Is persistence being implemented through the intended TPF mechanism rather than application orchestration?

## Query, Command, and Await

Use Query for a genuinely new, current, or historical external observation: a database
fact, provider status, or model proposal. If the pipeline already knew the fact, carry
it. Query capture replays that observation; generic cache may bypass the whole step.

Treat model/browser/provider output as untrusted observation. Authoritative identifiers,
permissions, policy, and suspended request context stay in trusted pipeline/Await state.
The framework combines them; never ask the observer to echo authority correctly.

Use Command for one logical external effect: email, payment, archive, index, ticket, or
provisioning. The Command ID names the logical effect. Dispatch, execution, retry,
worker, and transport attempt IDs do not create new effect identities.
`CommandEffectStore` records effect authority/outcome. The provider still needs a stable
idempotency key or external identifier; TPF cannot manufacture exactly-once behavior
after an ambiguous third-party failure.

Attach transport Await to the meaningful operation that produces the trusted request. For a
supported LOCAL unary union output, use `await.accepts` and `await.output` to select the review
outcome and its completed canonical type; retain the other outcomes in the final output union.
Configure approved record persistence through aspects. An AFTER_STEP persistence aspect with
`config.targetTypes` observes selected canonical payloads before the Await modifier while keeping
the pipeline carrier intact. Keep callback-capable effects on the callback initiation/settlement
contract. Do not add identity services or application persistence Commands to carry Await.

Use the `await:` modifier on the initiating operation when its final answer arrives later: human
approval, webhook callback, brokered reply, or long-running provider result. The operation first
produces its trusted immediate output, then execution suspends until the admitted completion is
projected into the operation's final output. Await is not a standalone step kind. Transport may
vary, but Await owns correlation, completion admission, deadline/timeout, duplicate completion,
durable request/completion snapshots, and resume. Do not build a polling table or workflow registry
beside it.

Inside a LOCAL `ONE_TO_ONE` invocation chain, ordinary or selective Await belongs on
the initiating operation inside the child; `await:` directly on a pipeline invocation
is unsupported. Resume continues after that operation, completes the child's typed
output and runs the remaining caller steps and observers. Another Await may suspend
during that work. The runtime retains invocation occurrences and return positions
against the pinned release; do not reconstruct them in application state or publish
root completion from a child.

In PadelPot, the root calls the named negotiation definition. Policy produces `Review`,
the persistence aspect records it before suspension, and Await supplies `AnsweredReview`.
Answer policy can produce `TurnState` for a self-call or a result for completion.
Configure Result persistence through the aspect as well. Reusing a type in another
definition retains that definition's observer occurrence even if the generated
implementation is shared; do not add a publication helper to compensate for reuse.

For an imported OpenAPI callback, select the callback during release-time import and reference that
identity from the Command's `await.callback`. The host owns the public endpoint and callback
authentication; the framework owns trusted endpoint injection, signed correlation, admission, and
resume. Keep the Command acknowledgement, callback payload, and final output as separate types.

## Configure connectors by lifetime

Keep three scopes separate:

```text
provider configuration  -> connection/resource lifetime
operation configuration -> static choice for one Query/Command operation
invocation input         -> dynamic typed business value
```

Use a named connector binding to choose a provider instance and an operation to choose
one capability. Do not put dynamic business data in deployment configuration or put
credentials/runtime handles in canonical types. Operation config must not encode a
sequence of operations, branch predicates, or a second workflow language.

Implement the Connector SPI only for a reusable external boundary with stable provider
identity, typed configuration/outcomes, and lifecycle/resource ownership. Let TPF derive
descriptors, registration, validation, invocation context, retries, and metadata. Do not
write application provider factories or generic operation registries. A one-application
policy remains application code unless a missing framework semantic is proven.

### Three-tier Connectors across polyglot and Spring Boot hosts

When authoring applications with Node/TypeScript, Python, PHP, or Spring Boot foreign hosts
(ADR-0092 / ADR-0094), choose the lightest Connector tier that owns the boundary cleanly:

- **Tier 1 — Built-in pinned Connectors:** Portable Connectors such as `http.client` v1
  compiled directly into the execution engine and native `tpf` CLI. Requires zero foreign
  adapter code; credentials stay 100% inside the engine via host `ConnectionResolver`.
- **Tier 2 — Polyglot / Spring custom Connector host:** App-authored provider-specific
  Query, Command dispatch, and Command reconcile handlers (TypeScript/Python/PHP handlers or
  Spring `@TpfQueryConnector`, `@TpfCommandConnector`, `@TpfCommandReconciler`). The TPF
  execution engine retains 100% authority over `CommandEffectStore`, `QueryCaptureStore`,
  `providerIdempotencyKey`, pre-send `CommandRecoveryBinding`, `RETURN_RECORDED` replay,
  and `AMBIGUOUS` reconciliation, delivering only scoped connection secrets to the
  authenticated Connector host — never to pure business functions.
- **Tier 3 — Distributed JVM ecosystem Connectors:** Heavy JVM integrations (Hibernate/JPA,
  pgvector, enterprise Java SDKs) deployed as standard Java TPF Connector services in the
  same pipeline topology.

For remote foreign function invocations under `QueueAsyncCoordinator`, enable durable
pre-send dispatch-intent recording (`pipeline.polyglot.dispatch-intent-store=dynamo`) so
ambiguous re-dispatches after crashes or expired leases fail closed with
`REMOTE_OUTCOME_UNKNOWN` instead of silently repeating potentially applied calls.

## Keep state authorities distinct

| Mechanism | What it owns |
| --- | --- |
| typed pipeline state | facts known by this computation |
| persistence aspect | durable business values/history at typed boundaries |
| generic cache | versioned pipeline/step result reuse |
| Query capture | replay of an external observation |
| CommandEffectStore | logical effect identity and recorded outcome |
| Await storage | suspended interaction and completion/resume state |
| execution state | runtime progress, dispatch, retry, and lifecycle |

One database can host several authorities; shared storage does not merge them. An aspect
observes applicable typed boundaries orthogonally; it is not a hidden business step.
A cache hit does not prove a live observation or effect. Persistence does not authorize
an effect. Query capture does not replace Command idempotency. Await state does not
replace execution state or business history.

For persistence aspects (ADR-0099 / ADR-0100), prefer direct persistence of immutable canonical
`record`s (or flat `@SnapshotTable` snapshots) with deterministic IDs and `persistence.duplicate-key=ignore`
or `upsert` so intra-execution demand-driven batching (`DemandDrivenBatchOperator`) redrives idempotently
across in-flight commit crashes. Use default `ReactiveSqlPersistenceProvider` (Vert.x Mutiny `Pool`) for
production PostgreSQL/MySQL services, and `JdbcSqlPersistenceProvider` (automatically offloaded off Vert.x
event-loop threads) for embedded H2, virtual threads, or portable JDBC hosts. Keep `persistence.schema.auto-create=false`
in production and manage schemas via Flyway/Liquibase from the generated `META-INF/pipeline/sql/*.sql` DDL.
Reserve Hibernate/JPA strictly for optional Tier-3 legacy-read Query connectors (`query-jpa` / `query-hibernate-reactive`).

## Resilience and recovery

Backpressure limits how much live work flows. Timeout bounds one started invocation.
Retry/backoff decides whether a failure is attempted again. Circuit admission decides
whether a known-unhealthy managed invocation starts at all. Keep these policies in the
framework-owned shell.

Hidden outbound calls inside a service/operator cannot receive TPF-owned circuit,
retry, telemetry, correlation, or durability behavior. If the framework must own those
semantics, put the I/O behind a supported managed boundary.

Use typed outcomes for expected business failures, item rejection for supported
recover-and-continue cases, and execution failure/DLQ for systemic failure. Re-drive
must preserve execution/effect identity and use the current supported entrypoint; do
not create a retry ledger or invent a fresh effect identity.

## Checkpoint handoff

Checkpoint handoff is a reliable cross-pipeline ownership boundary, not a nested call
and not Await. The source publishes a typed checkpoint; the downstream pipeline admits
it through a framework-owned subscription/mapping boundary. Publication backlog and
admission failure occur before downstream execution. After admission, downstream
execution owns retry, DLQ, and lifecycle semantics. Preserve stable handoff identity;
do not make application code own broker correlation or duplicate admission.

Search the specific Query/Command/Await or connector authoring docs first, then compiler
descriptors, provider manifests, runtime support/stores, and focused capture/cache/
effect/duplicate/retry/completion tests. Check current execution-safety and checkpoint
docs before claiming circuit or handoff support for a particular boundary.
