---
title: Structured parallel fork-join (.par) for independent pure and Query observations
status: accepted
---

# ADR-0098: Structured parallel fork-join (.par) for independent pure and Query observations

## Context

Real applications frequently perform several independent read-only observations on the same immutable input—for example, observing pull-request CI checks, changed files, and Maven POM declarations from GitHub for the same frozen commit heads. Without structured fork-join in the pipeline model, authors had to serialise independent Queries into waterfalls of snowballing intermediate wrapper records, inflating both latency and schema boilerplate.

At the same time, arbitrary concurrency inside a durable, replayable pipeline risks breaking `QueryCaptureStore` determinism, losing `ThreadLocal` execution/trace context across worker threads, or introducing uncoordinated partial side effects if consequential Commands or durable Awaits were allowed to race concurrently.

## Decision

TPL introduces **structured parallel fork-join (`.par`)** as a compiler-planned, single-engine execution stage over an immutable input.

```mermaid
flowchart LR
    IN["Immutable Input"] --> PAR[".par (All-or-Fail Barrier)"]
    PAR -->|"arm: ci (isolated capture scope)"| A1["Query: observe.ci"]
    PAR -->|"arm: files (isolated capture scope)"| A2["Query: observe.files"]
    PAR -->|"arm: pom (isolated capture scope)"| A3["Query: observe.pom"]
    A1 --> JOIN["Typed Join Record"]
    A2 --> JOIN
    A3 --> JOIN
```

### 1. Bounded v1 safety scope

- Every `.par` stage declares at least two uniquely named unary (`ONE_TO_ONE`) arms receiving the same immutable input value.
- Arms may contain only pure transformations (authored services, pure inline expressions, pure nested pipelines, or pure polyglot foreign functions) and/or `Query` observations (JVM, Tier-1 built-in, or Tier-2 polyglot Connectors).
- `Command` effects, deferred `Await` modifiers, streaming cardinalities (`ONE_TO_MANY`, `MANY_TO_ONE`, `MANY_TO_MANY`), and `.recurse()` inside `.par` arms are rejected at compile time in v1.
- All arms of a v1 `.par` stage must reside within one execution segment (`COMPUTE` or `LOCAL_IN_SEGMENT` `FUNCTION`); `PipelineRuntimeMappingPhase` fails compilation if runtime placement splits a `.par` arm across a remote coordinator hop. Distributed cross-segment barrier coordination is deferred to a future decision.

### 2. Join record and wire identity

- When `.par` supplies an explicit canonical record (`-> TargetRecord`), the join constructs that record directly.
- When consumed immediately within the same local segment without crossing a wire or durable boundary, `.par` may synthesise a local join record whose fields match the arm names and output types, eliminating unnecessary intermediate snowball records. Crossing any remote or durable boundary requires an explicit canonical record in `pipeline.idl.json`.

### 3. Single-engine concurrency, context isolation, and replay safety

- Both JSR-269 Java applications and ADR-0092/ADR-0094 polyglot applications (TypeScript, Python, PHP, and Spring Boot foreign hosts) execute `.par` inside TPF's single Java execution engine via `ParallelJoinSupport` over Mutiny `Uni.combine().all().unis(...)`.
- Before fan-out, `ParallelJoinSupport` snapshots all active TPF execution context holders (`PipelineContextHolder`, `PipelineRunContextHolder`, `PipelineExecutionContextHolder`, `PipelineInvocationContextHolder`, `AwaitExecutionContextHolder`, `TransitionDispatchScopeHolder`, `TransportDispatchMetadataHolder`, and `PipelineCacheStatusHolder`) plus TCCL, installs an isolated child scope per arm in `ParallelArmScopeHolder` (keyed with deterministic arm identity `<parentStepId>.par.<armName>` without altering the durable `PipelineExecutionContext` record shape), and restores/clears every thread-local carrier in a `finally` block on termination.
- Each arm owns an independent `QueryCaptureStore` capture scope (derived by `QueryStepSupport` from `ParallelArmScopeHolder`) so replay returns every arm's captured observation losslessly regardless of wall-clock completion order—including after a partial arm failure and subsequent retry.
- Barrier semantics are all-or-fail: if any arm fails, the `.par` stage fails deterministically per standard execution failure policy.
- `pipeline-contract.json`, `telemetry.json` (`renderRole: "parallel"`, `actorKind: "parallel-fork-join"`), and `tools/replay-viewer` represent `.par` stages and their arms explicitly.

## Rationale

Restricting v1 `.par` to pure and `Query` arms inside one engine segment captures the dominant real-world latency and schema-simplification win (concurrent independent observations) while keeping durability, capture replay, cancellation, and polyglot parity completely airtight.

## Consequences

- `pipelineframework-contracts/semantic-model` owns `ParallelForkJoinContract`, `ParallelArmContract`, and `ParallelContractCodec`; `pipelineframework-contracts/dsl` enforces compile-time arm safety and synthetic join boundary rules in `TplV3Lowerer`.
- `pipelineframework-compiler` validates same-segment placement (`ParallelJoinPlacementValidator`), renders reactive fork-join beans (`ParallelJoinStepRenderer`) for JSR-269 apps, emits `parallel` telemetry metadata, and classifies `.par` as `StepHost.ENGINE` while collecting arm foreign-function and polyglot-query stubs in `PolyglotCompiler`.
- `pipelineframework-runtime` owns `ParallelArmScopeHolder`, `ParallelJoinSupport`, `QueryStepSupport` per-arm capture scoping, `CanonicalParallelJoinStep`, `PolyglotStepAutoWirer` arm materialisation, `PolyglotConnectorAutoConfiguration` arm query registration, and `PolyglotDeploymentBuildSteps` validation.
- `pipelineframework` (`tools/replay-viewer` and `docs/decisions/`) renders `.par` fork-join nodes with dedicated styling and legend entries.
