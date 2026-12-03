---
title: Total pure inline expressions for compiler-generated projections, routes, guards, and await projectors
status: accepted
---

# ADR-0097: Total pure inline expressions for compiler-generated projections, routes, guards, and await projectors

## Context

Complex TPF applications routinely accumulate dozens of small boilerplate classes (`Prepare*`, `Scope*`, `Route*`, `Complete*`, and `AwaitCompletionProjector` implementations) whose sole responsibility is structural record projection, threshold routing into a closed union, declarative item rejection, or merging an immediate operation output with an Await completion payload.

In YAML v3, each trivial plumbing boundary required a separate authored Java class (or foreign-host handler in TypeScript, Python, PHP, or Spring Boot), adding friction and—in polyglot deployments—unnecessary HTTP round-trips for pure data shaping. At the same time, allowing arbitrary imperative expressions inside pipeline definitions would compromise deterministic replay, static analyzability, and exact scalar precision.

## Decision

TPL introduces a **total, side-effect-free inline expression sub-language** represented canonically in `pipelineframework-semantic-model` for four bounded positions:

1. **`.project { ... }` / `.project -> TargetRecord { ... }`**: pure `ONE_TO_ONE` structural record construction and field projection.
2. **`.route -> TargetUnion { when <pred> => <variant> { ... } otherwise => ... }`**: deterministic exhaustive routing into a closed discriminated union.
3. **`.guard(<pred>, reject = { code, reason })`**: pure validation routing failing items to the configured `ItemRejectSink`.
4. **Inline `await` completion projectors** (`completion = PayloadType |> (immediate, completion) => <expr>`): deterministic projection of deferred completions without a standalone projector class.

### Strict totality and precision invariants

- Permitted expressions are strictly limited to field access, typed literals (`string`, `int32`, `int64`, `decimal`, `bool`, `duration`), canonical field presence/null checks (`present(x)`, `isNull(x)`, `??`), record and union constructors, boolean logic, comparisons, exact arithmetic, pure total string/list helpers (`len`, `isEmpty`, `concat`, `contains`, `trim`, `lower`, `upper`), `when ... otherwise`, and non-recursive union `match`.
- Arbitrary method invocation, I/O, mutation, loops, recursion, and non-deterministic functions (such as wall-clock time or randomness) are rejected at compile time.
- Optional and nullable fields ([ADR-0016](./0016-field-presence-nullability-and-compatibility.md), [ADR-0074](./0074-canonical-presence-json.md)) require explicit narrowing (`present(...)` or `??`) so `Absent`, `NullValue`, and `Value` cannot be silently collapsed.
- `decimal` arithmetic preserves exact `BigDecimal` precision; floating-point coercion is forbidden, and division requires explicit scale and rounding mode. `int64` values preserve full 64-bit integer precision.
- Normalised expression contracts are serialised deterministically under the `inlineExpression` step descriptor key (and `await.completion.inlineProjector` for inline await projectors) into `pipeline-contract.json` and participate in `contractHash`, preserving `BranchRoutingRules`'s ban on ad-hoc predicate keys.

### Execution without runtime interpreter drift

- **JSR-269 Java pipelines:** `pipelineframework-compiler` compiles inline expressions into ordinary generated Java step beans (`PureExpressionStepRenderer` / `PureExprJavaEmitter`) and `AwaitCompletionProjector` classes (`InlineAwaitProjectorRenderer`), executing through the standard `PipelineRunner` with zero interpreter overhead.
- **Class-free polyglot pipelines ([ADR-0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md), [ADR-0094](./0094-non-quarkus-jvm-frameworks-use-foreign-function-host.md)):** `PolyglotCompiler` classifies inline expression steps as `StepHost.ENGINE` and omits them from foreign host stubs. The single Java execution engine evaluates them directly over canonical `TypedDurablePayload` values (`CanonicalInlineExpressionStep` / `CanonicalInlineExpressionEvaluator` wired by `PolyglotStepAutoWirer`), avoiding foreign-host boilerplate and HTTP round-trips.

## Rationale

Constraining inline expressions to a total, pure, statically typed algebra removes structural plumbing ceremony across both Java and polyglot applications while keeping heavy domain logic in authored business units and preserving TPF's determinism, replay safety, and contract-hash guarantees.

## Consequences

- `pipelineframework-contracts/semantic-model` owns the zero-dependency `PureExpr` sealed AST, `InlineStepContract`, `InlineAwaitProjectorContract`, and `PureExprCanonicalizer`.
- `pipelineframework-contracts/dsl` owns Pratt expression parsing (`TplParser`), tri-state/precision/purity checking (`TplExprTypeChecker`), and deterministic lowering (`TplV3Lowerer`).
- `pipelineframework-compiler` owns JavaPoet step/projector rendering (`PureExprJavaEmitter`, `PureExpressionStepRenderer`, `InlineAwaitProjectorRenderer`), telemetry/contract metadata emission, and `StepHost.ENGINE` classification in `PolyglotCompiler`.
- `pipelineframework-runtime` owns `CanonicalInlineExpressionEvaluator`, `CanonicalInlineExpressionStep`, `PolyglotStepAutoWirer` engine-hosted wiring, and `PolyglotDeploymentBuildSteps` unary validation.
- Replay metadata records inline steps as ordinary deterministic operations (`actorKind`: `inline-project`, `inline-route`, `inline-guard`) without introducing opaque runtime lambdas.
