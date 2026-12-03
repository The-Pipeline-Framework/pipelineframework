---
title: The Pipeline Language (.tpl) as a canonical authored frontend over the v3 semantic model
status: accepted
---

# ADR-0096: The Pipeline Language (.tpl) as a canonical authored frontend over the v3 semantic model

## Context

Version 3 of the Pipeline Template DSL ([ADR-0002](./0002-compiler-owned-v3-type-model.md)) established a compiler-owned algebraic type system, explicit effect boundaries (`query`, `command`, orthogonal `await`), capability-bound Block imports, and bounded self-recursion ([ADR-0086](./0086-explicit-self-invocation-and-nested-await.md)). As real applications grew in breadth and branching depth, YAML became an awkward carrier for that semantic richness:

1. Multi-level union routing, early terminal returns, and self-recursion had to be encoded as flat `steps:` lists linked by implicit bypasses and `accepts:` predicates.
2. Large applications repeated `java:` bindings, `cardinality: ONE_TO_ONE`, and type assertions across dozens of steps with no module `import` mechanism.
3. Aspects targeted steps through detached display-name strings far from the decorated step.
4. External LLM prompts and long configuration prose cluttered flow declarations without an explicit asset inclusion mechanism.

At the same time, [ADR-0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md) and [ADR-0094](./0094-non-quarkus-jvm-frameworks-use-foreign-function-host.md) unified Java and polyglot applications (TypeScript, Python, PHP, and Spring Boot) onto a single Java execution engine and a standalone GraalVM Native Image `tpf` CLI. Any new authored frontend must preserve zero-dependency contracts hygiene, native-image closed-world safety, and exact wire/contract parity with YAML v3.

## Decision

TPF introduces **The Pipeline Language (`.tpl`)** as a first-class declarative, chain-fluent authored frontend that lowers directly into the canonical v3 semantic model alongside `pipeline.yaml`.

```mermaid
flowchart LR
    YAML["pipeline.yaml (v3)"] --> DSL["pipelineframework-dsl (Unified Loader)"]
    TPL["pipeline.tpl + import *.tpl + include(...)"] --> FRONT["JDK-21 TPL Frontend (Lexer, Parser, Type/Shape Checker)"]
    FRONT --> DSL
    DSL --> SM["pipelineframework-semantic-model (Canonical v3 IR)"]
    SM --> COMP["PipelineCompiler / PolyglotCompiler"]
    COMP --> OUT["Java / Proto / *.idl.json / pipeline-contract.json / TS / Python / PHP"]
```

### 1. Ownership and parser implementation

- The TPL lexer, recursive-descent parser, module/asset resolver, static type and stream-shape checker, and v3 lowerer live in `pipelineframework-contracts/dsl` (`org.pipelineframework.tpl.*`).
- The parser is implemented in zero-dependency JDK 21 without parser-generator runtimes so `pipelineframework-dsl` preserves its banned-dependencies contract and GraalVM Native Image builds require no reflection or ATN deserialisation metadata.
- Every AST node carries a `SourceSpan` (`resource`, line, and column) so validation and lowering diagnostics report exact `.tpl` locations.

### 2. File discovery, modularity, and lockfile continuity

- Canonical root discovery locates `pipeline.tpl` alongside `pipeline.yaml`, `pipeline.yml`, and `pipeline-config.yaml`. Declaring both a `.yaml`/`.yml` and a `.tpl` root config in the same module fails deterministically as ambiguous.
- Supporting `.tpl` modules referenced via relative `import ./path.tpl` are never auto-discovered as standalone root pipelines.
- External UTF-8 text assets may be embedded via `include("./path")` in addition to inline triple-quoted text blocks (`"""..."""`). Relative `import` and `include` paths are canonicalised and rejected if they escape the project or module root.
- Transitive `import` and `include` paths and their SHA-256 digests are recorded in a deterministic `SourceManifest` and folded into release and Block definition fingerprints so editing an imported module or external prompt always invalidates the contract hash.
- `*.tpl` files map to sibling `*.idl.json` lockfiles (`pipeline.tpl` → `pipeline.idl.json`), allowing applications to migrate from `pipeline.yaml` to `pipeline.tpl` without reallocating protobuf tags.

### 3. Declarative chain syntax and canonical rules

- Flow chains use the `.` operator carrying typed `Flow<Type, Uni | Multi>` shapes across explicit cardinality and effect verbs:
  - `.map(...)` (`ONE_TO_ONE`), `.tap(...)` (`SIDE_EFFECT`), `.flatMap(...)` (`ONE_TO_MANY`), `.reduce(...)` (`MANY_TO_ONE`), `.stream(...)` (`MANY_TO_MANY`);
  - `.query(...)` / `.queryStream(...)`, `.command(...)`, postfix `.await(...)`, `.call(...)`, `.recurse()`, `.after(aspect)` / `.before(aspect)`, and exhaustive structural `.match { ... }`.
- Class-free polyglot steps ([ADR-0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md)) declare a handler symbol and canonical output contract directly (for example `.map(scorePayment) -> ScoredPayment` or `.tap(auditPayment)`), compiling cleanly through `PolyglotCompiler`.
- Types declared outside a `java <package> { ... }` block default to compiler-generated canonical Java types under `<basePackage>.domain` (for Java builds) or class-free canonical types (for polyglot builds). Types inside `java <package> { ... }` bind to `<package>.<TypeName>` (with optional `from Enclosing.Nested` for inner classes), removing repetitive step-level `java:` maps.
- Unnamed steps derive their canonical step identity by reusing TPF's existing `Process` prefix and `Service`/`Reactive` suffix normalisation rules. Explicit `as "Display Name"` overrides the step name and is mandatory when the same service or connector operation appears more than once in one definition.
- `.match` requires exhaustiveness across all union variants. Homogeneous arms unify automatically; arms feeding an explicit or inferred target union route cleanly into that union (aligned with [ADR-0082](./0082-definition-output-completes-typed-branches.md)); unannotated heterogeneous arms fail compilation so wire unions remain explicitly authored in `pipeline.idl.json`.
- `BlockDefinitionImporter` accepts `.tpl` resources declared in `META-INF/pipeline/blocks.json` alongside `.yaml` resources.

## Rationale

Separating human authoring ergonomics from the compiler's canonical IR fulfils [ADR-0002](./0002-compiler-owned-v3-type-model.md): YAML v3 and `.tpl` share one semantic model, one lockfile format, one validation pipeline, and one execution engine. Developers gain readable fluent composition, structural union matching, module imports, and clean polyglot declarations without introducing imperative control flow or duplicating runtime machinery.

## Consequences

- `pipelineframework-contracts` owns `SourceSpan`, `SourceManifest`, `org.pipelineframework.tpl.*`, and unified `.yaml`/`.tpl` document loading and config discovery.
- `pipelineframework-compiler` (`PipelineDiscoveryPhase`, `BlockDefinitionImporter`, `PipelineContractGenerator`, `PipelineProtoGenerator`, `PipelineJavaDomainGenerator`, and `PolyglotCompiler`) compiles `.tpl` directly with exact parity to YAML v3.
- `pipelineframework-runtime` (`PolyglotDeploymentBuildSteps`) packages `.tpl` resources alongside `.yaml` for native-image polyglot builds.
- `pipeline.yaml` remains supported; both formats produce identical `pipeline-contract.json` and `pipeline.idl.json` artefacts for equivalent definitions.
- Pure inline expressions and parallel fork-join are specified separately in [ADR-0097](./0097-total-pure-inline-expressions.md) and [ADR-0098](./0098-structured-parallel-fork-join.md).
