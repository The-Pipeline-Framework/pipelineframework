---
title: The Pipeline Language (.tpl) as a canonical authored frontend over the v3 semantic model
status: accepted
---

# ADR-0096: The Pipeline Language (.tpl) as a canonical authored frontend over the v3 semantic model

## Context

Version 3 of the Pipeline Template DSL ([ADR-0002](./0002-compiler-owned-v3-type-model.md)) established a compiler-owned algebraic type system, explicit effect boundaries (`query`, `command`, orthogonal `await`), capability-bound Block imports, and bounded self-recursion ([ADR-0086](./0086-explicit-self-invocation-and-nested-await.md)). As real applications grew in breadth and branching depth, YAML became an awkward carrier for that semantic richness:

1. Multi-level union routing, early terminal returns, and self-recursion had to be encoded as flat `steps:` lists linked by implicit bypasses and `accepts:` predicates.
2. Large applications repeated `java:` bindings, `cardinality: ONE_TO_ONE`, and intermediate input/output types across dozens of steps with no module `import` mechanism.
3. Plugins targeted steps through detached display-name strings far from the decorated step.
4. External LLM prompts and long configuration prose cluttered flow declarations without an explicit asset inclusion mechanism.

At the same time, [ADR-0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md) and [ADR-0094](./0094-non-quarkus-jvm-frameworks-use-foreign-function-host.md) unified Java and polyglot applications (TypeScript, Python, PHP, and Spring Boot) onto a single Java execution engine and a standalone GraalVM Native Image `tpf` CLI. Any new authored frontend must preserve zero-dependency contracts hygiene, native-image closed-world safety, and exact wire/contract parity with YAML v3.

## Decision

TPF introduces **The Pipeline Language (`.tpl`)** as a first-class declarative, indentation-based authored frontend that lowers directly into the canonical v3 semantic model alongside `pipeline.yaml`.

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

### 3. Austere indentation-based syntax and canonical rules

- `.tpl` uses spaces-only indentation for blocks (no braces `{}` or `=>` arrows; tabs are rejected) and reserves parentheses `(...)` with `=` exclusively for parameters rather than step input/output types.
- A pipeline declares its final output type on its header and lists steps vertically as `<verb> <InputType>[*]`:

  ```tpl
  pipeline of OrderReceipt: priceOrder
    validate RawOrder
    price ValidatedOrder and cache and persist
    publish PricedOrder
  ```

- **Implicit output chaining:** Each stage's input type immediately establishes the preceding stage's output type (and the header's `of <OutputType>[*]` establishes the final stage's output), eliminating repeated intermediate types.
- **Stream cardinality via `*`:** Appending `*` to a stage or header type marks a reactive stream (`Multi`), distinct from repeated record fields (`list<T>`, preserving [ADR-0002](./0002-compiler-owned-v3-type-model.md)). Transitions `T` → `U*` deduce `ONE_TO_MANY`, `T*` → `U` deduce `MANY_TO_ONE`, `T*` → `U*` execute per-item `ONE_TO_ONE` (or `MANY_TO_MANY` with `(streaming = true)`), and `(sideEffect = true)` declares `SIDE_EFFECT`.
- **Unified `using` / `via` / `and` clauses:**
  - `query <Type>[*] using <connector.op[@version] | capability/op[@version]> (capture = [...])`
  - `command <Type>[*] using <connector.op[@version] | capability/op[@version] | nativeCommand> (id = ..., duplicates = ...)`
  - `pipeline <Type>[*] using <subPipeline | blockAlias | self>` (including bounded self-recursion)
  - `via <Mapper>` attaches an optional mapper (omitted by default).
  - `and <plugin>` attaches declared `plugin` extensions (`plugin persist = ...`) after a step (`AFTER_STEP`); on the pipeline header (`pipeline of T: main and persist`), it attaches to ingress (`BEFORE_STEP` on step 1). General `before`/`after` step positioning is omitted.
  - Indented `await <ImmediateType> (timeout = ..., correlation = ..., transport = ..., completion = Payload via Projector)` attaches orthogonal deferred completion ([ADR-0036](./0036-await-is-orthogonal-deferred-completion.md), [ADR-0037](./0037-command-deferred-completion-joins-effect-and-callback.md)).
- **Explicit Java bindings (`bind ... = java ...`) and class-free polyglot parity:** `.tpl` rejects `import java ...` so Java implementation classes remain visibly separated on the right-hand side (`bind <tpf.graphql.GraphQlQueryRequest> = java org.pipelineframework.connector.graphql.GraphQlQueryRequest`, `bind ChatState = java ...`, `bind MyService = java ...`, or grouped `java <package>` blocks). Protocol type bindings automatically register short aliases for clean flow readability while lowering to their `<tpf.*>` canonical names. In Java applications, `validate Order` resolves conventionally to `ProcessValidateOrderService` (`Process<Verb><Type>Service`; `process Type` resolves to `Process<Type>Service`), overridable via `using <ServiceClass>` or `using java <FQCN>`. Class-free polyglot pipelines ([ADR-0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md)) omit Java bindings cleanly and compile byte-identically through `PolyglotCompiler`.
- **Types and representation mappings:** `record`, `wrap`, `alias`, and `union` use indented fields/variants (`field?: type?`, `mapping <surface> to <Target> [via <Mapper>] [(options...)]`) inside optional `java <package>` blocks, without `@` annotations or braces.
- **Exhaustive `match`:** `match <Union>[*] [to <TargetUnion>[*]]` requires every variant (`variant:` or `variant of <ArmOutput>:`) to be covered, supporting `bypass`, `terminal`, and multi-step indented arms aligned with [ADR-0082](./0082-definition-output-completes-typed-branches.md).
- **Block consumption and authoring:** Applications bind Block capability requirements with `use block <ns>/<name>` and indented `bind <capability> to <connector> [(id = ..., duplicates = ..., policy = (...))]`. `BlockDefinitionImporter` accepts `.tpl` resources declared in `META-INF/pipeline/blocks.json` alongside `.yaml` resources.

## Rationale

Separating human authoring ergonomics from the compiler's canonical IR fulfils [ADR-0002](./0002-compiler-owned-v3-type-model.md): YAML v3 and `.tpl` share one semantic model, one lockfile format, one validation pipeline, and one execution engine. Replacing reactive monad jargon (`map`/`flatMap`/`reduce`) and brace/dot ceremony with plain `<verb> <Type>[*]` sentences lets both simple sequences and complex branching applications read directly as typed pipeline specifications.

## Consequences

- `pipelineframework-contracts` owns `SourceSpan`, `SourceManifest`, `org.pipelineframework.tpl.*`, and unified `.yaml`/`.tpl` document loading and config discovery.
- `pipelineframework-compiler` (`PipelineDiscoveryPhase`, `BlockDefinitionImporter`, `PipelineContractGenerator`, `PipelineProtoGenerator`, `PipelineJavaDomainGenerator`, and `PolyglotCompiler`) compiles `.tpl` directly with exact parity to YAML v3.
- `pipelineframework-runtime` (`PolyglotDeploymentBuildSteps`) packages `.tpl` resources alongside `.yaml` for native-image polyglot builds.
- `pipeline.yaml` remains supported; both formats produce identical `pipeline-contract.json` and `pipeline.idl.json` artefacts for equivalent definitions.
- Pure inline expressions and parallel fork-join are specified separately in [ADR-0097](./0097-total-pure-inline-expressions.md) and [ADR-0098](./0098-structured-parallel-fork-join.md).
