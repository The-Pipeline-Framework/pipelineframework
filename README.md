# The Pipeline Framework

[![Maven Central](https://img.shields.io/maven-central/v/org.pipelineframework/pipelineframework.svg?label=Maven%20Central)](https://search.maven.org/search?q=g:%22org.pipelineframework%22%20AND%20a:%22pipelineframework%22)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Java 21+](https://img.shields.io/badge/Java-21+-brightgreen.svg)](https://adoptium.net/)
[![Quarkus](https://img.shields.io/badge/Quarkus-4.0.1-orange)](https://quarkus.io)
[![CodeRabbit](https://img.shields.io/coderabbit/prs/github/The-Pipeline-Framework/pipelineframework?label=CodeRabbit&color=purple)](https://coderabbit.ai)

## Build with AI. Run with guarantees.

The Pipeline Framework (TPF) lets you compose model decisions, authorised SaaS capabilities,
deterministic business logic, and long-running work in one strongly typed application model—authored
in **Quarkus Java**, **Spring Boot**, **TypeScript (Node 22+)**, **Python**, or **PHP 8.2+**. TPF
generates and runs the imperative shell around your code: transport, connections, persistence,
retries, durable effects, waits, replay, telemetry, and deployment integration.

**Keep the core pure. Connect to reality.**

[Documentation](https://pipelineframework.org) ·
[The Pipeline Language (`.tpl`)](https://pipelineframework.org/develop/pipeline-language/) ·
[TypeScript, Python, PHP & Spring](https://pipelineframework.org/develop/polyglot/) ·
[AI and agentic applications](https://pipelineframework.org/value/ai-and-agentic-applications) ·
[SaaS integration](https://pipelineframework.org/value/saas-integration) ·
[Examples](https://pipelineframework.org/develop/examples/)

## The Pipeline Language (`.tpl`)

Author your application flow in **The Pipeline Language (`.tpl`)**—an austere, indentation-based
language where every step is a simple **verb + noun**, streaming cardinality disappears behind `*`,
pure inline expressions replace boilerplate glue services, and `parallel` / `join` expresses
concurrent lookups declaratively:

```tpl
module com.acme.orders
app "Order Approval" via rest on compute

record RawOrder
  orderId: uuid
  customerId: string
  subtotal: decimal

record ValidatedOrder
  orderId: uuid
  subtotal: decimal

record PendingApproval
  orderId: uuid
  requestedAt: timestamp

record ApprovalDecision
  orderId: uuid
  approved: bool

record OrderOutcome
  orderId: uuid
  status: string

pipeline of OrderOutcome: main
  guard RawOrder (
    when   = input.subtotal > 0.0,
    code   = "INVALID_TOTAL",
    reason = "Order subtotal must be positive"
  )
  validate RawOrder
  submit ValidatedOrder
    await PendingApproval (
      timeout     = 30m,
      correlation = interactionId,
      transport   = interaction-api,
      completion  = ApprovalDecision using OrderOutcome (
        orderId = pending.orderId,
        status  = when (answer.approved: "APPROVED", otherwise: "DECLINED")
      )
    )
```

`.tpl` lowers directly to TPF’s canonical v3 model and shares the exact same `pipeline.idl.json`
compatibility lockfile, compiler checks, and generated adapters across **Quarkus Java**, **Spring
Boot**, **TypeScript**, **Python**, and **PHP**. Explore the
[TPL Guide](https://pipelineframework.org/develop/pipeline-language/) (YAML v3 `pipeline.yaml`
remains fully supported as the canonical interchange format).

## Write in Your Language

Each team writes ordinary, idiomatic business logic in the language and test runner they already
know—even mixing languages in the same pipeline—while TPF supplies the same retries, streaming,
durable waits, replay, and crash recovery underneath:

- **[Quarkus Java](https://pipelineframework.org/develop/pipeline-language/)** — write native
  in-process reactive or blocking Java services with build-time validation, generated adapters, and
  standard JUnit testing.
- **[Spring Boot](https://pipelineframework.org/develop/spring-support)** — keep your existing
  `@Service` beans, Spring DI, and Spring tests; mark step methods with `@TpfFunction` without
  pulling in Quarkus, Vert.x, or Mutiny.
- **[TypeScript (Node 22+)](https://pipelineframework.org/develop/polyglot/typescript)** — generate
  typed interfaces from `pipeline.tpl`, write plain `async` functions and async generators with
  exact `bigint` and decimal precision, unit-test with `node --test` or Vitest, and run full
  pipelines locally with `tpf dev`—no JDK, Maven, or Docker needed.
- **[Python 3.11+](https://pipelineframework.org/develop/polyglot/python)** — generate frozen
  `@dataclass` models with exact `Decimal` precision, write ordinary functions and iterators, test
  with `pytest` or `unittest`, bring Python SDKs for custom integrations, and run locally via
  `tpf dev` without a JVM.
- **[PHP 8.2+](https://pipelineframework.org/develop/polyglot/php)** — generate `final readonly`
  value classes with zero Composer runtime dependencies or required extensions, write standard
  functions and generators, test directly with PHPUnit, and run full streaming pipelines locally
  with `tpf dev`.

## What TPF Lets You Build

- **Multi-language business flows** where Java, Spring Boot, TypeScript, Python, and PHP teams share
  one typed contract and one set of durability guarantees.
- **AI-assisted applications** where a model returns one schema-checked business decision.
- **Composable agentic applications** whose reads, effects, policy, approvals, waits, nested
  pipelines, recurrence, and completion follow the business—not a fixed Agent loop.
- **Connected SaaS applications** built from selected MCP tools, persisted GraphQL operations,
  OpenAPI contracts, and host-owned OAuth connections.
- **Long-running business flows** with durable background execution, callbacks, human interaction,
  checkpoint handoff, crash recovery, and replay.
- **Reusable internal platforms** that distribute typed flows as Blocks, external boundaries as
  Connectors, and coherent capability families as Expansions.
- **Applications that can change runtime shape** without moving transport and deployment concerns
  into business functions.

In TPF, a Pipeline is not CI/CD and not an arbitrary workflow graph. It is an ordered, strongly
typed application flow: each Step transforms an explicit business contract, while semantic
boundaries say when the application observes external reality, performs an effect, or waits for a
later completion.

```mermaid
flowchart TB
    Y["The Pipeline Language (.tpl) and typed steps"] --> C["Build-time compiler / tpf CLI"]
    C --> P["Validated application Pipeline"]
    MCP["MCP catalogues"] --> K["Pinned capabilities"]
    GQL["GraphQL Expansion"] --> K
    API["OpenAPI Expansion"] --> K
    K --> P
    P --> Q["Query: captured observation"]
    P --> CMD["Command: durable effect"]
    P --> A["Await: correlated suspension"]
    P --> F["Pure typed step (Java, Spring, TS, Python, PHP)"]
    Q --> R["TPF execution shell"]
    CMD --> R
    A --> R
    F --> R
    H["Host-owned connections and credentials"] --> R
    R --> O["Replay, lineage, telemetry, retries, and deployment"]
```

## AI Is Part of the Application, Not a Second Runtime

TPF models one model inference as an ordinary provider-backed Query. The result is a typed
application value or an inert proposal from a release-pinned callable catalogue. A later generated
boundary validates and invokes at most one approved Query or Command; the model never receives
ambient connector, credential, account, or effect authority.

An agentic loop is then ordinary Pipeline composition. The application decides where to:

- prepare trusted context and business constraints;
- ask the model for one typed decision;
- route reads, effects, approvals, interactions, or specialist Pipelines differently;
- reduce each observation back into trusted state;
- recur within an explicit bound, escalate, wait, or complete.

Repeated loop semantics can be packaged in a Block and distributed with related Connectors, types,
examples, and operations as an Expansion. Applications can consume that loop or compose another
shape from the lower-level capabilities.

The **GraphQL Expansion** proves the model. Its production `graphql-agent` Block packages operation
guidance, persisted Query/Mutation tools, trusted effect-key derivation, observation normalisation,
bounded history, reduction, recursion, and typed completion. The application still owns the LLM
binding, digest-pinned documents, connection, effect scope, Command identity, duplicate policy, and
Command policy.

The same integration model spans:

- **MCP** — discover broadly, import deliberately, and expose selected tools as pinned Query or
  Command operations;
- **GraphQL** — use persisted Query and Mutation Blocks directly or through a packaged agent loop;
- **OpenAPI** — import selected operations as release-pinned Query or Command capabilities over the
  generic HTTP Connector. Callback-capable Commands carry native `await:` deferred completion, and
  missing mappings fail the build unless the application supplies deterministic options, a curated
  Mapper, or explicitly pays for an LLM mapping call for every item at runtime;
- **OAuth-backed hosts** — resolve logical connections to authenticated Google, Microsoft, LLM, or
  MCP clients without putting tokens in Pipeline values. These host APIs remain experimental.

## The Guarantees Behind the Headline

| Concern | TPF model |
| --- | --- |
| Business logic | Explicit canonical input/output types and transport-neutral functions in Quarkus Java, Spring Boot (`@TpfFunction`), TypeScript, Python, or PHP |
| External reads | Query captures typed observations for replay without repeating the provider call |
| External writes | Command owns stable effect identity, duplicate policy, confirmation, and ambiguity |
| Deferred work | Await owns durable suspension, correlation, completion admission, timeout, and resume |
| AI decisions | Canonical schema validation, pinned callable catalogues, trusted context, and one inference per Query execution |
| Runtime execution | Generated adapters, lineage, retries, DLQ handling, telemetry, persistence, caching, and replay (run locally with the native `tpf` CLI or in production on Quarkus) |
| Deployment | Separate transport, platform, runtime-layout, and build-topology decisions |

Quarkus runs the production execution engine. **Spring Boot**, **TypeScript**, **Python**, and
**PHP** plug directly into that same engine with full streaming, custom Connector, Await, and
recovery support. See [Polyglot Development](https://pipelineframework.org/develop/polyglot/) and
[Spring Boot Integration](https://pipelineframework.org/develop/spring-support).

## Author with Your Coding Agent

Install the repository's [`tpf-authoring`](.agents/skills/tpf-authoring/SKILL.md) Agent Skill. It
teaches a coding agent which TPF primitive owns data flow, external observation, effects,
suspension, replay, placement, and configuration, then directs it to versioned documentation,
resolved dependencies, examples, and compiler diagnostics for exact details.

```shell
gh skill install The-Pipeline-Framework/pipelineframework tpf-authoring --allow-hidden-dirs
```

## Start from Working Proof

- [`polyglot-proof`](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/polyglot-proof) proves byte-identical contracts, exact `int64`/`decimal` fidelity, `1:1`/`1:N`/`N:1`/full-duplex `N:N` streaming, Tier-2 Connectors with secret isolation, Await, `SIGKILL` recovery, and DynamoDB equivalence across **Node/TypeScript**, **Python**, and **PHP 8.2+**.
- [`spring-foreign-host-proof`](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/spring-foreign-host-proof) exposes ordinary Spring Boot `@Service` beans (`@TpfFunction`, `@TpfQueryConnector`, `@TpfCommandConnector`, `@TpfCommandReconciler`) behind TPF's single execution engine with zero Quarkus dependencies.
- [`callable-loop-proof`](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/callable-loop-proof) packages a domain-neutral typed
  callable loop while the application supplies bindings and Command authority.
- [`graphql-block-proof`](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/graphql-block-proof) runs the production GraphQL agent
  through persisted Query → partial-error Mutation → typed completion.
- [`openapi-capability-proof`](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/openapi-capability-proof) proves synchronous Query
  and Command import plus a callback-completed Command with signed endpoint injection, durable Await
  state, replay, retry, timeout, duplicate admission, and restart recovery.
- [`quickbooks-collections-briefing`](https://github.com/The-Pipeline-Framework/pipelineframework-reference-implementations/tree/main/quickbooks-collections-briefing) imports one
  pinned QuickBooks MCP Query and turns its unstructured result into a typed collections plan.
- [`csv-kafka-payments`](https://github.com/The-Pipeline-Framework/csv-kafka-payments) is the broad runtime proof for streaming,
  rejection, Await, lineage, replay, telemetry, performance, and multiple runtime layouts.
- [`restaurant-approval`](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/restaurant-approval) demonstrates durable human
  interaction and resume through the interaction API.
- [`search`](https://github.com/The-Pipeline-Framework/pipelineframework-reference-implementations/tree/main/search) covers fan-out/fan-in, REST and gRPC, functions, generated
  workers, caching, persistence, replay, and branch-aware execution.
- [`rag-turnkey`](https://github.com/The-Pipeline-Framework/rag-turnkey) composes separate indexing and query applications
  backed by Ollama and PostgreSQL/pgvector.

The [Examples Guide](https://pipelineframework.org/develop/examples/) links and briefs the examples in the
standalone examples and application repositories.

## Choose a Documentation Path

- [The Pipeline Language (TPL) Guide](https://pipelineframework.org/develop/pipeline-language/)
- [Pure Inline Expressions & Parallel Fork-Join](https://pipelineframework.org/develop/pipeline-language/expressions-and-parallel)
- [Polyglot Development (Node/TypeScript, Python & PHP)](https://pipelineframework.org/develop/polyglot/)
- [Spring Boot Integration](https://pipelineframework.org/develop/spring-support)
- [Deploying Polyglot Applications](https://pipelineframework.org/deploy/polyglot)
- [Functional Core / Imperative Shell](https://pipelineframework.org/architecture/fcis)
- [Pipeline Template Guide (YAML v3)](https://pipelineframework.org/develop/pipeline-template/)
- [One-turn LLM Query and callable composition](https://pipelineframework.org/develop/extension/llm-query)
- [MCP Connector Import](https://pipelineframework.org/develop/extension/mcp-connector-import)
- [GraphQL Connector, Blocks, and packaged agent](https://pipelineframework.org/develop/extension/graphql-connector)
- [Connectors](https://pipelineframework.org/develop/connectors/),
  [Blocks](https://pipelineframework.org/develop/blocks/), and
  [Expansions](https://pipelineframework.org/develop/expansions/)
- [Runtime layouts and build topologies](https://pipelineframework.org/deploy/runtime-layouts/)
- [Observability and replay](https://pipelineframework.org/operate/observability/)
- [Architecture conversations in the Coffee Machine](https://pipelineframework.org/architecture/coffee-machine/)
- [Glossary](https://pipelineframework.org/glossary)

## Repository Map

- The standalone [`pipelineframework-compiler`](https://github.com/The-Pipeline-Framework/pipelineframework-compiler)
  repository owns the framework-neutral JSR-269 compiler, semantic phases, and generated-source renderers.
- The standalone [`pipelineframework-contracts`](https://github.com/The-Pipeline-Framework/pipelineframework-contracts)
  repository owns framework-neutral model, DSL, API, SPI, serialization, and protocol contracts.
- The standalone [`pipelineframework-connectors`](https://github.com/The-Pipeline-Framework/pipelineframework-connectors)
  repository owns typed I/O, representation providers, authorized hosts, and external-observation/effect boundaries.
- The standalone [`pipelineframework-runtime`](https://github.com/The-Pipeline-Framework/pipelineframework-runtime)
  repository owns the Quarkus runtime, deployment, Spring Boot foreign host starter, and foundational plugins.
- The standalone [`pipelineframework-cli`](https://github.com/The-Pipeline-Framework/pipelineframework-cli)
  repository owns the standalone native `tpf` CLI (`tpf generate`, `tpf dev`, and deployment commands) for JVM-free local polyglot development and crash-safe disk recovery.
- The standalone [`pipelineframework-blocks`](https://github.com/The-Pipeline-Framework/pipelineframework-blocks)
  repository owns reusable compile-time Pipeline definitions, including packaged specialised loops.
- The standalone [`pipelineframework-expansions`](https://github.com/The-Pipeline-Framework/pipelineframework-expansions)
  repository owns version-aligned GraphQL and OpenAPI distribution POMs over released Blocks and Connectors.
- The standalone [`pipelineframework-examples`](https://github.com/The-Pipeline-Framework/pipelineframework-examples)
  repository owns learning examples and architectural proofs over released TPF artifacts.
- The standalone [`pipelineframework-reference-implementations`](https://github.com/The-Pipeline-Framework/pipelineframework-reference-implementations)
  repository owns Checkout/TPFGo, Search, and QuickBooks Collections Briefing.
- [`csv-kafka-payments`](https://github.com/The-Pipeline-Framework/csv-kafka-payments) and
  [`rag-turnkey`](https://github.com/The-Pipeline-Framework/rag-turnkey) own the real applications formerly built in this reactor.
- [`docs`](docs/) — the VitePress documentation site.
- [`pipelineframework-examples/ai-sdk`](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/ai-sdk)
  owns the AI-shaped delegation, mapping, and transport stress test.

## Compatible Artifact Set

Import `pipelineframework-bom` to use the component versions verified together by this repository:

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>org.pipelineframework</groupId>
            <artifactId>pipelineframework-bom</artifactId>
            <version>26.10.1-SNAPSHOT</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>
```

Application dependencies covered by the BOM then omit their individual versions. The BOM records a tested compatible
set promoted through the cross-repository full train; it does not require every component repository to share one
release lifecycle.

## Build and Validation

This repository uses an isolated Maven local repository per worktree.

Framework verification:

```shell
./mvnw -f framework/pom.xml verify -Dmaven.repo.local="$PWD/.m2/repository"
```

Full repository verification:

```shell
./mvnw verify -Dmaven.repo.local="$PWD/.m2/repository"
```

Documentation verification:

```shell
npm --prefix docs test
npm --prefix docs run build
```

System-test orchestration contract:

```shell
node --test system-tests/test/*.test.mjs
node system-tests/scripts/validate-config.mjs
```

See [Cross-repository system tests](https://pipelineframework.org/evolve/cross-repository-system-tests) for
candidate, compatibility-set, full-train, credential, and promotion behavior.

## Contributing and Security

Contributions are welcome across framework code, examples, documentation, tooling, and architecture
discussion. Read [CONTRIBUTING.md](CONTRIBUTING.md) to get started and [AGENTS.md](AGENTS.md) for
repository-specific engineering guidance.

Report vulnerabilities through the [security policy](SECURITY.md).

<img referrerpolicy="no-referrer-when-downgrade" src="https://scarf.pipelineframework.org/a.png?x-pxid=326ecf70-e79a-4230-b566-1a2aa2531c28" alt="" />
