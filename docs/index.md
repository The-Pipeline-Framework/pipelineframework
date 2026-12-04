---
layout: home

hero:
  name: Build with AI.
  text: Run with guarantees.
  tagline: "Write typed business logic in Java, Spring Boot, TypeScript, Python, or PHP. Compose model decisions, authorised SaaS capabilities, and long-running work while TPF handles retries, streaming, waits, replay, and recovery."
  image:
    src: /logo.png
    alt: The Pipeline Framework
  actions:
    - theme: brand
      text: Learn the Pipeline Language
      link: /develop/pipeline-language/
    - theme: alt
      text: Explore AI Applications
      link: /value/ai-and-agentic-applications
    - theme: alt
      text: Choose Your Language
      link: /develop/polyglot/
    - theme: alt
      text: Connect SaaS Capabilities
      link: /value/saas-integration
---

## Author Flows in The Pipeline Language (`.tpl`)

**The Pipeline Language (TPL)** turns strongly typed application flows into clean, readable
sequences of **verb + noun** steps. Streaming cardinality disappears behind `*`, pure projections
and routing decisions stay inline without boilerplate services, `parallel` / `join` expresses
concurrent lookups declaratively, and durable `await` boundaries read like plain prose:

```tpl
module com.acme.orders
app "Order Pricing" via rest on compute

record RawOrder
  orderId: uuid
  subtotal: decimal
  vip: bool

record PriceQuote
  orderId: uuid
  amount: decimal

record StockCheck
  orderId: uuid
  available: bool

record EnrichedOrder
  quote: PriceQuote
  stock: StockCheck

record PricedOrder
  orderId: uuid
  total: decimal

connector pricing = http.client@1
connector inventory = http.client@1

pipeline of PricedOrder: main
  guard RawOrder (
    when   = input.subtotal > 0.0,
    code   = "INVALID_SUBTOTAL",
    reason = "Order subtotal must be positive"
  )
  parallel RawOrder
    quote: query using pricing.quote@1 (capture = [orderId])
    stock: query using inventory.check@1 (capture = [orderId])
  join EnrichedOrder
  finalize EnrichedOrder: PricedOrder (
    orderId = input.quote.orderId,
    total   = input.quote.amount
  )
```

One `.tpl` contract compiles into generated adapters, stubs, and `pipeline.idl.json` lockfiles
across **Quarkus Java**, **Spring Boot**, **TypeScript**, **Python**, and **PHP**.
[Read the TPL Guide →](/develop/pipeline-language/) · [Migrate from `pipeline.yaml` →](/develop/pipeline-language/migrating-from-yaml)

## Start with your coding agent

Install the repository's `tpf-authoring` Agent Skill so your agent can choose the right TPF
primitive, follow the current contracts, and verify generated applications against compiler
diagnostics and working examples.

```shell
gh skill install The-Pipeline-Framework/pipelineframework tpf-authoring --allow-hidden-dirs
```

<section class="home-cinematic-feature">
  <div class="home-cinematic-copy">
    <p class="home-cinematic-eyebrow">A model answer is not enough</p>
    <h2>See the execution behind it</h2>
    <p>TPF records the typed path from accepted input through external observations, effects, waits, retries, and completion. The replay viewer turns an AI-assisted or distributed run into evidence you can inspect rather than a story you have to trust.</p>
    <div class="home-cinematic-links">
      <a class="home-cinematic-link primary" href="/replay-viewer/">Open the replay viewer</a>
      <a class="home-cinematic-link secondary" href="/value/operational-confidence">Explore the guarantees</a>
    </div>
  </div>
  <HomeReplayVideo />
</section>

## Write in Your Language

Alongside native **Quarkus Java**, TPF lets each team author plain typed business logic in the language, idioms, and test runner they already use—even mixing languages in a single pipeline. Non-JVM teams run and crash-test full pipelines locally with the standalone `tpf` CLI, with no JDK, Maven, or Docker required.

<div class="home-capability-grid">
  <a class="home-capability-card" href="/develop/polyglot/typescript">
    <h3>TypeScript (Node 22+)</h3>
    <p>Write plain <code>async</code> functions and async generators with generated types, exact <code>bigint</code> and decimal precision, and zero runtime dependencies. Unit-test directly with <code>node --test</code> or Vitest and run locally with <code>tpf dev</code>.</p>
  </a>
  <a class="home-capability-card" href="/develop/polyglot/python">
    <h3>Python 3.11+</h3>
    <p>Write ordinary typed functions and iterators over frozen <code>@dataclass</code> models and native <code>Decimal</code>. Unit-test with <code>pytest</code> or <code>unittest</code>, plug in Python SDKs where needed, and develop locally without a JVM.</p>
  </a>
  <a class="home-capability-card" href="/develop/polyglot/php">
    <h3>PHP 8.2+</h3>
    <p>Write clean <code>final readonly</code> value classes and standard generators with zero Composer packages or required extensions. Test straight with PHPUnit and run full streaming pipelines locally via <code>tpf dev</code>.</p>
  </a>
  <a class="home-capability-card" href="/develop/spring-support">
    <h3>Spring Boot</h3>
    <p>Keep your existing <code>@Service</code> beans, dependencies, and Spring tests. Annotate business methods with <code>@TpfFunction</code>—without pulling in Quarkus, Vert.x, or Mutiny—and gain durable streaming, retries, and Await.</p>
  </a>
</div>

## Why TPF Now

<div class="home-capability-grid">
  <a class="home-capability-card" href="/develop/extension/llm-query">
    <h3>AI decisions are typed Queries</h3>
    <p>Ask a model for one schema-checked decision. TPF exposes only the release-pinned capabilities you authorise and validates the result before application code sees it.</p>
  </a>
  <a class="home-capability-card" href="/value/ai-and-agentic-applications">
    <h3>Agentic loops follow the business</h3>
    <p>Compose model decisions with different read, effect, policy, approval, Await, and nested-pipeline paths—or import a proven specialised loop from an Expansion.</p>
  </a>
  <a class="home-capability-card" href="/develop/extension/mcp-connector-import">
    <h3>MCP catalogues become governed capabilities</h3>
    <p>Discover broadly, import deliberately, and expose narrowly. Selected MCP tools become pinned Query or Command operations rather than ambient model authority.</p>
  </a>
  <a class="home-capability-card" href="/develop/extension/graphql-connector">
    <h3>GraphQL includes a packaged agent loop</h3>
    <p>Reuse persisted Query and Mutation Blocks or a complete GraphQL-aware loop while the application retains documents, connections, effects, and policy.</p>
  </a>
  <a class="home-capability-card" href="/develop/oauth-connections/">
    <h3>OAuth stays behind the host boundary</h3>
    <p>Experimental host connections resolve logical references to authenticated Google, Microsoft, LLM, or MCP clients without placing tokens or account selection in business data.</p>
  </a>
  <a class="home-capability-card" href="/value/extensibility-and-platform">
    <h3>Capabilities travel as Blocks and Expansions</h3>
    <p>Package reusable typed computation as Blocks, external boundaries as Connectors, and coherent capability sets as Expansions while each application retains binding and effect authority.</p>
  </a>
  <a class="home-capability-card" href="/architecture/data-architecture/query-command">
    <h3>Reads, effects, and waits mean different things</h3>
    <p>Query captures an observation, Command owns a logical effect, and Await suspends for external completion. Retry and replay follow those semantics instead of guessing from HTTP verbs.</p>
  </a>
  <a class="home-capability-card" href="/value/operational-confidence">
    <h3>Replay, lineage, and model cost are visible</h3>
    <p>Trace each managed execution, inspect replay data, and export provider-reported LLM token usage without charging a replay as a new model call.</p>
  </a>
</div>

## One Model from AI Decision to Business Composition

TPF does not bolt an Agent abstraction onto an unrelated workflow engine. It uses the same typed
application model from model input to external effect: imported capabilities are pinned at build
time, live access is resolved by the host, and the pipeline says where observation, authority,
iteration, and completion belong.

```mermaid
flowchart LR
    P[Pinned callable catalogue] --> LLM[One-turn LLM Query]
    LLM --> D{Typed decision}
    D --> Q[Query observation]
    D --> C[Command effect]
    D --> A[Await or interaction]
    D --> N[Nested specialist pipeline]
    Q --> R[Business-specific reduction and policy]
    C --> R
    A --> R
    N --> R
    R -->|another turn| LLM
    R --> DONE[Validated typed completion]
    AUTH[Host connection authority] --> Q
    AUTH --> C
    Q --> PROOF[Capture, telemetry, and replay]
    C --> PROOF
    A --> PROOF
    DONE --> PROOF
```

The functional core remains ordinary typed application logic. TPF owns the imperative shell around
it: catalogue binding, generated adapters, connection resolution, durable effects, waiting, replay,
telemetry, retries, and deployment integration.

## What TPF Helps You Build Now

<div class="home-proof-grid">
  <div>
    <h3>AI-assisted business decisions</h3>
    <p>Classify, extract, enrich, or propose a next action through one schema-checked model Query, with trusted context carried outside the model-authored fields.</p>
  </div>
  <div>
    <h3>Business-shaped agentic applications</h3>
    <p>Combine model decisions with different read, write, policy, approval, wait, delegation, and completion paths. Package a proven loop or compose another shape from the same typed primitives.</p>
  </div>
  <div>
    <h3>Connected business applications</h3>
    <p>Turn selected MCP tools, GraphQL documents, and OpenAPI operations into typed capabilities for systems such as QuickBooks Online, Google, and Microsoft.</p>
  </div>
  <div>
    <h3>Long-running coordination</h3>
    <p>Combine Commands with Await for provider callbacks, human clarification, approvals, and other work that cannot finish inside one request.</p>
  </div>
  <div>
    <h3>Reusable internal platforms</h3>
    <p>Distribute approved flows as Blocks, stable I/O contracts as Connectors, and coherent capability families as Expansions instead of copying service glue between teams.</p>
  </div>
  <div>
    <h3>Applications that can change shape and language</h3>
    <p>Keep the typed core stable across Quarkus Java, Spring Boot, TypeScript, Python, and PHP—even mixed in one pipeline—while local, REST, gRPC, queue-backed, container, and function shells evolve around it.</p>
  </div>
</div>

## Integration Capability Families

<div class="home-proof-grid">
  <div>
    <h3>MCP catalogue import</h3>
    <p>Discover a server broadly, then pin selected tools as typed Query or Command operations and expose only an application-approved subset to a model.</p>
  </div>
  <div>
    <h3>GraphQL Expansion</h3>
    <p>Combine Connector contracts, persisted operation Blocks, and a packaged GraphQL-aware agent loop while the application keeps document, connection, and effect authority.</p>
  </div>
  <div>
    <h3>OpenAPI Expansion</h3>
    <p>Compile selected operations into pinned Query or Command capabilities. Callback-capable Commands use native <code>await:</code> deferred completion. Missing mappings fail the build unless you provide deterministic options, a curated Mapper, or explicitly accept a costly runtime LLM call per item.</p>
  </div>
</div>

OAuth-backed host connections keep account and credential authority outside pipeline values. Their
host APIs and lifecycle remain explicitly experimental; that concern is independent of whether an
application capability came from MCP, GraphQL, or OpenAPI. See
[SaaS Integration](/value/saas-integration) for the complete model.

## The Core Makes the Headline Credible

“Build with AI” is the new value proposition. “Run with guarantees” comes from the architecture:
explicit business types, a functional core, compiler-owned topology, generated boundaries, semantic
Query/Command/Await effects, durable identity, captured observations, and replayable execution.

The [Functional Core, Imperative Shell](/architecture/fcis) page explains the model. For the
skeptical version, take a coffee break with
[Is Java now part of the architecture contract?](/architecture/coffee-machine/the-spiky-bits/java-and-other-languages),
[AI and boundary safety](/architecture/coffee-machine/the-spiky-bits/ai-and-boundary-safety),
[AI and machine-readable contracts](/architecture/coffee-machine/the-spiky-bits/ai-and-machine-readable-contracts),
or [hiding I/O without hiding reality](/architecture/coffee-machine/why-tpf-exists/hiding-io-without-hiding-reality).

## Working Proofs

- [Polyglot Cross-Language Proof](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/polyglot-proof) — byte-identical contracts, exact `int64`/`decimal` fidelity, `1:1`/`1:N`/`N:1`/full-duplex `N:N` streaming, Tier-2 Connectors with secret isolation, Await, `SIGKILL` recovery, and DynamoDB equivalence across TypeScript, Python, and PHP 8.2+.
- [Spring Foreign Host Proof](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/spring-foreign-host-proof) — ordinary Spring Boot `@Service` beans running behind TPF's single execution engine via `pipelineframework-spring-host-starter`.
- [Callable Loop Proof](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/callable-loop-proof) — a reusable Block owning typed decision, dynamic Query/Command routing, trusted context, reduction, completion, and bounded recursion while the application supplies authority.
- [QuickBooks Collections Briefing](https://github.com/The-Pipeline-Framework/pipelineframework-reference-implementations/tree/main/quickbooks-collections-briefing) — a read-only QuickBooks Online briefing through an imported MCP operation and a host-managed process boundary.
- [GraphQL Block Proof](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/graphql-block-proof) — the production `graphql-agent` Block running persisted Query → Mutation → typed completion with application-owned documents, connections, and Command authority.
- [CSV Kafka Payments](https://github.com/The-Pipeline-Framework/csv-kafka-payments) — the broader runtime proof for streaming, rejection, async provider work, lineage, replay, and operational evidence.

Browse the [Examples Guide](/develop/examples/) for the complete catalogue and what each example
proves.

## Choose a Path

- [Author flows in The Pipeline Language (`.tpl`)](/develop/pipeline-language/)
- [Build in TypeScript, Python, PHP, or Spring Boot](/develop/polyglot/)
- [Build AI and agentic applications](/value/ai-and-agentic-applications)
- [Connect SaaS capabilities](/value/saas-integration)
- [Pipeline Template (YAML v3) reference](/develop/pipeline-template/)
- [Use Connectors](/develop/connectors/), [Blocks](/develop/blocks/), and [Expansions](/develop/expansions/)
- [Operate with telemetry and replay](/operate/observability/)
