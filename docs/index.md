---
layout: home
title: The Pipeline Framework — Build with AI. Run with guarantees.
description: Open-source framework for typed AI and distributed applications. Author architecture once in The Pipeline Language (.tpl) and write pure business logic in Java, Spring Boot, TypeScript, Python, or PHP.

hero:
  name: Build with AI.
  text: Run with guarantees.
  tagline: "Author your application flow once in The Pipeline Language (.tpl). Keep pure typed business logic in TypeScript, Python, PHP, Spring Boot, or Quarkus Java while TPF handles retries, streaming, durable waits, and replay."
  actions:
    - theme: brand
      text: Get Started with TPL
      link: /develop/pipeline-language/
    - theme: alt
      text: Try the Replay Viewer
      link: /replay-viewer/
---

<div class="tpf-band tpf-band--strip">
  <div class="tpf-band__inner">
    <div class="tpf-stack-ribbon" aria-label="Supported languages and boundaries">
      <div class="tpf-stack-ribbon__group">
        <span class="tpf-stack-ribbon__label">Business logic</span>
        <span class="tpf-stack-ribbon__list">Quarkus Java <em>·</em> Spring Boot <em>·</em> TypeScript <em>·</em> Python <em>·</em> PHP</span>
      </div>
      <div class="tpf-stack-ribbon__divider" aria-hidden="true"></div>
      <div class="tpf-stack-ribbon__group">
        <span class="tpf-stack-ribbon__label">Boundaries</span>
        <span class="tpf-stack-ribbon__list">MCP <em>·</em> GraphQL <em>·</em> OpenAPI <em>·</em> Kafka <em>·</em> SQS <em>·</em> Lambda <em>·</em> OTel</span>
      </div>
    </div>
  </div>
</div>

<HomeScrollStory />

<HomeBlueprintExplorer />

<section class="tpf-band tpf-band--obsidian tpf-replay-chapter">
<div class="tpf-band__inner">
<div class="tpf-replay-split tpf-reveal">
<div class="tpf-replay-split__copy">
<p class="tpf-eyebrow tpf-eyebrow--dark">A MODEL ANSWER IS NOT ENOUGH</p>
<h2 class="tpf-display-h2 tpf-display-h2--dark">See the execution behind it</h2>
<p class="tpf-lead tpf-lead--dark">TPF records the typed path from accepted input through external observations, effects, waits, retries, and completion. The replay viewer turns an AI-assisted or distributed run into evidence you can inspect rather than a story you have to trust.</p>
<div class="tpf-replay-split__actions">
<a class="tpf-btn-primary" href="/replay-viewer/">Open the replay viewer</a>
<a class="tpf-btn-dark-ghost" href="/value/operational-confidence">Explore the guarantees →</a>
</div>
</div>
<HomeReplayVideo />
</div>
<div class="tpf-guarantees-row tpf-reveal">
<div class="tpf-guarantee-col">
<p class="tpf-guarantee-col__tag">AI &amp; Boundaries</p>
<h3>Typed AI decisions, bounded loops</h3>
<p>Ask a model for one schema-checked <a href="/develop/extension/llm-query">LLM Query</a>, compose policy and approvals in <a href="/value/ai-and-agentic-applications">business-shaped agentic loops</a>, and track provider token cost without re-billing on replay.</p>
</div>
<div class="tpf-guarantee-col">
<p class="tpf-guarantee-col__tag">Execution Semantics</p>
<h3>Reads, effects, and waits stay distinct</h3>
<p><a href="/architecture/data-architecture/query-command">Query</a> captures observations, Command owns idempotent effects, and Await suspends durably—while <a href="/value/extensibility-and-platform">Blocks and Expansions</a> package verified flows cleanly.</p>
</div>
<div class="tpf-guarantee-col">
<p class="tpf-guarantee-col__tag">Integration Capability Families</p>
<h3>MCP, GraphQL &amp; OpenAPI under host authority</h3>
<p>Import governed <a href="/develop/extension/mcp-connector-import">MCP</a> tools, reuse the <a href="/develop/extension/graphql-connector">GraphQL Expansion</a> agent loop, or compile <a href="/value/saas-integration">OpenAPI Expansion</a> operations with native <code>await</code>—keeping experimental <a href="/develop/oauth-connections/">OAuth connections</a> behind the host boundary.</p>
</div>
</div>
</div>
</section>

<section class="tpf-band tpf-band--light tpf-languages-chapter">
  <div class="tpf-band__inner">
    <div class="tpf-reveal">
      <p class="tpf-eyebrow">POLYGLOT BY DESIGN</p>

## Write in Your Language

<p class="tpf-lead">
  Every team keeps its own language, idioms, and test runner—even mixing languages in a single pipeline—while sharing one <code>.tpl</code> contract and execution engine. Non-JVM teams generate stubs and crash-test full pipelines locally with the standalone native <code>tpf</code> CLI, with no JDK, Maven, or Docker required.
</p>
    </div>

<div class="tpf-lang-grid">
  <a class="tpf-lang-card tpf-lang-card--native" href="/develop/pipeline-language/">
    <div class="tpf-card-head">
      <h3>Quarkus Java</h3>
      <span class="tpf-card-tag tpf-card-tag--accent">Native Engine</span>
    </div>
    <p>Compile <code>.tpl</code> directly into native Quarkus services, generated gRPC/REST/Lambda shells, and GraalVM executables with compile-time diagnostics.</p>
  </a>
  <a class="tpf-lang-card" href="/develop/spring-support">
    <div class="tpf-card-head">
      <h3>Spring Boot</h3>
      <span class="tpf-card-tag">Foreign Host</span>
    </div>
    <p>Keep existing <code>@Service</code> beans, dependencies, and Spring tests. Annotate methods with <code>@TpfFunction</code>—without pulling in Quarkus, Vert.x, or Mutiny.</p>
  </a>
  <a class="tpf-lang-card" href="/develop/polyglot/typescript">
    <div class="tpf-card-head">
      <h3>TypeScript (Node 22+)</h3>
      <span class="tpf-card-tag">Zero Deps</span>
    </div>
    <p>Author plain <code>async</code> functions and generators with exact <code>bigint</code> and decimal fidelity. Test with <code>node --test</code> or Vitest via <code>tpf dev</code>.</p>
  </a>
  <a class="tpf-lang-card" href="/develop/polyglot/python">
    <div class="tpf-card-head">
      <h3>Python 3.11+</h3>
      <span class="tpf-card-tag">No JVM Locally</span>
    </div>
    <p>Write typed functions over frozen <code>@dataclass</code> models and native <code>Decimal</code>. Unit-test with <code>pytest</code> and plug in Python ML SDKs cleanly.</p>
  </a>
  <a class="tpf-lang-card" href="/develop/polyglot/php">
    <div class="tpf-card-head">
      <h3>PHP 8.2+</h3>
      <span class="tpf-card-tag">Zero Packages</span>
    </div>
    <p>Write <code>final readonly</code> value classes and standard generators with zero Composer dependencies. Test straight with PHPUnit and stream via <code>tpf dev</code>.</p>
  </a>
</div>

<div class="tpf-quickstart-spacer tpf-reveal">
  <HomeQuickstartTabs agent-command="gh skill install The-Pipeline-Framework/pipelineframework tpf-authoring --allow-hidden-dirs" />
</div>

<div class="tpf-editorial-close tpf-reveal">
  <div>
    <p class="tpf-eyebrow">ARCHITECTURE &amp; SCEPTICAL READING</p>
    <h2 class="tpf-editorial-close__title">The core makes the headline credible</h2>
    <p class="tpf-editorial-close__body">
      “Build with AI” is the new value proposition. “Run with guarantees” comes from the architecture:
      explicit business types, a functional core, compiler-owned topology, semantic
      <GlossaryTooltip description="A%20captured%20read%20of%20external%20reality%20that%20can%20be%20replayed%20without%20repeating%20the%20provider%20call.">Query</GlossaryTooltip>/<GlossaryTooltip description="An%20explicit%20logical%20side%20effect%20with%20idempotent%20identity%20and%20reconciliation%20semantics.">Command</GlossaryTooltip>/Await effects, and replayable execution.
      Read <a href="/architecture/fcis">Functional Core, Imperative Shell</a>—or take a coffee break with
      <a href="/architecture/coffee-machine/the-spiky-bits/java-and-other-languages">Is Java now part of the architecture contract?</a>,
      <a href="/architecture/coffee-machine/the-spiky-bits/ai-and-boundary-safety">AI and boundary safety</a>, or
      <a href="/architecture/coffee-machine/why-tpf-exists/hiding-io-without-hiding-reality">hiding I/O without hiding reality</a>.
    </p>
  </div>
</div>

  </div>
</section>
