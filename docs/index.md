---
layout: home
title: The Pipeline Framework — Build with AI. Run with guarantees.
description: Open-source framework for typed AI and distributed applications. Author architecture once in The Pipeline Language (.tpl) and write pure business logic in Java, Spring Boot, TypeScript, Python, or PHP.

hero:
  name: Build with AI.
  text: Run with guarantees.
  tagline: "One architecture language (.tpl). Plain business logic in TypeScript, Python, PHP, Spring Boot, or Quarkus."
---

<HomeScrollStory />

<section id="start" class="tpf-band tpf-band--start" aria-labelledby="tpf-start-heading">
  <div class="tpf-band__inner">
    <div class="tpf-start-intro">
      <p class="tpf-eyebrow">Start in minutes</p>
      <h2 id="tpf-start-heading" class="tpf-display-h2 tpf-start-heading">Get Started</h2>
      <p class="tpf-lead">
        Pair the <strong>Agent Skill</strong> with your AI coding assistant to author <code>pipeline.tpl</code>, use the standalone <strong><code>tpf</code> CLI</strong> to generate typed stubs and run locally, then host with zero plumbing.
      </p>
    </div>
    <HomeQuickstartTabs agent-command="gh skill install The-Pipeline-Framework/pipelineframework tpf-authoring --allow-hidden-dirs" />
  </div>
</section>

<HomeBlueprintExplorer />

<HomeLiveDemo />

<section class="tpf-band tpf-band--obsidian tpf-replay-chapter">
<div class="tpf-band__inner">
<div class="tpf-replay-split tpf-reveal">
<div class="tpf-replay-split__copy">
<h2 class="tpf-display-h2 tpf-display-h2--dark">See every execution</h2>
<p class="tpf-lead tpf-lead--dark">Every input, external read, command effect, wait, cached output, and retry is captured as inspectable replay evidence.</p>
<div class="tpf-replay-split__actions">
<a class="tpf-btn-dark-ghost" href="/replay-viewer/">Open the replay viewer →</a>
</div>
</div>
<HomeReplayVideo />
</div>
<div class="tpf-guarantees-row tpf-reveal">
<div class="tpf-guarantee-col">
<h3>Monolith locally, distributed in production</h3>
<p>Run the whole pipeline in one local process, then deploy unchanged business logic as microservices on <a href="/value/deployment-evolution">compute (EKS) or functions (Lambda)</a>.</p>
</div>
<div class="tpf-guarantee-col">
<h3>Durable streaming &amp; multi-protocol await</h3>
<p>Backpressured streaming (<code>*</code>) and durable <a href="/architecture/await-boundaries">await</a> over REST, gRPC, Kafka, SQS, or Interaction APIs—surviving restarts automatically.</p>
</div>
<div class="tpf-guarantee-col">
<h3>Automatic persistence, caching &amp; replay</h3>
<p>Side-effect plugins handle <a href="/architecture/persistence">persistence</a> and <a href="/architecture/caching/">caching</a> outside pure business logic—storing records and making executions replayable out of the box.</p>
</div>
<div class="tpf-guarantee-col">
<h3>Built-in resilience</h3>
<p><a href="/architecture/execution-safety">Circuit breakers, health checks, deadlines, and a retry-amplification killswitch</a> protect your pipeline and downstream providers automatically.</p>
</div>
<div class="tpf-guarantee-col">
<h3>Operational &amp; business telemetry OoTB</h3>
<p>Emits OpenTelemetry traces, step metrics, and domain-level <a href="/value/operational-confidence">business telemetry</a> automatically from every typed stage.</p>
</div>
<div class="tpf-guarantee-col">
<h3>Integration Capability Families &amp; typed AI</h3>
<p>Schema-checked <a href="/develop/extension/llm-query">LLM Queries</a>, governed <a href="/develop/extension/mcp-connector-import">MCP</a> tools, the <a href="/develop/extension/graphql-connector">GraphQL Expansion</a>, and <a href="/value/saas-integration">OpenAPI Expansion</a> with native <code>await</code>—keeping credentials and <a href="/develop/oauth-connections/">OAuth connections</a> on the host.</p>
</div>
</div>
</div>
</section>

<section class="tpf-band tpf-band--light tpf-languages-chapter">
  <div class="tpf-band__inner">
    <div class="tpf-reveal">

## Write in Your Language

<p class="tpf-lead">
  Mix languages in one pipeline. Run locally with the native <code>tpf</code> CLI—no JVM or Docker required.
</p>
    </div>

<div class="tpf-lang-grid">
  <a class="tpf-lang-card tpf-lang-card--native" href="/develop/pipeline-language/">
    <h3>Quarkus Java</h3>
    <p>Compile <code>.tpl</code> straight into Quarkus services, gRPC/REST/Lambda shells, and GraalVM binaries.</p>
  </a>
  <a class="tpf-lang-card" href="/develop/spring-support">
    <h3>Spring Boot</h3>
    <p>Keep your <code>@Service</code> beans and Spring tests with <code>@TpfFunction</code>—no Quarkus runtime required.</p>
  </a>
  <a class="tpf-lang-card" href="/develop/polyglot/typescript">
    <h3>TypeScript</h3>
    <p>Plain <code>async</code> functions on Node 22+ with exact <code>bigint</code> and decimal fidelity.</p>
  </a>
  <a class="tpf-lang-card" href="/develop/polyglot/python">
    <h3>Python</h3>
    <p>Typed functions over frozen <code>@dataclass</code> models, native <code>Decimal</code>, and <code>pytest</code>.</p>
  </a>
  <a class="tpf-lang-card" href="/develop/polyglot/php">
    <h3>PHP 8.2+</h3>
    <p>Zero-dependency <code>final readonly</code> value classes and generators tested straight with PHPUnit.</p>
  </a>
</div>

  </div>
</section>
