<!--
  Copyright (c) 2023-2026 Mariano Barcia

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

<template>
  <footer class="tpf-footer">
    <div class="tpf-footer__inner">
      <div class="tpf-footer__brand">
        <a class="tpf-footer__brand-link" href="/">
          <img
            class="tpf-footer__logo tpf-footer__logo--light"
            src="/logo-mark-light.svg"
            alt=""
            width="44"
            height="17"
          />
          <img
            class="tpf-footer__logo tpf-footer__logo--dark"
            src="/logo-mark-dark.svg"
            alt=""
            width="44"
            height="17"
          />
          <span>The Pipeline Framework</span>
        </a>
        <p class="tpf-footer__tagline">
          Build with AI. Run with guarantees. One portable Pipeline Language (<code>.tpl</code>) across
          Java, Spring Boot, TypeScript, Python, and PHP.
        </p>
        <p class="tpf-footer__meta">
          Open-source under the
          <a href="https://github.com/The-Pipeline-Framework/pipelineframework/blob/main/LICENSE" target="_blank" rel="noopener noreferrer">
            Apache-2.0 License
          </a>.
        </p>
      </div>

      <nav class="tpf-footer__columns" aria-label="Footer">
        <div class="tpf-footer__col">
          <h2 class="tpf-footer__heading">Start Building</h2>
          <ul>
            <li><a href="/develop/pipeline-language/">The Pipeline Language (TPL)</a></li>
            <li><a href="/develop/polyglot/">Polyglot Guide (TS, Python, PHP)</a></li>
            <li><a href="/develop/spring-support">Spring Boot Host</a></li>
            <li><a href="/deploy/cli-installation">Install the <code>tpf</code> CLI</a></li>
            <li><a href="/deploy/managed-hosting">Self-Host vs. Managed Hosting</a></li>
            <li>
              <a href="https://runtpf.com" target="_blank" rel="noopener noreferrer">
                Managed Hosting (runtpf.com) ↗
              </a>
            </li>
            <li><a href="/replay-viewer/">Interactive Replay Viewer</a></li>
          </ul>
        </div>

        <div class="tpf-footer__col">
          <h2 class="tpf-footer__heading">Architecture &amp; Capabilities</h2>
          <ul>
            <li><a href="/value/ai-and-agentic-applications">AI &amp; Agentic Applications</a></li>
            <li><a href="/value/saas-integration">SaaS Integration (MCP, GraphQL, OpenAPI)</a></li>
            <li><a href="/architecture/fcis">Functional Core, Imperative Shell</a></li>
            <li><a href="/architecture/coffee-machine/">The Coffee Machine</a></li>
            <li><a href="/develop/examples/">Working Proofs &amp; Examples</a></li>
          </ul>
        </div>

        <div class="tpf-footer__col">
          <h2 class="tpf-footer__heading">Open Source &amp; Reference</h2>
          <ul>
            <li>
              <a href="https://github.com/The-Pipeline-Framework/pipelineframework" target="_blank" rel="noopener noreferrer">
                GitHub Repository
              </a>
            </li>
            <li>
              <a href="https://github.com/The-Pipeline-Framework/pipelineframework/discussions" target="_blank" rel="noopener noreferrer">
                GitHub Discussions
              </a>
            </li>
            <li>
              <a href="https://github.com/The-Pipeline-Framework/pipelineframework/releases" target="_blank" rel="noopener noreferrer">
                Releases &amp; Changelog
              </a>
            </li>
            <li><a href="/glossary">Glossary</a></li>
            <li><a href="/decisions/">Architectural Decisions (ADRs)</a></li>
            <li><a href="/evolve/">Internals &amp; Evolution</a></li>
          </ul>
        </div>
      </nav>
    </div>

    <div class="tpf-footer__bottom">
      <p>Copyright © 2023–present Mariano Barcia and The Pipeline Framework contributors.</p>
      <p>
        <a href="/versions/">Versioned Docs</a>
        <span aria-hidden="true"> · </span>
        <a href="https://github.com/The-Pipeline-Framework/pipelineframework/issues" target="_blank" rel="noopener noreferrer">
          Report an Issue
        </a>
      </p>
    </div>
  </footer>
</template>
