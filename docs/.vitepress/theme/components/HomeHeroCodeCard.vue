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
  <div class="tpf-hero-card" aria-label="Example pipeline authored in The Pipeline Language">
    <div class="tpf-hero-card__chrome">
      <div class="tpf-hero-card__title">
        <img
          src="/logo-mark-dark.svg"
          alt=""
          width="36"
          height="14"
          class="tpf-hero-card__mark"
        />
        <span class="tpf-hero-card__file">pipeline.tpl</span>
      </div>
      <span class="tpf-hero-card__badge">Compile-checked contract</span>
    </div>

    <pre class="tpf-hero-card__code"><code><span class="tok-kw">app</span> <span class="tok-str">"ProductVideo"</span> <span class="tok-kw">via</span> local <span class="tok-kw">on</span> compute

<span class="tok-kw">pipeline of</span> <span class="tok-type">VideoResult</span>: main
  <span class="tok-verb">ingest</span>   <span class="tok-type">VideoRequest</span>
  <span class="tok-kw">query</span>    <span class="tok-type">ProductDetails</span>  <span class="tok-kw">using</span> image-io.fetch<span class="tok-ver">@1</span>
  <span class="tok-kw">query</span>    <span class="tok-type">PreparedProduct</span> <span class="tok-kw">using</span> script-llm.decide<span class="tok-ver">@1</span>
  <span class="tok-verb">validate</span> <span class="tok-type">ScriptedProduct</span>
  <span class="tok-kw">command</span>  <span class="tok-type">ScriptedProduct</span> <span class="tok-kw">using</span> speech-io.synthesize<span class="tok-ver">@1</span>
  <span class="tok-kw">command</span>  <span class="tok-type">VoicedProduct</span>   <span class="tok-kw">using</span> video-io.compose<span class="tok-ver">@1</span></code></pre>

    <div class="tpf-hero-card__footer">
      <div class="tpf-hero-card__meta-row">
        <span class="tpf-hero-card__dot tpf-hero-card__dot--blue" aria-hidden="true"></span>
        <span>Pure steps in TS, Python, PHP, Spring, or Quarkus</span>
      </div>
      <div class="tpf-hero-card__meta-row">
        <span class="tpf-hero-card__dot tpf-hero-card__dot--green" aria-hidden="true"></span>
        <span>Retries · Streaming · Durable Await · Replay</span>
      </div>
    </div>
  </div>
</template>
