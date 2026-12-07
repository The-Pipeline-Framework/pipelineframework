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

<script setup>
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'

const chapters = [
  {
    id: 'flow',
    step: '01',
    title: 'The flow',
    body: 'Reads (query), external effects (command), and pure business steps stay unmistakably distinct.',
    filename: 'pipeline.tpl · Application Flow',
    lang: 'tpl',
    highlightNote: 'One compile-checked execution graph.',
    code: `module demo.video
app "ProductVideo" via local on compute

pipeline of VideoResult: main
  ingest   VideoRequest
  query    ProductDetails  using image-io.fetch@1
  command  FetchedProduct  using video-io.artwork@1
  query    PreparedProduct using script-llm.decide@1
  validate ScriptedProduct
  command  ScriptedProduct using speech-io.synthesize@1
  command  VoicedProduct   using video-io.compose@1`
  },
  {
    id: 'types',
    step: '02',
    title: 'Canonical types',
    body: 'Declared once; compiled to TS, Python, PHP, and Java with exact precision.',
    filename: 'pipeline.tpl · Canonical Records',
    lang: 'tpl',
    highlightNote: 'Generates types.ts, types.py, types.php, Java records, and lockfile.',
    code: `record ProductDetails
  jobId:        string
  title:        string
  price:        string
  specs:        list<string>
  frames:       list<Frame>
  affiliateUrl: string

record ScriptBeat
  narration: string
  caption:   string

record ScriptedProduct
  prepared: PreparedProduct
  beats:    list<ScriptBeat>`
  },
  {
    id: 'boundaries',
    step: '03',
    title: 'Connectors & purity',
    body: 'Models, APIs, timeouts, and secrets stay on connectors—keeping business logic pure and testable.',
    filename: 'pipeline.tpl · Connectors',
    lang: 'tpl',
    highlightNote: 'Business functions never touch HTTP clients or credentials.',
    code: `connector script-llm = llm.query@1 (
  protocol     = "ollama",
  model        = "gemma4:12b-it-qat",
  apiKeySecret = "llm-api-key",
  temperature  = 0,
  maxTokens    = 650,
  promptPath   = "product",
  carryFields  = (prepared = "."),
  systemPrompt = "Write a 3-beat product script..."
)

connector video-io = polyglot.connector@1 (
  connection = "media-host",
  timeoutMs  = 110000
)`
  },
  {
    id: 'business',
    step: '04',
    title: 'Plain functions',
    body: 'Ordinary, unit-testable functions in your language. Zero workflow SDK imports.',
    hasLanguages: true,
    highlightNote: 'validateShortScript from MokapotLabs/product-video-genai.',
    variants: {
      typescript: {
        label: 'TypeScript',
        filename: 'node/src/pipeline/validate-short-script.ts',
        lang: 'ts',
        code: `import type { ScriptedProduct } from '../../generated/types.ts';
import { mockScript } from '../adapter/mock-script.ts';
import { validateBeats } from '../adapter/script-format.ts';

export function validateShortScript(
  scripted: ScriptedProduct
): ScriptedProduct {
  try {
    const beats = validateBeats(scripted.beats);
    return { prepared: scripted.prepared, beats };
  } catch {
    const beats = mockScript(scripted.prepared.product);
    return { prepared: scripted.prepared, beats };
  }
}`
      },
      python: {
        label: 'Python',
        filename: 'python/product_video/pipeline/validate_short_script.py',
        lang: 'py',
        code: `from generated import types as t
from ..adapter.mock_script import MockScriptAdapter
from ..adapter.script_format import validate_beats

class ValidateShortScriptStep:
    def __call__(
        self, scripted: t.ScriptedProduct
    ) -> t.ScriptedProduct:
        try:
            beats = validate_beats(scripted.beats)
        except RuntimeError:
            beats = MockScriptAdapter().generate(
                scripted.prepared.product
            )
        return t.ScriptedProduct(
            prepared=scripted.prepared,
            beats=tuple(beats),
        )`
      },
      php: {
        label: 'PHP 8.2+',
        filename: 'php/src/Pipeline/ValidateShortScriptStep.php',
        lang: 'php',
        code: `<?php
declare(strict_types=1);

namespace ProductVideo\\Pipeline;

use ProductVideo\\Adapter\\{MockScriptAdapter, ScriptFormat};
use Tpf\\ProductVideo\\ScriptedProduct;

final class ValidateShortScriptStep
{
    public function __invoke(
        ScriptedProduct $input
    ): ScriptedProduct {
        try {
            $beats = ScriptFormat::validateBeats($input->beats);
        } catch (\\RuntimeException) {
            $beats = (new MockScriptAdapter())
                ->generate($input->prepared->product);
        }
        return new ScriptedProduct(
            prepared: $input->prepared,
            beats: $beats,
        );
    }
}`
      },
      spring: {
        label: 'Spring Boot',
        filename: 'spring/src/main/java/demo/video/ProductFunctions.java',
        lang: 'java',
        code: `@Service
public class ProductFunctions {

    @TpfFunction(stepId = "validate-short-script")
    public ScriptedProduct validateScript(
        ScriptedProduct script
    ) {
        try {
            var beats = validateBeats(script.beats());
            return new ScriptedProduct(script.prepared(), beats);
        } catch (IllegalArgumentException invalid) {
            var fallback = mock(script.prepared().product());
            return new ScriptedProduct(script.prepared(), fallback);
        }
    }
}`
      }
    }
  }
]

const activeIndex = ref(0)
const selectedLang = ref('typescript')
const copied = ref(false)
const triggerRefs = ref([])
let rafId = 0
let copyTimer = null
let programmaticTargetY = null
let programmaticTimer = null

const activeChapter = computed(() => chapters[activeIndex.value] ?? chapters[0])

const activeView = computed(() => {
  const ch = activeChapter.value
  if (ch.hasLanguages) {
    const v = ch.variants[selectedLang.value] ?? ch.variants.typescript
    return {
      filename: v.filename,
      lang: v.lang,
      code: v.code,
      note: ch.highlightNote
    }
  }
  return {
    filename: ch.filename,
    lang: ch.lang,
    code: ch.code,
    note: ch.highlightNote
  }
})

const TPL_KEYWORDS = new Set([
  'module', 'app', 'connector', 'record', 'union', 'pipeline', 'of',
  'query', 'command', 'await', 'using', 'via', 'on', 'use', 'block', 'match', 'parallel', 'join'
])

const CODE_KEYWORDS = new Set([
  'import', 'type', 'from', 'export', 'function', 'try', 'catch', 'return',
  'class', 'def', 'public', 'final', 'new', 'namespace', 'use', 'declare'
])

const PRIMITIVES = new Set([
  'string', 'uuid', 'decimal', 'int64', 'int32', 'bool', 'list', 'local', 'compute', 'rest', 'grpc'
])

function tokenizeLine(line, lang) {
  const trimmed = line.trimStart()
  if (trimmed.startsWith('//') || trimmed.startsWith('#')) {
    return [{ text: line, cls: 'tok-cmt' }]
  }
  const keywords = lang === 'tpl' ? TPL_KEYWORDS : CODE_KEYWORDS
  const pattern = /("[^"]*"|'[^']*'|@[A-Za-z0-9_]+|\b[A-Za-z_][A-Za-z0-9_-]*\b|\b\d+(?:\.\d+)?\b|[=:*->]+)/g
  const tokens = []
  let last = 0
  for (const match of line.matchAll(pattern)) {
    const start = match.index ?? 0
    if (start > last) {
      tokens.push({ text: line.slice(last, start), cls: '' })
    }
    const word = match[0]
    let cls = ''
    if (word.startsWith('"') || word.startsWith("'")) cls = 'tok-str'
    else if (word.startsWith('@')) cls = 'tok-ver'
    else if (keywords.has(word)) cls = 'tok-kw'
    else if (PRIMITIVES.has(word)) cls = 'tok-prim'
    else if (/^[A-Z][A-Za-z0-9_]*$/.test(word)) cls = 'tok-type'
    else if (/^\d/.test(word)) cls = 'tok-num'
    else if (/^[=:*->]+$/.test(word)) cls = 'tok-op'
    tokens.push({ text: word, cls })
    last = start + word.length
  }
  if (last < line.length) {
    tokens.push({ text: line.slice(last), cls: '' })
  }
  return tokens
}

const highlightedLines = computed(() =>
  activeView.value.code.split('\n').map((line) => tokenizeLine(line, activeView.value.lang))
)

function linesForChapter(ch) {
  const src = ch.hasLanguages
    ? (ch.variants[selectedLang.value] ?? ch.variants.typescript)
    : ch
  return src.code.split('\n').map((line) => tokenizeLine(line, src.lang))
}

function getFocalY() {
  return Math.min(window.innerHeight * 0.33, 290)
}

function clearProgrammaticScroll() {
  programmaticTargetY = null
  clearTimeout(programmaticTimer)
  programmaticTimer = null
}

function selectChapter(index) {
  activeIndex.value = index
  copied.value = false
  clearTimeout(copyTimer)

  if (typeof window === 'undefined') return
  const target = triggerRefs.value[index]
  if (!target) return

  const rect = target.getBoundingClientRect()
  const maxScrollY = Math.max(0, document.documentElement.scrollHeight - window.innerHeight)
  const targetCenterY = window.scrollY + rect.top + rect.height * 0.5
  const destinationY = Math.min(maxScrollY, Math.max(0, Math.round(targetCenterY - getFocalY())))

  clearProgrammaticScroll()
  if (Math.abs(destinationY - window.scrollY) <= 4) return

  const prefersReducedMotion = window.matchMedia?.('(prefers-reduced-motion: reduce)').matches ?? false
  if (!prefersReducedMotion) {
    programmaticTargetY = destinationY
    programmaticTimer = window.setTimeout(() => {
      clearProgrammaticScroll()
    }, 700)
  }

  window.scrollTo({
    top: destinationY,
    behavior: prefersReducedMotion ? 'auto' : 'smooth'
  })
}

function selectLang(lang) {
  selectedLang.value = lang
  copied.value = false
  clearTimeout(copyTimer)
}

async function copyCode() {
  if (typeof navigator === 'undefined' || !navigator.clipboard) return
  try {
    await navigator.clipboard.writeText(activeView.value.code)
    copied.value = true
    clearTimeout(copyTimer)
    copyTimer = window.setTimeout(() => {
      copied.value = false
    }, 2000)
  } catch {
    copied.value = false
  }
}

function syncActiveChapterFromScroll() {
  if (typeof window === 'undefined') return
  if (programmaticTargetY !== null) {
    if (Math.abs(window.scrollY - programmaticTargetY) <= 4) {
      clearProgrammaticScroll()
    } else {
      return
    }
  }
  const triggers = triggerRefs.value
  if (!triggers.length) return

  // Keep the focal line fixed relative to the viewport (matching the sticky .tpf-stage
  // upper-middle band) rather than reading stage.getBoundingClientRect(), because stage
  // height varies by chapter and would oscillate when unpinned at the section bottom.
  const focalY = getFocalY()

  let bestIdx = 0
  let bestDistance = Number.POSITIVE_INFINITY

  for (let i = 0; i < triggers.length; i += 1) {
    const el = triggers[i]
    if (!el) continue
    const rect = el.getBoundingClientRect()
    const cardCenter = rect.top + rect.height * 0.5
    const distance = Math.abs(cardCenter - focalY)
    if (distance < bestDistance) {
      bestDistance = distance
      bestIdx = i
    }
  }

  if (activeIndex.value !== bestIdx) {
    activeIndex.value = bestIdx
    copied.value = false
    clearTimeout(copyTimer)
  }
}

function scheduleSync() {
  if (rafId || typeof window === 'undefined') return
  rafId = window.requestAnimationFrame(() => {
    rafId = 0
    syncActiveChapterFromScroll()
  })
}

onMounted(() => {
  if (typeof window === 'undefined') return
  syncActiveChapterFromScroll()
  window.addEventListener('scroll', scheduleSync, { passive: true })
  window.addEventListener('scrollend', clearProgrammaticScroll, { passive: true })
  window.addEventListener('wheel', clearProgrammaticScroll, { passive: true })
  window.addEventListener('touchstart', clearProgrammaticScroll, { passive: true })
  window.addEventListener('resize', scheduleSync, { passive: true })
})

onBeforeUnmount(() => {
  if (typeof window !== 'undefined') {
    window.removeEventListener('scroll', scheduleSync)
    window.removeEventListener('scrollend', clearProgrammaticScroll)
    window.removeEventListener('wheel', clearProgrammaticScroll)
    window.removeEventListener('touchstart', clearProgrammaticScroll)
    window.removeEventListener('resize', scheduleSync)
    if (rafId) window.cancelAnimationFrame(rafId)
  }
  clearProgrammaticScroll()
  clearTimeout(copyTimer)
})
</script>

<template>
  <section class="tpf-band tpf-band--obsidian tpf-story" aria-labelledby="tpf-story-heading">
    <div class="tpf-band__inner">
      <header class="tpf-story__intro tpf-reveal">
        <h2 id="tpf-story-heading" class="tpf-display-h2 tpf-display-h2--dark">
          One architecture language.<br />Every runtime language.
        </h2>
      </header>

      <div class="tpf-story__grid">
        <!-- Left Scrolling Narrative Chapters -->
        <div class="tpf-story__steps">
          <article
            v-for="(ch, idx) in chapters"
            :key="ch.id"
            :data-chapter-index="idx"
            class="tpf-story__step"
            :class="{ 'is-active': activeIndex === idx }"
          >
            <button
              :ref="(el) => { if (el) triggerRefs[idx] = el }"
              type="button"
              class="tpf-story__step-trigger"
              :aria-current="activeIndex === idx ? 'step' : undefined"
              @click="selectChapter(idx)"
            >
              <span class="tpf-story__step-meta">
                <span class="tpf-story__step-num">{{ ch.step }}</span>
              </span>
              <h3 class="tpf-story__step-title">{{ ch.title }}</h3>
              <p class="tpf-story__step-body">{{ ch.body }}</p>
            </button>

            <!-- Inline Mobile Code Block (shown below 960px where sticky stage hides) -->
            <div class="tpf-story__mobile-code">
              <div v-if="ch.hasLanguages" class="tpf-story__lang-row" role="group" aria-label="Business logic language">
                <button
                  v-for="(variant, key) in ch.variants"
                  :key="key"
                  type="button"
                  class="tpf-lang-pill"
                  :aria-pressed="selectedLang === key ? 'true' : 'false'"
                  @click="selectLang(key)"
                >
                  {{ variant.label }}
                </button>
              </div>
              <pre class="tpf-stage__pre"><code><span
                v-for="(tokens, lIdx) in linesForChapter(ch)"
                :key="lIdx"
                class="tpf-code-line"
              ><span class="tpf-line-no" aria-hidden="true">{{ lIdx + 1 }}</span><span class="tpf-line-content"><template v-for="(tok, tIdx) in tokens" :key="tIdx"><span v-if="tok.cls" :class="tok.cls">{{ tok.text }}</span><template v-else>{{ tok.text }}</template></template></span></span></code></pre>
            </div>
          </article>
        </div>

        <!-- Right Sticky Editorial Code Stage (Desktop >= 960px) -->
        <div class="tpf-story__sticky-col">
          <div class="tpf-stage">
            <div class="tpf-stage__top">
              <div class="tpf-stage__progress" aria-label="Walkthrough chapters">
                <button
                  v-for="(ch, idx) in chapters"
                  :key="ch.id"
                  type="button"
                  class="tpf-stage__dot"
                  :class="{ 'is-active': activeIndex === idx }"
                  :aria-label="`Jump to step ${ch.step}: ${ch.title}`"
                  @click="selectChapter(idx)"
                >
                  {{ ch.step }}
                </button>
              </div>
              <button type="button" class="tpf-copy-btn" @click="copyCode">
                {{ copied ? 'Copied' : 'Copy' }}
              </button>
            </div>

            <div class="tpf-stage__filebar">
              <span class="tpf-stage__filename">{{ activeView.filename }}</span>
              <div
                v-if="activeChapter.hasLanguages"
                class="tpf-story__lang-row"
                role="group"
                aria-label="Business logic language"
              >
                <button
                  v-for="(variant, key) in activeChapter.variants"
                  :key="key"
                  type="button"
                  class="tpf-lang-pill"
                  :aria-pressed="selectedLang === key ? 'true' : 'false'"
                  @click="selectLang(key)"
                >
                  {{ variant.label }}
                </button>
              </div>
            </div>

            <div :key="`${activeChapter.id}-${selectedLang}`" class="tpf-stage__code-wrap">
              <pre class="tpf-stage__pre"><code><span
                v-for="(tokens, lIdx) in highlightedLines"
                :key="lIdx"
                class="tpf-code-line"
              ><span class="tpf-line-no" aria-hidden="true">{{ lIdx + 1 }}</span><span class="tpf-line-content"><template v-for="(tok, tIdx) in tokens" :key="tIdx"><span v-if="tok.cls" :class="tok.cls">{{ tok.text }}</span><template v-else>{{ tok.text }}</template></template></span></span></code></pre>
            </div>

            <div class="tpf-stage__footer">
              <span>{{ activeView.note }}</span>
              <a
                href="https://github.com/MokapotLabs/product-video-genai/blob/main/pipeline.tpl"
                target="_blank"
                rel="noopener noreferrer"
              >
                Full repo ↗
              </a>
            </div>
          </div>
        </div>
      </div>
    </div>
    <span class="visually-hidden" aria-live="polite">{{ copied ? 'Code copied to clipboard.' : '' }}</span>
  </section>
</template>
