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
import { computed, ref } from 'vue'

const PRESETS = [
  {
    id: 'grinder',
    label: 'Burr Coffee Grinder',
    payload: {
      title: 'Burr Coffee Grinder',
      brand: 'Meridian Coffee',
      currency: 'EUR',
      price: '129.00',
      rating: '4.7',
      specs: [
        '40 grind settings',
        '38 mm hardened steel conical burrs',
        'Low-retention magnetic catch cup'
      ],
      frameLabels: ['Countertop close-up', 'Precision burr macro', 'Morning pour-over']
    }
  },
  {
    id: 'kiteboard',
    label: 'Drift 138 Kiteboard',
    payload: {
      title: 'Drift 138 Kiteboard',
      brand: 'Northwind Surf',
      currency: 'EUR',
      price: '689.00',
      rating: '4.9',
      specs: [
        'Paulownia wood & carbon stringer core',
        'Double concave bottom for chop control',
        'Tool-free ergonomic strap inserts'
      ],
      frameLabels: ['Atlantic swell launch', 'Carbon flex profile', 'Sunset upwind carve']
    }
  },
  {
    id: 'padel',
    label: 'Arc Carbon Padel Racket',
    payload: {
      title: 'Arc Carbon Padel Racket',
      brand: 'Veloce Court',
      currency: 'EUR',
      price: '219.00',
      rating: '4.8',
      specs: [
        '12K woven carbon face with spin grit',
        'Balanced teardrop sweet spot',
        'Vibration-damping bridge core'
      ],
      frameLabels: ['Court spotlight reveal', '12K carbon texture', 'Match-point smash']
    }
  }
]

const TPL_SOURCE = `app "Product Video Studio" via local on compute
runtime (layout = monolith)

pipeline of VideoStoryboardResult: main
  ingest ProductVideoRequest
  draft ValidatedProduct
    await PendingScriptReview (
      timeout     = 15m,
      idempotency = [reviewId],
      correlation = interactionId,
      transport   = interaction-api
    )
  compose ScriptReviewDecision terminal`

const TPL_KEYWORDS = new Set([
  'app', 'via', 'on', 'runtime', 'pipeline', 'of', 'await', 'terminal', 'ingest', 'draft', 'compose'
])

const PRIMITIVES = new Set(['local', 'compute', 'monolith', 'interaction-api', 'interactionId', 'reviewId'])

function tokenizeTpl(line) {
  const pattern = /("[^"]*"|\b[A-Za-z_][A-Za-z0-9_-]*\b|\b\d+[ms]\b|[=:]+)/g
  const tokens = []
  let last = 0
  for (const match of line.matchAll(pattern)) {
    const start = match.index ?? 0
    if (start > last) tokens.push({ text: line.slice(last, start), cls: '' })
    const word = match[0]
    let cls = ''
    if (word.startsWith('"')) cls = 'tok-str'
    else if (TPL_KEYWORDS.has(word)) cls = 'tok-kw'
    else if (PRIMITIVES.has(word)) cls = 'tok-prim'
    else if (/^[A-Z][A-Za-z0-9_]*$/.test(word)) cls = 'tok-type'
    else if (/^\d/.test(word)) cls = 'tok-num'
    else if (/^[=:]+$/.test(word)) cls = 'tok-op'
    tokens.push({ text: word, cls })
    last = start + word.length
  }
  if (last < line.length) tokens.push({ text: line.slice(last), cls: '' })
  return tokens
}

const highlightedTpl = computed(() => TPL_SOURCE.split('\n').map(tokenizeTpl))

const DEFAULT_REVIEWER_NOTE = 'Keep the opening hook punchy for mobile sound-off viewers.'
const TAB_IDS = ['studio', 'tpl']

const activeTab = ref('studio')
const tabRefs = ref([])
const selectedPresetId = ref(PRESETS[0].id)
const jsonInput = ref(JSON.stringify(PRESETS[0].payload, null, 2))
const reviewerNote = ref(DEFAULT_REVIEWER_NOTE)
const stage = ref('idle') // idle | paused | approved | rejected
const errorMessage = ref('')
const currentRun = ref(null)

function onTabKeydown(event, index) {
  let nextIndex = index
  if (event.key === 'ArrowRight' || event.key === 'ArrowDown') {
    nextIndex = (index + 1) % TAB_IDS.length
  } else if (event.key === 'ArrowLeft' || event.key === 'ArrowUp') {
    nextIndex = (index - 1 + TAB_IDS.length) % TAB_IDS.length
  } else if (event.key === 'Home') {
    nextIndex = 0
  } else if (event.key === 'End') {
    nextIndex = TAB_IDS.length - 1
  } else {
    return
  }
  event.preventDefault()
  activeTab.value = TAB_IDS[nextIndex]
  tabRefs.value[nextIndex]?.focus()
}

function selectPreset(preset) {
  selectedPresetId.value = preset.id
  jsonInput.value = JSON.stringify(preset.payload, null, 2)
  reviewerNote.value = DEFAULT_REVIEWER_NOTE
  errorMessage.value = ''
  stage.value = 'idle'
  currentRun.value = null
}

function formatPrice(currency, price) {
  if (currency === 'EUR') return `€${price}`
  if (currency === 'GBP') return `£${price}`
  if (currency === 'USD') return `$${price}`
  if (currency === 'JPY') return `¥${price}`
  return `${currency} ${price}`
}

function readScalarText(value, fallback, fieldName) {
  if (value === undefined || value === null) return { ok: true, value: fallback }
  if (typeof value === 'string') {
    const trimmed = value.trim()
    return { ok: true, value: trimmed || fallback }
  }
  if (typeof value === 'number' && Number.isFinite(value)) {
    return { ok: true, value: String(value) }
  }
  return { ok: false, error: `Field "${fieldName}" must be a string or finite number.` }
}

function readStringArray(value, fallback, fieldName, minItems = 1) {
  if (value === undefined || value === null) return { ok: true, value: fallback }
  if (!Array.isArray(value)) {
    return { ok: false, error: `Field "${fieldName}" must be an array of strings.` }
  }
  if (value.length === 0) return { ok: true, value: fallback }
  const cleaned = []
  for (const item of value) {
    if (typeof item !== 'string' || !item.trim()) {
      return { ok: false, error: `Every entry in "${fieldName}" must be a non-empty string.` }
    }
    cleaned.push(item.trim())
  }
  if (cleaned.length < minItems) {
    return { ok: false, error: `Field "${fieldName}" requires at least ${minItems} entries.` }
  }
  return { ok: true, value: cleaned }
}

function runPipeline() {
  errorMessage.value = ''
  let parsed
  try {
    parsed = JSON.parse(jsonInput.value)
  } catch {
    errorMessage.value = 'Invalid JSON — fix syntax errors before starting the pipeline.'
    return
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed) || typeof parsed.title !== 'string' || !parsed.title.trim()) {
    errorMessage.value = 'Product JSON must be an object with a non-empty "title" string.'
    return
  }

  const brandCheck = readScalarText(parsed.brand, 'Your Brand', 'brand')
  if (!brandCheck.ok) { errorMessage.value = brandCheck.error; return }
  const currencyCheck = readScalarText(parsed.currency, 'EUR', 'currency')
  if (!currencyCheck.ok) { errorMessage.value = currencyCheck.error; return }
  const priceCheck = readScalarText(parsed.price, '99.00', 'price')
  if (!priceCheck.ok) { errorMessage.value = priceCheck.error; return }
  const ratingCheck = readScalarText(parsed.rating, '4.8', 'rating')
  if (!ratingCheck.ok) { errorMessage.value = ratingCheck.error; return }
  const specsCheck = readStringArray(
    parsed.specs,
    ['Built for everyday reliability', 'Compact modern form factor'],
    'specs'
  )
  if (!specsCheck.ok) { errorMessage.value = specsCheck.error; return }
  const framesCheck = readStringArray(
    parsed.frameLabels,
    ['Opening hero shot', 'Feature close-up', 'Final lifestyle frame'],
    'frameLabels',
    3
  )
  if (!framesCheck.ok) { errorMessage.value = framesCheck.error; return }

  const title = parsed.title.trim()
  const brand = brandCheck.value
  const currency = currencyCheck.value.toUpperCase()
  const price = priceCheck.value
  const rating = ratingCheck.value
  const specs = specsCheck.value
  const frames = framesCheck.value.slice(0, 3)

  const spokenPrice = formatPrice(currency, price)
  const reviewId = `rev_${Math.random().toString(36).slice(2, 10)}`

  currentRun.value = {
    reviewId,
    title,
    brand,
    spokenPrice,
    rating,
    beats: [
      {
        index: 1,
        role: 'Hook',
        timing: '0.0s – 3.2s',
        frameLabel: frames[0],
        caption: `${title} · ${rating}★`,
        narration: `Meet the ${brand} ${title}—built to upgrade your routine in seconds.`
      },
      {
        index: 2,
        role: 'Specs',
        timing: '3.2s – 7.4s',
        frameLabel: frames[1],
        caption: specs.slice(0, 2).join(' · '),
        narration: `Engineered with ${specs[0].toLowerCase()}${specs[1] ? ` and ${specs[1].toLowerCase()}` : ''}.`
      },
      {
        index: 3,
        role: 'CTA',
        timing: '7.4s – 10.5s',
        frameLabel: frames[2],
        caption: `${spokenPrice} · Shop ${brand}`,
        narration: `Available now from ${brand} for ${spokenPrice}.`
      }
    ]
  }
  stage.value = 'paused'
}

function approveAwait() {
  if (!currentRun.value) return
  stage.value = 'approved'
}

function rejectAwait() {
  if (!currentRun.value) return
  stage.value = 'rejected'
}

function resetDemo() {
  stage.value = 'idle'
  currentRun.value = null
  reviewerNote.value = DEFAULT_REVIEWER_NOTE
  errorMessage.value = ''
}

const overallBadge = computed(() => {
  if (stage.value === 'paused') return { text: '202 Paused · Awaiting human approval', cls: 'is-warn' }
  if (stage.value === 'approved') return { text: '200 OK · Storyboard composed', cls: 'is-ok' }
  if (stage.value === 'rejected') return { text: '200 OK · Rejected branch handled', cls: 'is-muted' }
  return { text: 'Ready', cls: 'is-idle' }
})
</script>

<template>
  <section id="live-demo" class="tpf-band tpf-band--demo" aria-labelledby="tpf-demo-heading">
    <div class="tpf-band__inner">
      <div class="tpf-demo-header tpf-reveal">
        <p class="tpf-demo-eyebrow">Interactive walkthrough · Durable human await</p>
        <h2 id="tpf-demo-heading" class="tpf-display-h2">
          Watch a pipeline pause for approval and resume cleanly
        </h2>
        <p class="tpf-lead">
          Turn a product JSON payload into a 3-beat vertical video storyboard. Step 2 parks durably
          at an <code>await</code> boundary until you approve or reject the script—then resumes on
          the exact compiled contract.
        </p>
      </div>

      <div class="tpf-demo-shell">
        <div class="tpf-demo-topbar">
          <div class="tpf-demo-tabs" role="tablist" aria-label="Product Video Studio view">
            <button
              :ref="(el) => { if (el) tabRefs[0] = el }"
              id="demo-tab-studio"
              type="button"
              role="tab"
              class="tpf-demo-tab"
              :tabindex="activeTab === 'studio' ? 0 : -1"
              :aria-selected="activeTab === 'studio'"
              aria-controls="demo-panel-studio"
              @click="activeTab = 'studio'"
              @keydown="onTabKeydown($event, 0)"
            >
              Interactive Studio
            </button>
            <button
              :ref="(el) => { if (el) tabRefs[1] = el }"
              id="demo-tab-tpl"
              type="button"
              role="tab"
              class="tpf-demo-tab"
              :tabindex="activeTab === 'tpl' ? 0 : -1"
              :aria-selected="activeTab === 'tpl'"
              aria-controls="demo-panel-tpl"
              @click="activeTab = 'tpl'"
              @keydown="onTabKeydown($event, 1)"
            >
              pipeline.tpl source
            </button>
          </div>
          <span class="tpf-demo-badge" :class="overallBadge.cls">{{ overallBadge.text }}</span>
        </div>

        <div
          v-if="activeTab === 'studio'"
          id="demo-panel-studio"
          role="tabpanel"
          aria-labelledby="demo-tab-studio"
          class="tpf-demo-grid"
        >
          <div class="tpf-demo-col">
            <h3 class="tpf-demo-step-title">1. Pick a product or edit the JSON</h3>
            <div class="tpf-demo-presets" role="group" aria-label="Sample products">
              <button
                v-for="preset in PRESETS"
                :key="preset.id"
                type="button"
                class="tpf-demo-preset"
                :aria-pressed="selectedPresetId === preset.id"
                @click="selectPreset(preset)"
              >
                {{ preset.label }}
              </button>
            </div>

            <label class="tpf-demo-label" for="tpf-demo-json">Product JSON input</label>
            <textarea
              id="tpf-demo-json"
              v-model="jsonInput"
              class="tpf-demo-textarea"
              rows="12"
              spellcheck="false"
            />

            <p v-if="errorMessage" class="tpf-demo-error" role="alert">{{ errorMessage }}</p>

            <div class="tpf-demo-actions">
              <button type="button" class="tpf-demo-btn-primary" @click="runPipeline">
                {{ stage === 'idle' ? 'Run pipeline' : 'Run again' }}
              </button>
              <button
                v-if="stage !== 'idle'"
                type="button"
                class="tpf-demo-btn-secondary"
                @click="resetDemo"
              >
                Reset
              </button>
            </div>
          </div>

          <div class="tpf-demo-col">
            <h3 class="tpf-demo-step-title">2. Execution &amp; durable Await</h3>

            <ol class="tpf-demo-steps">
              <li class="tpf-demo-card" :class="{ 'is-done': stage !== 'idle' }">
                <div class="tpf-demo-card__head">
                  <strong>Step 1 · Validate product details</strong>
                  <span class="tpf-demo-pill">{{ stage === 'idle' ? 'Pending' : 'Completed' }}</span>
                </div>
                <p>
                  Validates title, brand, spoken price, specs, and 9:16 frame labels against the
                  compiled <code>ProductVideoRequest</code> record.
                </p>
              </li>

              <li
                class="tpf-demo-card"
                :class="{
                  'is-warn': stage === 'paused',
                  'is-done': stage === 'approved' || stage === 'rejected'
                }"
              >
                <div class="tpf-demo-card__head">
                  <strong>Step 2 · Draft 3-beat script &amp; pause at Await</strong>
                  <span class="tpf-demo-pill">
                    {{
                      stage === 'idle'
                        ? 'Pending'
                        : stage === 'paused'
                          ? '202 Paused'
                          : 'Resumed'
                    }}
                  </span>
                </div>
                <p v-if="stage === 'idle'">
                  Drafts Hook, Specs, and CTA beats, then suspends durably via
                  <code>interaction-api</code> without holding a worker open.
                </p>

                <div v-else-if="currentRun" class="tpf-demo-await-box">
                  <p class="tpf-demo-await-meta">
                    Interaction <code>{{ currentRun.reviewId }}</code> ·
                    {{ currentRun.brand }} {{ currentRun.title }} ({{ currentRun.spokenPrice }})
                  </p>
                  <ul class="tpf-demo-beats-list">
                    <li v-for="beat in currentRun.beats" :key="beat.index">
                      <span class="tpf-demo-beat-role">{{ beat.role }}</span>
                      <span>{{ beat.narration }}</span>
                    </li>
                  </ul>

                  <div v-if="stage === 'paused'" class="tpf-demo-review">
                    <label class="tpf-demo-label" for="tpf-demo-note">Reviewer note</label>
                    <input
                      id="tpf-demo-note"
                      v-model="reviewerNote"
                      type="text"
                      class="tpf-demo-input"
                    />
                    <div class="tpf-demo-actions">
                      <button type="button" class="tpf-demo-btn-approve" @click="approveAwait">
                        Approve &amp; compose storyboard
                      </button>
                      <button type="button" class="tpf-demo-btn-secondary" @click="rejectAwait">
                        Reject script
                      </button>
                    </div>
                  </div>
                </div>
              </li>

              <li
                class="tpf-demo-card"
                :class="{
                  'is-done': stage === 'approved',
                  'is-muted': stage === 'rejected'
                }"
              >
                <div class="tpf-demo-card__head">
                  <strong>Step 3 · Compose vertical 9:16 storyboard</strong>
                  <span class="tpf-demo-pill">
                    {{
                      stage === 'approved'
                        ? 'STORYBOARD_READY'
                        : stage === 'rejected'
                          ? 'REJECTED'
                          : 'Waiting'
                    }}
                  </span>
                </div>

                <p v-if="stage === 'idle' || stage === 'paused'">
                  Resumes on the exact release version that started this run and returns a typed
                  <code>VideoStoryboardResult</code>.
                </p>

                <div v-else-if="stage === 'rejected'" class="tpf-demo-rejected">
                  <p>
                    Exhaustive <code>ScriptReviewDecision</code> union took the
                    <code>rejected</code> branch cleanly—no storyboard rendered, full audit trace
                    preserved.
                  </p>
                </div>

                <div v-else-if="stage === 'approved' && currentRun" class="tpf-demo-storyboard">
                  <p class="tpf-demo-storyboard-note">
                    Approved · 9:16 vertical · 10.5s total · Note: "{{ reviewerNote }}"
                  </p>
                  <div class="tpf-demo-frames">
                    <div v-for="beat in currentRun.beats" :key="beat.index" class="tpf-demo-frame">
                      <div class="tpf-demo-frame__top">
                        <span>Beat {{ beat.index }} · {{ beat.role }}</span>
                        <span>{{ beat.timing }}</span>
                      </div>
                      <div class="tpf-demo-frame__scene">{{ beat.frameLabel }}</div>
                      <div class="tpf-demo-frame__caption">{{ beat.caption }}</div>
                    </div>
                  </div>
                </div>
              </li>
            </ol>
          </div>
        </div>

        <div
          v-else
          id="demo-panel-tpl"
          role="tabpanel"
          aria-labelledby="demo-tab-tpl"
          class="tpf-demo-code-wrap"
        >
          <div class="tpf-demo-code-bar">
            <span>product-video-studio · pipeline.tpl</span>
            <span>Compiled contract · durable interaction-api await</span>
          </div>
          <pre class="tpf-demo-pre"><code><span v-for="(tokens, idx) in highlightedTpl" :key="idx" class="tpf-demo-line"><span v-for="(tok, tIdx) in tokens" :key="tIdx" :class="tok.cls">{{ tok.text }}</span>
</span></code></pre>
        </div>

        <div class="tpf-demo-footer">
          <span>
            Browser walkthrough of the compiled <code>.tpl</code> contract.
          </span>
          <a
            href="https://runtpf.com/demo"
            target="_blank"
            rel="noopener noreferrer"
            class="tpf-demo-hosted-link"
          >
            Run this exact app live on managed hosting (runtpf.com/demo) ↗
          </a>
        </div>
      </div>
    </div>
  </section>
</template>

<style scoped>
.tpf-band--demo {
  background: var(--vp-c-bg-soft);
  border-top: 1px solid var(--vp-c-divider);
  border-bottom: 1px solid var(--vp-c-divider);
  padding: clamp(3.5rem, 6vw, 5.5rem) 0;
}

.tpf-demo-header {
  max-width: 760px;
  margin-bottom: 2rem;
}

.tpf-demo-eyebrow {
  margin: 0 0 0.6rem;
  font-size: 0.78rem;
  font-weight: 700;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--vp-c-brand-1);
}

.tpf-demo-shell {
  border: 1px solid var(--vp-c-border);
  border-radius: 16px;
  background: var(--vp-c-bg);
  box-shadow: 0 14px 36px rgb(2 6 23 / 8%);
  overflow: hidden;
}

.dark .tpf-demo-shell {
  background: #0d1320;
  border-color: rgb(148 163 184 / 20%);
  box-shadow: 0 18px 42px rgb(0 0 0 / 38%);
}

.tpf-demo-topbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.75rem;
  padding: 0.9rem 1.25rem;
  border-bottom: 1px solid var(--vp-c-divider);
  background: var(--vp-c-bg-soft);
}

.dark .tpf-demo-topbar {
  background: #111827;
}

.tpf-demo-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem;
}

.tpf-demo-tab {
  appearance: none;
  border: 1px solid var(--vp-c-border);
  border-radius: 999px;
  background: transparent;
  color: var(--vp-c-text-2);
  font-size: 0.86rem;
  font-weight: 600;
  padding: 0.4rem 0.9rem;
  cursor: pointer;
}

.tpf-demo-tab[aria-selected="true"] {
  background: var(--vp-c-brand-1);
  border-color: var(--vp-c-brand-1);
  color: #ffffff;
}

.dark .tpf-demo-tab[aria-selected="true"] {
  color: #0b0f17;
}

.tpf-demo-badge {
  font-family: var(--vp-font-family-mono);
  font-size: 0.78rem;
  font-weight: 600;
  padding: 0.3rem 0.7rem;
  border-radius: 999px;
  border: 1px solid var(--vp-c-border);
  color: var(--vp-c-text-2);
}

.tpf-demo-badge.is-warn {
  border-color: #d97706;
  color: #92400e;
  background: rgb(245 158 11 / 12%);
}

.dark .tpf-demo-badge.is-warn {
  border-color: #fbbf24;
  color: #fde68a;
  background: rgb(245 158 11 / 18%);
}

.tpf-demo-badge.is-ok {
  border-color: #059669;
  color: #065f46;
  background: rgb(16 185 129 / 12%);
}

.dark .tpf-demo-badge.is-ok {
  border-color: #34d399;
  color: #a7f3d0;
  background: rgb(16 185 129 / 18%);
}

.tpf-demo-grid {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(0, 1.15fr);
  gap: 1.5rem;
  padding: 1.35rem;
}

@media (max-width: 900px) {
  .tpf-demo-grid {
    grid-template-columns: 1fr;
  }
}

.tpf-demo-step-title {
  margin: 0 0 0.8rem;
  font-size: 1rem;
  font-weight: 700;
  color: var(--vp-c-text-1);
}

.tpf-demo-presets {
  display: flex;
  flex-wrap: wrap;
  gap: 0.45rem;
  margin-bottom: 0.9rem;
}

.tpf-demo-preset {
  appearance: none;
  border: 1px solid var(--vp-c-border);
  border-radius: 8px;
  background: var(--vp-c-bg-soft);
  color: var(--vp-c-text-1);
  font-size: 0.82rem;
  font-weight: 600;
  padding: 0.38rem 0.72rem;
  cursor: pointer;
}

.tpf-demo-preset[aria-pressed="true"] {
  border-color: var(--vp-c-brand-1);
  background: var(--vp-c-brand-subtle);
  color: var(--vp-c-brand-1);
}

.tpf-demo-label {
  display: block;
  font-size: 0.8rem;
  font-weight: 600;
  color: var(--vp-c-text-2);
  margin-bottom: 0.35rem;
}

.tpf-demo-textarea,
.tpf-demo-input {
  width: 100%;
  box-sizing: border-box;
  border: 1px solid var(--vp-c-border);
  border-radius: 10px;
  background: var(--vp-c-bg-soft);
  color: var(--vp-c-text-1);
  font-family: var(--vp-font-family-mono);
  font-size: 0.8rem;
  line-height: 1.5;
  padding: 0.75rem;
}

.tpf-demo-input {
  font-family: var(--vp-font-family-base);
  font-size: 0.88rem;
  padding: 0.5rem 0.7rem;
  margin-bottom: 0.65rem;
}

.dark .tpf-demo-textarea,
.dark .tpf-demo-input {
  background: #0b0f17;
  border-color: rgb(148 163 184 / 24%);
}

.tpf-demo-error {
  margin: 0.5rem 0 0;
  font-size: 0.85rem;
  color: #dc2626;
}

.dark .tpf-demo-error {
  color: #fca5a5;
}

.tpf-demo-actions {
  display: flex;
  flex-wrap: wrap;
  gap: 0.6rem;
  margin-top: 0.85rem;
}

.tpf-demo-btn-primary,
.tpf-demo-btn-approve,
.tpf-demo-btn-secondary {
  appearance: none;
  border-radius: 9px;
  font-size: 0.88rem;
  font-weight: 600;
  padding: 0.52rem 1rem;
  cursor: pointer;
}

.tpf-demo-btn-primary {
  border: 1px solid var(--vp-c-brand-1);
  background: var(--vp-c-brand-1);
  color: #ffffff;
}

.dark .tpf-demo-btn-primary {
  color: #0b0f17;
}

.tpf-demo-btn-approve {
  border: 1px solid #059669;
  background: #059669;
  color: #ffffff;
}

.tpf-demo-btn-secondary {
  border: 1px solid var(--vp-c-border);
  background: transparent;
  color: var(--vp-c-text-1);
}

.tpf-demo-steps {
  list-style: none;
  margin: 0;
  padding: 0;
  display: flex;
  flex-direction: column;
  gap: 0.8rem;
}

.tpf-demo-card {
  border: 1px solid var(--vp-c-border);
  border-radius: 12px;
  padding: 0.9rem 1rem;
  background: var(--vp-c-bg-soft);
}

.dark .tpf-demo-card {
  background: #111827;
  border-color: rgb(148 163 184 / 20%);
}

.tpf-demo-card.is-warn {
  border-color: #d97706;
}

.tpf-demo-card.is-done {
  border-color: #059669;
}

.tpf-demo-card__head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem;
  margin-bottom: 0.4rem;
}

.tpf-demo-card p {
  margin: 0;
  font-size: 0.86rem;
  line-height: 1.5;
  color: var(--vp-c-text-2);
}

.tpf-demo-pill {
  font-family: var(--vp-font-family-mono);
  font-size: 0.72rem;
  font-weight: 600;
  padding: 0.16rem 0.55rem;
  border-radius: 999px;
  border: 1px solid var(--vp-c-border);
  color: var(--vp-c-text-2);
}

.tpf-demo-await-meta,
.tpf-demo-storyboard-note {
  font-size: 0.8rem !important;
  margin-bottom: 0.55rem !important;
}

.tpf-demo-beats-list {
  list-style: none;
  margin: 0 0 0.75rem;
  padding: 0;
  display: flex;
  flex-direction: column;
  gap: 0.4rem;
  font-size: 0.84rem;
}

.tpf-demo-beats-list li {
  display: grid;
  grid-template-columns: 54px 1fr;
  gap: 0.5rem;
  align-items: baseline;
}

.tpf-demo-beat-role {
  font-family: var(--vp-font-family-mono);
  font-size: 0.74rem;
  font-weight: 700;
  color: var(--vp-c-brand-1);
}

.tpf-demo-frames {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 0.6rem;
}

@media (max-width: 640px) {
  .tpf-demo-frames {
    grid-template-columns: 1fr;
  }
}

.tpf-demo-frame {
  border: 1px solid var(--vp-c-border);
  border-radius: 10px;
  padding: 0.65rem;
  background: var(--vp-c-bg);
  display: flex;
  flex-direction: column;
  gap: 0.45rem;
}

.dark .tpf-demo-frame {
  background: #0b0f17;
}

.tpf-demo-frame__top {
  display: flex;
  justify-content: space-between;
  gap: 0.35rem;
  font-family: var(--vp-font-family-mono);
  font-size: 0.68rem;
  color: var(--vp-c-text-2);
}

.tpf-demo-frame__scene {
  font-size: 0.8rem;
  font-weight: 700;
  color: var(--vp-c-text-1);
}

.tpf-demo-frame__caption {
  font-size: 0.76rem;
  color: var(--vp-c-brand-1);
}

.tpf-demo-code-wrap {
  padding: 1.25rem;
}

.tpf-demo-code-bar {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  gap: 0.5rem;
  font-family: var(--vp-font-family-mono);
  font-size: 0.78rem;
  color: var(--vp-c-text-2);
  margin-bottom: 0.65rem;
}

.tpf-demo-pre {
  margin: 0;
  padding: 1rem 1.15rem;
  border-radius: 12px;
  background: #0b0f17;
  color: #e2e8f0;
  font-family: var(--vp-font-family-mono);
  font-size: 0.84rem;
  line-height: 1.65;
  overflow-x: auto;
}

.tok-kw { color: #60a5fa; font-weight: 600; }
.tok-type { color: #fbbf24; }
.tok-str { color: #34d399; }
.tok-prim { color: #c084fc; }
.tok-num { color: #fb923c; }
.tok-op { color: #94a3b8; }

.tpf-demo-footer {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.75rem;
  padding: 0.85rem 1.25rem;
  border-top: 1px solid var(--vp-c-divider);
  background: var(--vp-c-bg-soft);
  font-size: 0.84rem;
  color: var(--vp-c-text-2);
}

.dark .tpf-demo-footer {
  background: #111827;
}

.tpf-demo-hosted-link {
  font-weight: 600;
  color: var(--vp-c-brand-1);
  text-decoration: none;
}

.tpf-demo-hosted-link:hover {
  text-decoration: underline;
}
</style>
