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
import { computed, nextTick, ref } from 'vue'

const blueprints = [
  {
    id: 'await-branching',
    tab: 'Await & Branching',
    title: 'Durable waits and exhaustive branching',
    description: 'Stream rows through Kafka with signed resume tokens, attach persistence as an aspect, and branch exhaustively over typed unions.',
    linkLabel: 'csv-kafka-payments',
    linkUrl: 'https://github.com/The-Pipeline-Framework/csv-kafka-payments',
    filename: 'csv-payments · pipeline.tpl',
    guarantees: [
      'Streaming cardinality (*) verified at compile time',
      'and persistence attaches storage outside business logic',
      'Exhaustive match handles every approval outcome'
    ],
    code: `app "csv-payments" via grpc

pipeline of PaymentOutput*: main
  from csv-payment-files
  processCsvPaymentsInput CsvPaymentsInputFile and persistence (
    paging = (maxRecords = 1000)
  )
    await PaymentRecord (
      timeout     = 5m,
      idempotency = [csvId, recipient, amount, currency],
      correlation = signedResumeToken,
      transport   = kafka (
        request  = (topic = "payments.requests"),
        response = (topic = "payments.results")
      )
    )
  match PaymentStatus* to PaymentOutputBranch*
    approved of ApprovedPaymentOutput:
      process ApprovedPaymentStatus
    unapproved of UnapprovedPaymentOutput:
      process UnapprovedPaymentStatus
  finalize PaymentOutputBranch* and persistence terminal
  to csv-payment-output-files`
  },
  {
    id: 'aspects-cache',
    tab: 'Persistence & Cache',
    title: 'Automatic persistence and cache-backed replay',
    description: 'Side-effect plugins run persistence and caching around pure steps—storing business records and capturing outputs for deterministic replay.',
    linkLabel: 'Caching & replay',
    linkUrl: '/architecture/caching/',
    filename: 'order-approval · pipeline.tpl',
    guarantees: [
      'Side-effect aspects never transform or pollute business code',
      'Automatic persistence records stage outputs declaratively',
      'Caching stores step outputs so runs replay cleanly'
    ],
    code: `plugin persist = org.pipelineframework.plugin.persistence.PersistenceService
plugin cache   = org.pipelineframework.plugin.cache.CacheService

pipeline of FinalDecision: main and persist
  validate OrderDraft and cache and persist
  request  ValidatedOrder and persist
    await PendingApproval (
      timeout     = 30m,
      correlation = interactionId,
      transport   = interaction-api,
      completion  = ApprovalAnswer using FinalDecision (
        orderId  = pending.orderId,
        approved = answer.approved,
        reviewer = answer.reviewer ?? "auto"
      )
    )`
  },
  {
    id: 'guards-parallel',
    tab: 'Guards & Parallel',
    title: 'Inline guards, concurrent lookups, and routing',
    description: 'Reject invalid inputs inline, fan out independent queries in parallel, and route into typed unions with zero glue classes.',
    linkLabel: 'Expressions & parallel guide',
    linkUrl: '/develop/pipeline-language/expressions-and-parallel',
    filename: 'order-pricing · pipeline.tpl',
    guarantees: [
      'Pure inline guard and route expressions checked at compile time',
      'Concurrent parallel / join arms captured for deterministic replay',
      'No boilerplate services for simple domain glue'
    ],
    code: `app "Order Pricing" via rest on compute

pipeline of Decision: main
  guard RawOrder (
    when   = input.subtotal > 0.0,
    code   = "INVALID_SUBTOTAL",
    reason = "Order subtotal must be positive"
  )
  parallel RawOrder
    pricing:   query using pricing-api.quote@1 (capture = [sku, qty])
    inventory: query using stock-api.check@1 (capture = [sku])
  join EnrichedOrder
  route EnrichedOrder to OrderRoute
    when input.pricing.total <= 500.0: autoApproved (id = input.pricing.id)
    otherwise: needsReview (id = input.pricing.id)
  match OrderRoute
    autoApproved: confirm AutoApproved
    needsReview:  review ReviewRequest`
  },
  {
    id: 'blocks-recursion',
    tab: 'Blocks & Recursion',
    title: 'Reusable Blocks and bounded agent recursion',
    description: 'Import packaged agent loops (pipeline ... using self) as compile-time Blocks while your app keeps connector credentials and command policy.',
    linkLabel: 'graphql-block-proof',
    linkUrl: 'https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/graphql-block-proof',
    filename: 'customer-ops · pipeline.tpl',
    guarantees: [
      'Blocks package typed routing, reduction, and bounded recursion',
      'Commands enforce idempotency and provider confirmation',
      'App keeps credentials and write authority'
    ],
    code: `connector decision-model  = llm.openai@1 (connection = "primary-llm")
connector primary-graphql = graphql.smallrye@1 (
  connection = "primary-graphql",
  operations = (
    "customer.lookup" = (kind = QUERY,    sha256 = "bce03f64..."),
    "customer.update" = (kind = MUTATION, sha256 = "d8880449...")
  )
)

use block org.pipelineframework.graphql/graphql-agent
  bind llm.decide    to decision-model
  bind graphql.read  to primary-graphql
  bind graphql.write to primary-graphql (
    duplicates = return_recorded,
    policy     = (
      requiredExecutionPosture   = AUTOMATED,
      minimumMachineConfirmation = PROVIDER_ACKNOWLEDGED
    )
  )

pipeline of GraphQlAgentCompletion: main
  pipeline GraphQlAgentState using graphql-agent terminal`
  }
]

const selectedId = ref(blueprints[0].id)
const tabRefs = ref([])

const current = computed(() =>
  blueprints.find((b) => b.id === selectedId.value) ?? blueprints[0]
)

const TPL_KEYWORDS = new Set([
  'app', 'connector', 'plugin', 'union', 'use', 'block', 'bind', 'pipeline', 'of',
  'from', 'to', 'and', 'await', 'match', 'route', 'when', 'otherwise', 'terminal',
  'using', 'via', 'on', 'guard', 'parallel', 'join', 'query', 'command', 'process', 'finalize', 'self'
])

const PRIMITIVES = new Set(['grpc', 'rest', 'local', 'compute', 'kafka', 'QUERY', 'MUTATION', 'AUTOMATED', 'PROVIDER_ACKNOWLEDGED'])

function tokenizeTpl(line) {
  const pattern = /("[^"]*"|@[A-Za-z0-9_]+|\b[A-Za-z_][A-Za-z0-9_-]*\b|\b\d+(?:\.\d+)?[ms]?\b|[=:*]+)/g
  const tokens = []
  let last = 0
  for (const match of line.matchAll(pattern)) {
    const start = match.index ?? 0
    if (start > last) tokens.push({ text: line.slice(last, start), cls: '' })
    const word = match[0]
    let cls = ''
    if (word.startsWith('"')) cls = 'tok-str'
    else if (word.startsWith('@')) cls = 'tok-ver'
    else if (TPL_KEYWORDS.has(word)) cls = 'tok-kw'
    else if (PRIMITIVES.has(word)) cls = 'tok-prim'
    else if (/^[A-Z][A-Za-z0-9_]*$/.test(word)) cls = 'tok-type'
    else if (/^\d/.test(word)) cls = 'tok-num'
    else if (/^[=:*]+$/.test(word)) cls = 'tok-op'
    tokens.push({ text: word, cls })
    last = start + word.length
  }
  if (last < line.length) tokens.push({ text: line.slice(last), cls: '' })
  return tokens
}

const highlightedLines = computed(() =>
  current.value.code.split('\n').map(tokenizeTpl)
)

function selectTab(id, idx) {
  selectedId.value = id
  nextTick(() => {
    tabRefs.value[idx]?.scrollIntoView({ block: 'nearest', inline: 'nearest' })
  })
}

function onKeydown(event, idx) {
  let next = idx
  if (event.key === 'ArrowRight') next = (idx + 1) % blueprints.length
  else if (event.key === 'ArrowLeft') next = (idx - 1 + blueprints.length) % blueprints.length
  else if (event.key === 'Home') next = 0
  else if (event.key === 'End') next = blueprints.length - 1
  else return
  event.preventDefault()
  selectTab(blueprints[next].id, next)
  tabRefs.value[next]?.focus()
}
</script>

<template>
  <section class="tpf-band tpf-band--light tpf-blueprints" aria-labelledby="tpf-blueprints-heading">
    <div class="tpf-band__inner">
      <header class="tpf-section-header tpf-reveal">
        <h2 id="tpf-blueprints-heading" class="tpf-display-h2">More TPL in action</h2>
      </header>

      <div class="tpf-bp-tabs" role="tablist" aria-label="TPL examples">
        <button
          v-for="(bp, idx) in blueprints"
          :key="bp.id"
          :ref="(el) => { if (el) tabRefs[idx] = el }"
          :id="`bp-tab-${bp.id}`"
          type="button"
          role="tab"
          class="tpf-bp-tab"
          aria-controls="bp-tabpanel"
          :aria-selected="selectedId === bp.id ? 'true' : 'false'"
          :tabindex="selectedId === bp.id ? 0 : -1"
          @click="selectTab(bp.id, idx)"
          @keydown="onKeydown($event, idx)"
        >
          {{ bp.tab }}
        </button>
      </div>

      <div
        id="bp-tabpanel"
        :key="current.id"
        class="tpf-bp-panel tpf-swap-in"
        role="tabpanel"
        :aria-labelledby="`bp-tab-${current.id}`"
        tabindex="0"
      >
          <div class="tpf-bp-code-card">
            <div class="tpf-bp-code-card__bar">
              <span>{{ current.filename }}</span>
              <span class="tpf-bp-code-card__badge">TPL</span>
            </div>
            <pre class="tpf-stage__pre"><code><span
              v-for="(tokens, lIdx) in highlightedLines"
              :key="lIdx"
              class="tpf-code-line"
            ><span class="tpf-line-no" aria-hidden="true">{{ lIdx + 1 }}</span><span class="tpf-line-content"><template v-for="(tok, tIdx) in tokens" :key="tIdx"><span v-if="tok.cls" :class="tok.cls">{{ tok.text }}</span><template v-else>{{ tok.text }}</template></template></span></span></code></pre>
          </div>

          <aside class="tpf-bp-meta">
            <h3 class="tpf-bp-meta__title">{{ current.title }}</h3>
            <p class="tpf-bp-meta__desc">{{ current.description }}</p>

            <ul class="tpf-bp-meta__list">
              <li v-for="item in current.guarantees" :key="item">{{ item }}</li>
            </ul>

            <div class="tpf-bp-meta__actions">
              <a
                class="tpf-bp-meta__link"
                :href="current.linkUrl"
                :target="current.linkUrl.startsWith('http') ? '_blank' : undefined"
                :rel="current.linkUrl.startsWith('http') ? 'noopener noreferrer' : undefined"
              >
                {{ current.linkLabel }} {{ current.linkUrl.startsWith('http') ? '↗' : '→' }}
              </a>
            </div>
          </aside>
        </div>
    </div>
  </section>
</template>
