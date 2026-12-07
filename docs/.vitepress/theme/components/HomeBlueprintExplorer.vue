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
    id: 'payments',
    tab: 'Streaming Payments',
    domain: 'FinTech · Kafka Durable Await',
    title: 'High-throughput payment clearing with durable waits',
    description: 'Admit CSV files, stream thousands of payment records through an asynchronous Kafka provider with signed resume tokens, branch exhaustively over approved/unapproved unions, and publish reconciled output.',
    repoName: 'csv-kafka-payments',
    repoUrl: 'https://github.com/The-Pipeline-Framework/csv-kafka-payments',
    guideName: 'Await Boundaries',
    guideUrl: '/architecture/await-boundaries',
    filename: 'csv-payments · pipeline.tpl (excerpt)',
    guarantees: [
      'Streaming cardinality (*) verified at compile time',
      'Idempotent Kafka await survives broker and worker restarts',
      'Exhaustive union match handles every approval outcome'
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
    id: 'approvals',
    tab: 'Human-in-the-Loop',
    domain: 'Operations · Interaction API Await',
    title: 'Suspend safely for human decisions—without polling tables',
    description: 'Validate an incoming order, persist a pending approval, and suspend durably for up to 30 minutes waiting for an operator decision via the Interaction API. Duplicate callbacks reconcile cleanly.',
    repoName: 'restaurant-approval',
    repoUrl: 'https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/restaurant-approval',
    guideName: 'Await & Interactions',
    guideUrl: '/architecture/await-boundaries',
    filename: 'restaurant-approval · pipeline.tpl (excerpt)',
    guarantees: [
      'Process restarts never drop in-flight operator waits',
      'Idempotency key deduplicates repeated approval clicks',
      'Typed Accepted / Declined union drives finalisation'
    ],
    code: `app "Restaurant Approval" via rest on compute

union RestaurantDecision
  accepted: RestaurantOrderAccepted
  declined: RestaurantOrderDeclined

pipeline of TerminalOrderState: main
  validateOrderRequest  PlaceRestaurantOrderRequest
  createPendingApproval ValidatedRestaurantOrderRequest
    await PendingRestaurantApproval (
      timeout     = 30m,
      idempotency = [orderId],
      correlation = interactionId,
      transport   = interaction-api
    )
  finalize RestaurantDecision terminal`
  },
  {
    id: 'saas-agent',
    tab: 'Governed SaaS Agent',
    domain: 'AI & SaaS · Reusable Blocks & Policy',
    title: 'Reuse a bounded agent loop while keeping write authority',
    description: 'Import a packaged GraphQL agent Block as a compile-time dependency. Only SHA-256 pinned GraphQL queries and mutations are reachable by the model, and writes enforce idempotency and provider confirmation.',
    repoName: 'graphql-block-proof',
    repoUrl: 'https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/graphql-block-proof',
    guideName: 'Blocks & Connectors',
    guideUrl: '/develop/pipeline-language/blocks-and-connectors',
    filename: 'customer-ops · pipeline.tpl (excerpt)',
    guarantees: [
      'Models never invent arbitrary GraphQL strings at runtime',
      'Duplicate mutations return recorded provider outcomes',
      'Consuming app retains credentials, documents, and policy'
    ],
    code: `connector primary-graphql = graphql.smallrye@1 (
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
  },
  {
    id: 'parallel',
    tab: 'Parallel Fork-Join',
    domain: 'Commerce · Inline Guards & Concurrency',
    title: 'Guard invariants and fan out lookups with zero glue code',
    description: 'Reject invalid orders inline before spending external calls, fan out concurrent pricing and inventory Queries via structured parallel / join, and project the final typed result right in .tpl.',
    repoName: 'Expressions & Parallel Guide',
    repoUrl: '/develop/pipeline-language/expressions-and-parallel',
    guideName: 'TPL Language Reference',
    guideUrl: '/develop/pipeline-language/reference',
    filename: 'order-pricing · pipeline.tpl',
    guarantees: [
      'Pure inline expressions are statically checked and total',
      'Concurrent arms capture observations for deterministic replay',
      'Zero boilerplate microservice classes for trivial glue'
    ],
    code: `app "Order Pricing" via rest on compute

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
  )`
  }
]

const selectedId = ref(blueprints[0].id)
const tabRefs = ref([])

const current = computed(() =>
  blueprints.find((b) => b.id === selectedId.value) ?? blueprints[0]
)

const TPL_KEYWORDS = new Set([
  'app', 'connector', 'union', 'use', 'block', 'bind', 'pipeline', 'of',
  'from', 'to', 'and', 'await', 'match', 'terminal', 'using', 'via', 'on',
  'guard', 'parallel', 'join', 'query', 'command', 'process', 'finalize'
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
        <p class="tpf-eyebrow">PRODUCTION BLUEPRINTS</p>
        <h2 id="tpf-blueprints-heading" class="tpf-display-h2">Real systems, reduced to their contract</h2>
        <p class="tpf-lead">
          These excerpts pair live, tested open-source repositories with worked language guides—showing how one
          <code>.tpl</code> model handles streaming, human approvals, governed SaaS agents, and concurrent lookups.
          Open any repository for the complete runnable system, or open the guide for full syntax.
        </p>
      </header>

      <div class="tpf-bp-tabs" role="tablist" aria-label="Production architecture blueprints">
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
            <p class="tpf-bp-meta__domain">{{ current.domain }}</p>
            <h3 class="tpf-bp-meta__title">{{ current.title }}</h3>
            <p class="tpf-bp-meta__desc">{{ current.description }}</p>

            <ul class="tpf-bp-meta__list">
              <li v-for="item in current.guarantees" :key="item">{{ item }}</li>
            </ul>

            <div class="tpf-bp-meta__actions">
              <a
                class="tpf-btn-primary"
                :href="current.repoUrl"
                :target="current.repoUrl.startsWith('http') ? '_blank' : undefined"
                :rel="current.repoUrl.startsWith('http') ? 'noopener noreferrer' : undefined"
              >
                Explore {{ current.repoName }} {{ current.repoUrl.startsWith('http') ? '↗' : '→' }}
              </a>
              <a class="tpf-btn-ghost" :href="current.guideUrl">
                {{ current.guideName }} →
              </a>
            </div>
          </aside>
        </div>

      <p class="tpf-bp-footer-note">
        Looking for more runnable systems—including the <strong>QuickBooks MCP Collections Briefing</strong>,
        <strong>Polyglot Cross-Language Proof</strong>, and <strong>Spring Foreign Host Proof</strong>?
        <a href="/develop/examples/">Browse the complete Examples Guide →</a>
      </p>
    </div>
  </section>
</template>
