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
import { computed, onBeforeUnmount, ref } from 'vue'

const props = defineProps({
  agentCommand: {
    type: String,
    default: 'gh skill install The-Pipeline-Framework/pipelineframework tpf-authoring --allow-hidden-dirs'
  }
})

const activeTab = ref('cli')
const activeLang = ref('typescript')
const copied = ref(false)
let copyTimer = null

const tabRefs = ref([])

const languages = [
  { id: 'typescript', label: 'TypeScript' },
  { id: 'python', label: 'Python' },
  { id: 'php', label: 'PHP' }
]

const activeLanguage = computed(
  () => languages.find((lang) => lang.id === activeLang.value) ?? languages[0]
)

const cliCommand = computed(() => {
  const lang = activeLanguage.value
  return [
    '# 1. Install the standalone native tpf CLI (no JDK or Docker required)',
    'brew install The-Pipeline-Framework/tap/tpf',
    '',
    `# 2. From a directory containing pipeline.tpl, generate typed ${lang.label} stubs and contract lockfile`,
    `tpf generate --pipeline pipeline.tpl --lang ${lang.id} --out ./generated`,
    '',
    `# 3. Start your ${lang.label} function host on 127.0.0.1:4100 first, then run locally with durable state`,
    'tpf dev --pipeline pipeline.tpl --data-dir .tpf/dev-state --function-host http://127.0.0.1:4100'
  ].join('\n')
})

const activeCopyText = computed(() => (activeTab.value === 'cli' ? cliCommand.value : props.agentCommand))

function selectTab(id) {
  activeTab.value = id
  copied.value = false
  clearTimeout(copyTimer)
}

function selectLang(id) {
  activeLang.value = id
  copied.value = false
  clearTimeout(copyTimer)
}

onBeforeUnmount(() => {
  clearTimeout(copyTimer)
})

function onTabKeydown(event, index) {
  const tabs = ['cli', 'agent']
  let nextIndex = index
  if (event.key === 'ArrowRight' || event.key === 'ArrowDown') {
    nextIndex = (index + 1) % tabs.length
  } else if (event.key === 'ArrowLeft' || event.key === 'ArrowUp') {
    nextIndex = (index - 1 + tabs.length) % tabs.length
  } else if (event.key === 'Home') {
    nextIndex = 0
  } else if (event.key === 'End') {
    nextIndex = tabs.length - 1
  } else {
    return
  }
  event.preventDefault()
  selectTab(tabs[nextIndex])
  tabRefs.value[nextIndex]?.focus()
}

async function copySnippet() {
  if (typeof navigator === 'undefined' || !navigator.clipboard) {
    return
  }
  try {
    await navigator.clipboard.writeText(activeCopyText.value)
    copied.value = true
    clearTimeout(copyTimer)
    copyTimer = window.setTimeout(() => {
      copied.value = false
    }, 2000)
  } catch {
    copied.value = false
  }
}
</script>

<template>
  <section class="tpf-quickstart" aria-labelledby="tpf-quickstart-heading">
    <div class="tpf-quickstart__header">
      <div>
        <p class="tpf-section-eyebrow">START IN 60 SECONDS</p>
        <h2 id="tpf-quickstart-heading" class="tpf-section-title">Run locally with the native <code>tpf</code> CLI — or let your coding agent scaffold it</h2>
      </div>
      <div class="tpf-quickstart__tabs" role="tablist" aria-label="Quickstart method">
        <button
          :ref="(el) => { if (el) tabRefs[0] = el }"
          id="qs-tab-cli"
          type="button"
          role="tab"
          class="tpf-tab-btn"
          aria-controls="qs-panel-cli"
          :aria-selected="activeTab === 'cli' ? 'true' : 'false'"
          :tabindex="activeTab === 'cli' ? 0 : -1"
          @click="selectTab('cli')"
          @keydown="onTabKeydown($event, 0)"
        >
          Native <code>tpf</code> CLI
        </button>
        <button
          :ref="(el) => { if (el) tabRefs[1] = el }"
          id="qs-tab-agent"
          type="button"
          role="tab"
          class="tpf-tab-btn"
          aria-controls="qs-panel-agent"
          :aria-selected="activeTab === 'agent' ? 'true' : 'false'"
          :tabindex="activeTab === 'agent' ? 0 : -1"
          @click="selectTab('agent')"
          @keydown="onTabKeydown($event, 1)"
        >
          Coding Agent Skill
        </button>
      </div>
    </div>

    <div class="tpf-quickstart__body">
      <div
        id="qs-panel-cli"
        role="tabpanel"
        aria-labelledby="qs-tab-cli"
        :hidden="activeTab !== 'cli'"
        class="tpf-quickstart__panel"
      >
        <div class="tpf-quickstart__panel-inner">
          <div class="tpf-quickstart__toolbar">
            <div class="tpf-quickstart__lang-group" role="group" aria-label="Stub generation language">
              <span class="tpf-quickstart__lang-caption">Target stubs:</span>
              <button
                v-for="lang in languages"
                :key="lang.id"
                type="button"
                class="tpf-pill-toggle"
                :aria-pressed="activeLang === lang.id ? 'true' : 'false'"
                @click="selectLang(lang.id)"
              >
                {{ lang.label }}
              </button>
            </div>
            <button type="button" class="tpf-copy-btn" @click="copySnippet">
              {{ copied ? 'Copied' : 'Copy commands' }}
            </button>
          </div>
          <pre class="tpf-code-surface"><code>{{ cliCommand }}</code></pre>
          <div class="tpf-quickstart__links">
            <a href="/deploy/cli-installation">Install the <code>tpf</code> CLI →</a>
            <a href="/develop/polyglot/testing-and-local-dev">Crash-safe local dev &amp; SIGKILL recovery →</a>
            <a href="/develop/pipeline-language/">Learn The Pipeline Language →</a>
          </div>
        </div>
      </div>

      <div
        id="qs-panel-agent"
        role="tabpanel"
        aria-labelledby="qs-tab-agent"
        :hidden="activeTab !== 'agent'"
        class="tpf-quickstart__panel"
      >
        <div class="tpf-quickstart__panel-inner">
          <div class="tpf-quickstart__toolbar">
            <p class="tpf-quickstart__note">
              Install the repository’s <code>tpf-authoring</code> Agent Skill so your coding agent chooses the right TPF primitive, follows current contracts, and verifies generated applications against compiler diagnostics.
            </p>
            <button type="button" class="tpf-copy-btn" @click="copySnippet">
              {{ copied ? 'Copied' : 'Copy command' }}
            </button>
          </div>
          <pre class="tpf-code-surface"><code>{{ props.agentCommand }}</code></pre>
          <div class="tpf-quickstart__links">
            <a href="/develop/pipeline-language/">TPL Overview &amp; Quickstart →</a>
            <a href="/develop/examples/">Working proofs &amp; examples →</a>
          </div>
        </div>
      </div>
    </div>
    <span class="visually-hidden" aria-live="polite">{{ copied ? 'Commands copied to clipboard.' : '' }}</span>
  </section>
</template>
