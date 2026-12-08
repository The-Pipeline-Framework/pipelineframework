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

const activeTab = ref('agent')
const activeSkillMethod = ref('npx')
const activeLang = ref('typescript')
const copied = ref(false)
let copyTimer = null

const tabRefs = ref([])

const skillMethods = [
  { id: 'npx', label: 'npx skills' },
  { id: 'gh', label: 'GitHub CLI' },
  { id: 'manual', label: 'SKILL.md / Gems' }
]

const languages = [
  { id: 'typescript', label: 'TypeScript' },
  { id: 'python', label: 'Python' },
  { id: 'php', label: 'PHP' }
]

const SKILL_REPO_URL =
  'https://github.com/The-Pipeline-Framework/pipelineframework/tree/main/.agents/skills/tpf-authoring'

const agentDisplayText = computed(() => {
  if (activeSkillMethod.value === 'gh') {
    return [
      '# Install via GitHub CLI (gh)',
      props.agentCommand
    ].join('\n')
  }
  if (activeSkillMethod.value === 'manual') {
    return [
      '# Open Agent Skill (SKILL.md) — import into Gemini Gems, Claude/ChatGPT, or .agents/skills/',
      SKILL_REPO_URL
    ].join('\n')
  }
  return [
    '# Standard Agent Skills CLI — works across Codex, Claude Code, Gemini CLI, Cursor, and Antigravity',
    'npx skills add The-Pipeline-Framework/pipelineframework@tpf-authoring'
  ].join('\n')
})

const agentCopyText = computed(() => {
  if (activeSkillMethod.value === 'gh') return props.agentCommand
  if (activeSkillMethod.value === 'manual') return SKILL_REPO_URL
  return 'npx skills add The-Pipeline-Framework/pipelineframework@tpf-authoring'
})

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

const activeCopyText = computed(() => (activeTab.value === 'cli' ? cliCommand.value : agentCopyText.value))

function selectTab(id) {
  activeTab.value = id
  copied.value = false
  clearTimeout(copyTimer)
}

function selectSkillMethod(id) {
  activeSkillMethod.value = id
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
  const tabs = ['agent', 'cli']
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
  <div class="tpf-quickstart" aria-label="Install TPF">
    <div class="tpf-quickstart__header">
      <div class="tpf-quickstart__tabs" role="tablist" aria-label="Install method">
        <button
          :ref="(el) => { if (el) tabRefs[0] = el }"
          id="qs-tab-agent"
          type="button"
          role="tab"
          class="tpf-tab-btn"
          aria-controls="qs-panel-agent"
          :aria-selected="activeTab === 'agent' ? 'true' : 'false'"
          :tabindex="activeTab === 'agent' ? 0 : -1"
          @click="selectTab('agent')"
          @keydown="onTabKeydown($event, 0)"
        >
          Agent Skill
        </button>
        <button
          :ref="(el) => { if (el) tabRefs[1] = el }"
          id="qs-tab-cli"
          type="button"
          role="tab"
          class="tpf-tab-btn"
          aria-controls="qs-panel-cli"
          :aria-selected="activeTab === 'cli' ? 'true' : 'false'"
          :tabindex="activeTab === 'cli' ? 0 : -1"
          @click="selectTab('cli')"
          @keydown="onTabKeydown($event, 1)"
        >
          CLI tool
        </button>
      </div>
      <button type="button" class="tpf-copy-btn" @click="copySnippet">
        {{ copied ? 'Copied' : 'Copy' }}
      </button>
    </div>

    <div class="tpf-quickstart__body">
      <div
        id="qs-panel-agent"
        role="tabpanel"
        aria-labelledby="qs-tab-agent"
        :hidden="activeTab !== 'agent'"
        class="tpf-quickstart__panel"
      >
        <div class="tpf-quickstart__panel-inner">
          <div class="tpf-quickstart__toolbar">
            <div class="tpf-quickstart__lang-group" role="group" aria-label="Agent skill install method">
              <button
                v-for="method in skillMethods"
                :key="method.id"
                type="button"
                class="tpf-pill-toggle"
                :aria-pressed="activeSkillMethod === method.id ? 'true' : 'false'"
                @click="selectSkillMethod(method.id)"
              >
                {{ method.label }}
              </button>
            </div>
          </div>
          <pre class="tpf-code-surface"><code>{{ agentDisplayText }}</code></pre>
          <div class="tpf-quickstart__links">
            <a :href="SKILL_REPO_URL" target="_blank" rel="noopener noreferrer">Browse <code>SKILL.md</code> ↗</a>
            <a href="/develop/pipeline-language/">TPL Guide →</a>
            <a href="/develop/examples/">Examples →</a>
          </div>
        </div>
      </div>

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
          </div>
          <pre class="tpf-code-surface"><code>{{ cliCommand }}</code></pre>
          <div class="tpf-quickstart__links">
            <a href="/deploy/cli-installation">Install <code>tpf</code> →</a>
            <a href="/develop/polyglot/testing-and-local-dev">Local dev →</a>
          </div>
        </div>
      </div>
    </div>
    <span class="visually-hidden" aria-live="polite">{{ copied ? 'Commands copied to clipboard.' : '' }}</span>
  </div>
</template>
