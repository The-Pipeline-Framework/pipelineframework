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

const activeSkillMethod = ref('npx')
const activeLang = ref('typescript')
const copiedTarget = ref('')
let copyTimer = null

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
      '# Open Agent Skill (SKILL.md) — import into Gemini Gems, Claude, or .agents/skills/',
      SKILL_REPO_URL
    ].join('\n')
  }
  return [
    '# Works with Codex, Claude Code, Cursor, Gemini CLI, and Antigravity',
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
    '# 1. Install the standalone native CLI (no JDK or Docker required)',
    'brew install The-Pipeline-Framework/tap/tpf',
    '',
    `# 2. Generate typed ${lang.label} stubs and contract lockfile`,
    `tpf generate --pipeline pipeline.tpl --lang ${lang.id} --out ./generated`,
    '',
    `# 3. Start your ${lang.label} function host on 127.0.0.1:4100, then run locally`,
    'tpf dev --pipeline pipeline.tpl --data-dir .tpf/dev-state --function-host http://127.0.0.1:4100'
  ].join('\n')
})

function selectSkillMethod(id) {
  activeSkillMethod.value = id
  if (copiedTarget.value === 'agent') {
    copiedTarget.value = ''
    clearTimeout(copyTimer)
  }
}

function selectLang(id) {
  activeLang.value = id
  if (copiedTarget.value === 'cli') {
    copiedTarget.value = ''
    clearTimeout(copyTimer)
  }
}

onBeforeUnmount(() => {
  clearTimeout(copyTimer)
})

async function copyText(target, text) {
  if (typeof navigator === 'undefined' || !navigator.clipboard) {
    return
  }
  try {
    await navigator.clipboard.writeText(text)
    copiedTarget.value = target
    clearTimeout(copyTimer)
    copyTimer = window.setTimeout(() => {
      copiedTarget.value = ''
    }, 2000)
  } catch {
    copiedTarget.value = ''
  }
}
</script>

<template>
  <div class="tpf-start-flow" aria-label="Get started with TPF">
    <div class="tpf-start-grid">
      <article id="qs-card-agent" class="tpf-start-card" aria-labelledby="qs-title-agent">
        <header class="tpf-start-card__head">
          <span class="tpf-start-card__eyebrow">01 · Agent Skill</span>
          <h3 id="qs-title-agent">Author <code>pipeline.tpl</code> with your AI assistant</h3>
          <p class="tpf-start-card__desc">
            A reusable skill that teaches Claude Code, Cursor, Codex, Gemini CLI, and Antigravity
            canonical TPF syntax, typed steps, and durable <code>await</code> boundaries.
          </p>
        </header>

        <div class="tpf-start-card__surface">
          <div class="tpf-start-card__bar">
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
            <button type="button" class="tpf-copy-btn" @click="copyText('agent', agentCopyText)">
              {{ copiedTarget === 'agent' ? 'Copied' : 'Copy' }}
            </button>
          </div>
          <pre class="tpf-code-surface"><code>{{ agentDisplayText }}</code></pre>
        </div>

        <footer class="tpf-start-card__footer">
          <a :href="SKILL_REPO_URL" target="_blank" rel="noopener noreferrer">Browse <code>SKILL.md</code> ↗</a>
          <a href="/develop/pipeline-language/">TPL Guide →</a>
          <a href="/develop/examples/">Examples →</a>
        </footer>
      </article>

      <article id="qs-card-cli" class="tpf-start-card" aria-labelledby="qs-title-cli">
        <header class="tpf-start-card__head">
          <span class="tpf-start-card__eyebrow">02 · Standalone CLI</span>
          <h3 id="qs-title-cli">Generate typed stubs &amp; run locally</h3>
          <p class="tpf-start-card__desc">
            The native <code>tpf</code> binary compiles contracts, scaffolds TypeScript, Python, or PHP
            handlers, and runs crash-safe local executions—no JDK or Docker needed.
          </p>
        </header>

        <div class="tpf-start-card__surface">
          <div class="tpf-start-card__bar">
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
            <button type="button" class="tpf-copy-btn" @click="copyText('cli', cliCommand)">
              {{ copiedTarget === 'cli' ? 'Copied' : 'Copy' }}
            </button>
          </div>
          <pre class="tpf-code-surface"><code>{{ cliCommand }}</code></pre>
        </div>

        <footer class="tpf-start-card__footer">
          <a href="/deploy/cli-installation">Install <code>tpf</code> →</a>
          <a href="/develop/polyglot/testing-and-local-dev">Local dev guide →</a>
        </footer>
      </article>
    </div>

    <article id="qs-card-host" class="tpf-start-card tpf-start-card--host" aria-labelledby="qs-title-host">
      <div class="tpf-start-host__copy">
        <span class="tpf-start-card__eyebrow">03 · Deploy &amp; Host</span>
        <h3 id="qs-title-host">Ship straight to managed hosting on <code>runtpf.com</code></h3>
        <p class="tpf-start-card__desc">
          Deploy Java 25, TypeScript (Node.js 22), or Python 3.13 pipelines in US East or EU Central
          with native cron, inbound webhooks, and an Ops Console—starting on the invitation-only
          <strong>€0 Free tier</strong> (BYOD, no credit card). Or self-host the exact same compiled Release anytime.
        </p>
      </div>
      <footer class="tpf-start-host__actions">
        <a class="tpf-btn-primary" href="https://app.runtpf.com" target="_blank" rel="noopener noreferrer">
          Launch on runtpf.com ↗
        </a>
        <a class="tpf-btn-ghost" href="https://runtpf.com" target="_blank" rel="noopener noreferrer">
          Explore runtpf.com ↗
        </a>
        <a class="tpf-start-host__link" href="/deploy/managed-hosting">Self-host vs. managed →</a>
      </footer>
    </article>

    <span class="visually-hidden" aria-live="polite">
      {{ copiedTarget === 'agent' ? 'Agent Skill command copied to clipboard.' : copiedTarget === 'cli' ? 'CLI commands copied to clipboard.' : '' }}
    </span>
  </div>
</template>
