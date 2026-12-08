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
import { onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useData } from 'vitepress'

const props = defineProps({
  graph: {
    type: String,
    required: true
  }
})

const { frontmatter } = useData()
const containerRef = ref(null)
const hasError = ref(false)
let darkObserver = null
let lastDarkMode = null
let activeToken = 0

function readDarkMode() {
  return typeof document !== 'undefined' && document.documentElement.classList.contains('dark')
}

function buildMermaidConfig(isDark) {
  const fontFamily = 'Red Hat Text, system-ui, -apple-system, BlinkMacSystemFont, Segoe UI, sans-serif'
  const pageTheme = frontmatter.value?.mermaidTheme || ''
  const theme = pageTheme || (isDark ? 'dark' : 'default')

  return {
    startOnLoad: false,
    securityLevel: 'loose',
    theme,
    fontFamily,
    fontSize: 16,
    flowchart: {
      useMaxWidth: false,
      htmlLabels: true
    },
    class: {
      useMaxWidth: false,
      htmlLabels: true
    },
    sequence: {
      useMaxWidth: false,
      actorFontSize: 17,
      messageFontSize: 16,
      noteFontSize: 16,
      actorFontFamily: fontFamily,
      messageFontFamily: fontFamily,
      noteFontFamily: fontFamily
    },
    themeVariables: isDark
      ? {
          fontFamily,
          fontSize: '16px',
          primaryTextColor: '#f1f5f9',
          secondaryTextColor: '#cbd5e1',
          lineColor: '#94a3b8'
        }
      : {
          fontFamily,
          fontSize: '16px',
          primaryTextColor: '#1f2937',
          secondaryTextColor: '#374151',
          lineColor: '#64748b'
        }
  }
}

async function renderDiagram() {
  if (typeof window === 'undefined' || !containerRef.value) {
    return
  }

  const token = ++activeToken
  const isDark = readDarkMode()
  lastDarkMode = isDark
  const source = decodeURIComponent(props.graph).trim()

  try {
    const svgCode = await enqueueMermaidRender(source, buildMermaidConfig(isDark))
    if (token !== activeToken || !containerRef.value) {
      return
    }
    const parsed = new DOMParser().parseFromString(svgCode, 'image/svg+xml')
    const svgElement = parsed.querySelector('svg')
    if (svgElement && !parsed.querySelector('parsererror')) {
      hasError.value = false
      containerRef.value.replaceChildren(document.importNode(svgElement, true))
    } else {
      hasError.value = true
      containerRef.value.replaceChildren()
    }
  } catch {
    if (token === activeToken) {
      hasError.value = true
      containerRef.value?.replaceChildren()
    }
  }
}

onMounted(() => {
  renderDiagram()
  darkObserver = new MutationObserver(() => {
    const currentDark = readDarkMode()
    if (currentDark !== lastDarkMode) {
      renderDiagram()
    }
  })
  darkObserver.observe(document.documentElement, {
    attributes: true,
    attributeFilter: ['class']
  })
})

onBeforeUnmount(() => {
  activeToken++
  darkObserver?.disconnect()
})

watch(() => props.graph, () => {
  renderDiagram()
})
</script>

<script>
let mermaidModulePromise = null
let mermaidRenderQueue = Promise.resolve()
let mermaidRenderSequence = 0

function loadMermaid() {
  if (!mermaidModulePromise) {
    mermaidModulePromise = import('mermaid').then((mod) => mod.default || mod)
  }
  return mermaidModulePromise
}

function enqueueMermaidRender(source, config) {
  const job = mermaidRenderQueue.then(async () => {
    const mermaid = await loadMermaid()
    const renderId = `tpf-mmd-${++mermaidRenderSequence}`
    mermaid.initialize(config)
    try {
      const { svg } = await mermaid.render(renderId, source)
      return svg
    } finally {
      document.getElementById(`d${renderId}`)?.remove()
    }
  })
  mermaidRenderQueue = job.catch(() => {})
  return job
}
</script>

<template>
  <div class="mermaid">
    <div ref="containerRef" class="tpf-mermaid-svg-host"></div>
    <pre v-if="hasError" class="tpf-mermaid-fallback"><code>{{ decodeURIComponent(props.graph).trim() }}</code></pre>
  </div>
</template>
