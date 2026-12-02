<!--
  Copyright (c) 2023-2025 Mariano Barcia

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
import {nextTick, onBeforeUnmount, onMounted, ref, watch} from 'vue'
import {useRoute} from 'vitepress'

const route = useRoute()
const dialogRef = ref(null)
const stageRef = ref(null)
const activeTitle = ref('Diagram')
let mutationObserver
let enhanceTimer
let lightboxSequence = 0
let backdropPointerDown = false

function diagramTitleFor(stage) {
  let cursor = stage.previousElementSibling
  while (cursor) {
    if (/^H[1-6]$/.test(cursor.tagName)) {
      return cursor.textContent?.trim() || 'Diagram'
    }
    cursor = cursor.previousElementSibling
  }
  return 'Diagram'
}

function buildLightboxSvgElement(svg) {
  const clone = svg.cloneNode(true)
  const prefix = `tpf-mermaid-lightbox-${++lightboxSequence}`
  const idMappings = []
  const identifiedElements = [clone, ...clone.querySelectorAll('[id]')]

  identifiedElements.forEach((element, index) => {
    if (!element.id) {
      return
    }
    const replacement = `${prefix}-${index}`
    idMappings.push([element.id, replacement])
    element.id = replacement
  })

  // Mermaid references marker, clip-path, label, and root IDs from attributes and
  // from the SVG's embedded stylesheet. Scope every reference to this clone so
  // inserting it cannot make Mermaid mutate the in-page diagram.
  if (idMappings.length > 0) {
    const replacements = new Map(idMappings)
    const escapedIds = [...replacements.keys()]
      .toSorted((left, right) => right.length - left.length)
      .map((id) => id.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'))
    const referencePattern = new RegExp(escapedIds.join('|'), 'g')
    const scopeReferences = (value) => value.replace(
      referencePattern,
      (original) => replacements.get(original) ?? original
    )

    ;[clone, ...clone.querySelectorAll('*')].forEach((element) => {
      for (const attribute of [...element.attributes]) {
        if (referencePattern.test(attribute.value)) {
          referencePattern.lastIndex = 0
          element.setAttribute(attribute.name, scopeReferences(attribute.value))
        }
        referencePattern.lastIndex = 0
      }
    })
    clone.querySelectorAll('style').forEach((style) => {
      style.textContent = scopeReferences(style.textContent ?? '')
    })
  }

  return clone
}

function isOutsideDialogBounds(dialog, event) {
  const rect = dialog.getBoundingClientRect()
  return (
    event.clientX < rect.left
    || event.clientX > rect.right
    || event.clientY < rect.top
    || event.clientY > rect.bottom
  )
}

function handleDialogPointerDown(event) {
  const dialog = dialogRef.value
  if (!dialog || ('closedBy' in HTMLDialogElement.prototype)) {
    return
  }
  backdropPointerDown = event.target === dialog && isOutsideDialogBounds(dialog, event)
}

function handleDialogPointerUp(event) {
  const dialog = dialogRef.value
  if (!dialog || ('closedBy' in HTMLDialogElement.prototype)) {
    return
  }
  const shouldDismiss = backdropPointerDown
    && event.target === dialog
    && isOutsideDialogBounds(dialog, event)
  backdropPointerDown = false
  if (shouldDismiss) {
    closeDiagram()
  }
}

function handleDialogClose() {
  backdropPointerDown = false
  stageRef.value?.replaceChildren()
}

function openDiagram(stage) {
  const svg = stage.querySelector('svg')
  const dialog = dialogRef.value
  const stageContainer = stageRef.value
  if (!svg || !dialog || !stageContainer) {
    return
  }
  activeTitle.value = diagramTitleFor(stage)
  stageContainer.replaceChildren(buildLightboxSvgElement(svg))
  if (!dialog.open) {
    dialog.showModal()
  }
}

function closeDiagram() {
  const dialog = dialogRef.value
  if (dialog?.open) {
    dialog.close()
  }
}

function handleStageKeydown(event, stage) {
  if (event.isComposing) {
    return
  }
  if (event.key === 'Enter') {
    event.preventDefault()
    openDiagram(stage)
  } else if (event.key === ' ') {
    event.preventDefault()
  }
}

function handleStageKeyup(event, stage) {
  if (event.key === ' ') {
    event.preventDefault()
    openDiagram(stage)
  }
}

function enhanceDiagram(stage) {
  if (!stage.querySelector('svg')) {
    return
  }
  stage.querySelector(':scope > .tpf-mermaid-expand')?.remove()
  if (stage.dataset.tpfMermaidEnhanced !== 'true') {
    stage.addEventListener('click', () => openDiagram(stage))
    stage.addEventListener('keydown', (event) => handleStageKeydown(event, stage))
    stage.addEventListener('keyup', (event) => handleStageKeyup(event, stage))
  }
  stage.dataset.tpfMermaidEnhanced = 'true'
  stage.classList.add('tpf-mermaid-stage')
  stage.tabIndex = 0
  stage.setAttribute('role', 'button')
  stage.setAttribute('aria-haspopup', 'dialog')
  stage.setAttribute('aria-label', `Expand ${diagramTitleFor(stage)} diagram`)
  stage.title = 'Expand diagram'
}

function enhanceDiagrams() {
  clearTimeout(enhanceTimer)
  enhanceTimer = window.setTimeout(() => {
    document.querySelectorAll('.vp-doc .mermaid').forEach(enhanceDiagram)
  }, 80)
}

onMounted(() => {
  enhanceDiagrams()
  mutationObserver = new MutationObserver(enhanceDiagrams)
  mutationObserver.observe(document.body, {childList: true, subtree: true})
})

onBeforeUnmount(() => {
  clearTimeout(enhanceTimer)
  mutationObserver?.disconnect()
  closeDiagram()
})

watch(
  () => route.path,
  () => {
    closeDiagram()
    nextTick(enhanceDiagrams)
  }
)
</script>

<template>
  <dialog
    ref="dialogRef"
    class="tpf-mermaid-lightbox"
    closedby="any"
    aria-labelledby="tpf-mermaid-lightbox-title"
    @close="handleDialogClose"
    @pointerdown="handleDialogPointerDown"
    @pointerup="handleDialogPointerUp"
  >
    <div class="tpf-mermaid-lightbox__header">
      <h1 id="tpf-mermaid-lightbox-title">{{ activeTitle }}</h1>
      <button
        type="button"
        class="tpf-mermaid-lightbox__close"
        title="Close diagram"
        aria-label="Close diagram"
        autofocus
        @click="closeDiagram"
      >
        Close
      </button>
    </div>
    <div ref="stageRef" class="tpf-mermaid-lightbox__stage"></div>
  </dialog>
</template>
