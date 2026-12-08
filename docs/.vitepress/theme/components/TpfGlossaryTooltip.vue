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
import { computed, ref, useId } from 'vue'

const props = defineProps({
  description: {
    type: String,
    required: true
  }
})

const showTooltip = ref(false)
const tooltipId = `glossary-tooltip-${useId()}`

const decodedDescription = computed(() => {
  try {
    return decodeURIComponent(props.description)
  } catch {
    return props.description
  }
})

function onKeydown(event) {
  if (event.key === 'Escape') {
    showTooltip.value = false
  }
}
</script>

<template>
  <span
    class="glossary-term"
    tabindex="0"
    :aria-describedby="showTooltip ? tooltipId : undefined"
    @mouseenter="showTooltip = true"
    @mouseleave="showTooltip = false"
    @focus="showTooltip = true"
    @blur="showTooltip = false"
    @keydown="onKeydown"
  >
    <slot />
    <span v-if="showTooltip" :id="tooltipId" class="glossary-tooltip" role="tooltip">
      {{ decodedDescription }}
    </span>
  </span>
</template>

<style scoped>
.glossary-term {
  position: relative;
  text-decoration: underline dotted;
  cursor: help;
  color: var(--vp-c-brand-1);
  padding-bottom: 1px;
  display: inline-block;
}

.glossary-tooltip {
  position: absolute;
  display: block;
  background-color: var(--vp-c-bg-alt);
  color: var(--vp-c-text-1);
  border: 1px solid var(--vp-c-brand-1);
  padding: 8px 12px;
  border-radius: 6px;
  z-index: 1000;
  box-shadow: var(--vp-shadow-3);
  top: auto;
  bottom: calc(100% + 10px);
  left: 50%;
  line-height: 1.4;
  transform: translateX(-50%);
  font-size: 14px;
  text-align: center;
}
</style>
