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
import { computed, ref, watch } from 'vue'
import { useRoute } from 'vitepress'
import { normalizeRoutePath, resolveScarfPixelUrl } from '../scarf.js'

const route = useRoute()
const normalizedPath = computed(() => normalizeRoutePath(route.path))
const navigationSequence = ref(0)

watch(normalizedPath, (nextPath, prevPath) => {
  if (nextPath !== prevPath) {
    navigationSequence.value += 1
  }
})

const pixelKey = computed(() => `${normalizedPath.value}#${navigationSequence.value}`)
const pixelSrc = computed(() => resolveScarfPixelUrl(route.path, navigationSequence.value))
</script>

<template>
  <img
    v-if="pixelSrc"
    :key="pixelKey"
    class="tpf-analytics-pixel"
    :src="pixelSrc"
    referrerpolicy="no-referrer-when-downgrade"
    alt=""
    width="1"
    height="1"
    decoding="async"
    aria-hidden="true"
  />
</template>
