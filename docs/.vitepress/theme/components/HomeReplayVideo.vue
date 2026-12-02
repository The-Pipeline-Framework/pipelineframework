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
import { onBeforeUnmount, onMounted, ref } from 'vue'

const videoRef = ref(null)
const isPlaying = ref(false)
let reducedMotionQuery
let handleMotionChange

function syncAutoplayWithPreference(prefersReducedMotion) {
  const video = videoRef.value
  if (!video) {
    return
  }
  if (prefersReducedMotion) {
    video.pause()
    isPlaying.value = false
    return
  }
  const playPromise = video.play()
  if (playPromise && typeof playPromise.catch === 'function') {
    playPromise.catch(() => {
      isPlaying.value = false
    })
  }
}

function togglePlayback() {
  const video = videoRef.value
  if (!video) {
    return
  }
  if (video.paused) {
    const playPromise = video.play()
    if (playPromise && typeof playPromise.catch === 'function') {
      playPromise.catch(() => {
        isPlaying.value = false
      })
    }
  } else {
    video.pause()
  }
}

onMounted(() => {
  reducedMotionQuery = window.matchMedia('(prefers-reduced-motion: reduce)')
  handleMotionChange = (event) => syncAutoplayWithPreference(event.matches)
  reducedMotionQuery.addEventListener('change', handleMotionChange)
  syncAutoplayWithPreference(reducedMotionQuery.matches)
})

onBeforeUnmount(() => {
  if (reducedMotionQuery && handleMotionChange) {
    reducedMotionQuery.removeEventListener('change', handleMotionChange)
  }
})
</script>

<template>
  <div class="home-cinematic-media">
    <a class="home-cinematic-video-link" href="/replay-viewer/" aria-label="Open the replay viewer">
      <video
        ref="videoRef"
        class="home-cinematic-video"
        width="1600"
        height="900"
        muted
        loop
        playsinline
        preload="metadata"
        poster="/home/replay-proof-poster.jpg"
        @play="isPlaying = true"
        @pause="isPlaying = false"
      >
        <source src="/home/replay-proof.webm" type="video/webm" />
        <source src="/home/replay-proof.mp4" type="video/mp4" />
      </video>
    </a>
    <button
      type="button"
      class="home-cinematic-toggle"
      @click="togglePlayback"
    >
      {{ isPlaying ? 'Pause preview' : 'Play preview' }}
    </button>
  </div>
</template>
