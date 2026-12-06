/*
 * Copyright (c) 2023-2026 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// .vitepress/theme/index.js
import DefaultTheme from 'vitepress/theme'
import {h} from 'vue'
import './custom.css'
import './mermaid.css'
import './glossary.css'
import './coffee-machine.css'
import Callout from './components/Callout.vue'
import FeaturedArticles from './components/FeaturedArticles.vue'
import HeroSection from './components/HeroSection.vue'
import HomeBlueprintExplorer from './components/HomeBlueprintExplorer.vue'
import HomeHeroCodeCard from './components/HomeHeroCodeCard.vue'
import HomeQuickstartTabs from './components/HomeQuickstartTabs.vue'
import HomeReplayVideo from './components/HomeReplayVideo.vue'
import HomeScrollStory from './components/HomeScrollStory.vue'
import VersionBadge from './components/VersionBadge.vue'
import LatestReleases from './components/LatestReleases.vue'
import MermaidDiagramEnhancer from './components/MermaidDiagramEnhancer.vue'
import SiteFooter from './components/SiteFooter.vue'
import TpfGlossaryTooltip from './components/TpfGlossaryTooltip.vue'
import TpfMermaid from './components/TpfMermaid.vue'
import GlossaryIndex from './components/GlossaryIndex.vue'
import SidebarAccordion from './components/SidebarAccordion.vue'
import CoffeeFaqFooter from './components/coffee-machine/CoffeeFaqFooter.vue'
import CoffeeMachineLanding from './components/coffee-machine/CoffeeMachineLanding.vue'
import CoffeeMisconceptions from './components/coffee-machine/CoffeeMisconceptions.vue'
import CoffeePersonas from './components/coffee-machine/CoffeePersonas.vue'
import CoffeeQuotes from './components/coffee-machine/CoffeeQuotes.vue'
import CoffeeSearch from './components/coffee-machine/CoffeeSearch.vue'

function installReplayViewerHardNavigation() {
  if (typeof window === 'undefined' || window.__tpfReplayViewerHardNavInstalled) {
    return
  }
  window.__tpfReplayViewerHardNavInstalled = true
  const replayViewerPaths = new Set(['/replay-viewer/', '/replay-viewer/index.html'])
  window.addEventListener('click', (event) => {
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) {
      return
    }
    const anchor = event.target instanceof Element ? event.target.closest('a[href]') : null
    if (!anchor) {
      return
    }
    const href = anchor.getAttribute('href')
    if (!replayViewerPaths.has(href)) {
      return
    }
    event.preventDefault()
    event.stopImmediatePropagation()
    window.location.assign('/replay-viewer/')
  }, true)

  window.addEventListener('popstate', () => {
    if (window.location.pathname.startsWith('/replay-viewer/')) {
      window.location.replace('/replay-viewer/')
    }
  })
}

export default {
  ...DefaultTheme,
  Layout() {
    return h('div', [
      h(DefaultTheme.Layout, null, {
        'home-hero-info-before': () =>
          h('div', { class: 'tpf-hero-eyebrow' }, [
            h('span', { class: 'tpf-hero-eyebrow__badge' }, 'Open Source · Apache-2.0'),
            h('span', { class: 'tpf-hero-eyebrow__sep', 'aria-hidden': 'true' }, '·'),
            h('span', { class: 'tpf-hero-eyebrow__text' }, 'Durable Pipelines & AI Applications')
          ]),
        'home-hero-image': () => h(HomeHeroCodeCard),
        'doc-before': () => h(VersionBadge),
        'doc-after': () => h(CoffeeFaqFooter),
        'layout-bottom': () => h(SiteFooter)
      }),
      h(SidebarAccordion),
      h(MermaidDiagramEnhancer)
    ])
  },
  enhanceApp({ app }) {
    app.component('Callout', Callout)
    app.component('FeaturedArticles', FeaturedArticles)
    app.component('HeroSection', HeroSection)
    app.component('HomeBlueprintExplorer', HomeBlueprintExplorer)
    app.component('HomeHeroCodeCard', HomeHeroCodeCard)
    app.component('HomeQuickstartTabs', HomeQuickstartTabs)
    app.component('HomeReplayVideo', HomeReplayVideo)
    app.component('HomeScrollStory', HomeScrollStory)
    app.component('LatestReleases', LatestReleases)
    app.component('SiteFooter', SiteFooter)
    app.component('TpfMermaid', TpfMermaid)
    app.component('CoffeeMachineLanding', CoffeeMachineLanding)
    app.component('CoffeeMisconceptions', CoffeeMisconceptions)
    app.component('CoffeePersonas', CoffeePersonas)
    app.component('CoffeeQuotes', CoffeeQuotes)
    app.component('CoffeeSearch', CoffeeSearch)
    app.component('GlossaryTooltip', TpfGlossaryTooltip)
    app.component('GlossaryIndex', GlossaryIndex)
    installReplayViewerHardNavigation()
  }
}
