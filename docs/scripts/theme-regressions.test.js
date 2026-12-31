import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import test from 'node:test'

const config = readFileSync(
  new URL('../.vitepress/config.js', import.meta.url),
  'utf8'
)
const mermaidEnhancer = readFileSync(
  new URL('../.vitepress/theme/components/MermaidDiagramEnhancer.vue', import.meta.url),
  'utf8'
)
const mermaidStyles = readFileSync(
  new URL('../.vitepress/theme/mermaid.css', import.meta.url),
  'utf8'
)
const glossaryStyles = readFileSync(
  new URL('../.vitepress/theme/glossary.css', import.meta.url),
  'utf8'
)
const customStyles = readFileSync(
  new URL('../.vitepress/theme/custom.css', import.meta.url),
  'utf8'
)
const headers = readFileSync(
  new URL('../public/_headers', import.meta.url),
  'utf8'
)

test('Mermaid lightbox uses native dialog and scopes cloned SVG identifiers without v-html', () => {
  assert.match(mermaidEnhancer, /stageContainer\.replaceChildren\(buildLightboxSvgElement\(svg\)\)/)
  assert.doesNotMatch(mermaidEnhancer, /svg\.outerHTML/)
  assert.doesNotMatch(mermaidEnhancer, /v-html/)
  assert.match(mermaidEnhancer, /element\.id = replacement/)
  assert.match(mermaidEnhancer, /scopeReferences\(style\.textContent/)
  assert.match(mermaidEnhancer, /<dialog\b[\s\S]*closedby="any"/)
  assert.match(mermaidEnhancer, /dialog\.showModal\(\)/)
  assert.match(mermaidEnhancer, /'closedBy' in HTMLDialogElement\.prototype/)
})

test('expanded Mermaid diagrams stay readable and accessible at desktop and mobile widths', () => {
  assert.match(mermaidStyles, /min-width: min\(100%, 1400px\)/)
  assert.match(mermaidStyles, /\.tpf-mermaid-lightbox__stage \{[\s\S]*?overflow: auto/)
  assert.doesNotMatch(mermaidStyles, /min-width: min\(1400px, 160vw\)/)
  assert.match(mermaidStyles, /dialog\.tpf-mermaid-lightbox:modal[\s\S]*overscroll-behavior: contain/)
  assert.match(mermaidStyles, /dialog\.tpf-mermaid-lightbox::backdrop[\s\S]*overscroll-behavior: contain/)
  assert.doesNotMatch(mermaidStyles, /\.vp-doc \.mermaid:focus-visible\s*\{[^}]*outline:\s*none/)
  assert.match(mermaidStyles, /\.vp-doc \.mermaid:focus-visible\s*\{[^}]*outline:\s*3px solid/)
})

test('theme avoids duplicate font imports and uses standard scrollbar and color-scheme declarations', () => {
  assert.doesNotMatch(customStyles, /@import\s+url\(['"]https:\/\/fonts\.googleapis\.com/)
  assert.match(customStyles, /color-scheme:\s*light/)
  assert.match(customStyles, /\.dark:root\s*\{[\s\S]*?color-scheme:\s*dark/)
  assert.match(customStyles, /scrollbar-color:/)
  assert.match(customStyles, /@supports not \(scrollbar-color: auto\)/)
  assert.match(customStyles, /@media \(prefers-contrast: more\)/)
  assert.match(config, /name:\s*'color-scheme',\s*content:\s*'light dark'/)
  assert.equal((config.match(/fonts\.googleapis\.com\/css2/g) ?? []).length, 1)
})

test('Cloudflare Pages headers ship baseline browser security headers', () => {
  assert.match(headers, /X-Content-Type-Options:\s*nosniff/)
  assert.match(headers, /Referrer-Policy:\s*strict-origin-when-cross-origin/)
  assert.match(headers, /Content-Security-Policy:\s*frame-ancestors 'self'/)
})

test('glossary tooltips wrap and remain viewport bounded', () => {
  assert.match(glossaryStyles, /white-space: normal !important/)
  assert.match(glossaryStyles, /max-width: min\(20rem, calc\(100vw - 2rem\)\)/)
  assert.match(glossaryStyles, /position: fixed/)
})

test('desktop documentation pages remove the hidden-sidebar content cap', () => {
  assert.match(customStyles, /\.VPDoc\.has-sidebar > \.container > \.content,[^{}]*\{[^}]*max-width: none !important/)
  assert.match(customStyles, /\.VPDoc\.has-sidebar\.has-aside \.content-container/)
})

test('dark mode primary brand buttons preserve WCAG contrast and mobile code blocks stay aligned', () => {
  assert.match(customStyles, /\.dark:root\s*\{[\s\S]*?--vp-button-brand-bg:\s*#2563eb/)
  assert.match(customStyles, /\.dark:root\s*\{[\s\S]*?--vp-button-brand-hover-bg:\s*#1d4ed8/)
  assert.match(customStyles, /\.dark:root\s*\{[\s\S]*?--vp-button-brand-text:\s*#ffffff/)
  assert.match(customStyles, /\.vp-doc div\[class\*='language-'\]\s*\{[\s\S]*?margin-inline:\s*0 !important/)
  assert.doesNotMatch(customStyles, /\.tpf-story__step-trigger\s*\{[^}]*opacity:\s*0\.[0-8]/)
})

test('homepage interactive tabs connect controls to panels', () => {
  const blueprintExplorer = readFileSync(
    new URL('../.vitepress/theme/components/HomeBlueprintExplorer.vue', import.meta.url),
    'utf8'
  )
  const quickstartTabs = readFileSync(
    new URL('../.vitepress/theme/components/HomeQuickstartTabs.vue', import.meta.url),
    'utf8'
  )
  const scrollStory = readFileSync(
    new URL('../.vitepress/theme/components/HomeScrollStory.vue', import.meta.url),
    'utf8'
  )
  assert.match(blueprintExplorer, /aria-controls="bp-tabpanel"/)
  assert.match(blueprintExplorer, /id="bp-tabpanel"/)
  assert.match(quickstartTabs, /id="qs-card-agent"/)
  assert.match(quickstartTabs, /id="qs-card-cli"/)
  assert.match(quickstartTabs, /id="qs-card-host"/)
  assert.match(quickstartTabs, /https:\/\/app\.runtpf\.com/)
  assert.match(quickstartTabs, /https:\/\/runtpf\.com/)
  assert.match(scrollStory, /Math\.min\(window\.innerHeight \* 0\.33, 290\)/)
  assert.match(scrollStory, /triggerRefs\[idx\]/)
  assert.match(scrollStory, /window\.scrollTo\(\{[\s\S]*?top:\s*destinationY/)
  assert.doesNotMatch(scrollStory, /rootMargin:\s*'-34% 0px -46% 0px'/)
})

test('site emits canonical, Open Graph image, Twitter card, and hydration-safe Mermaid markup', () => {
  assert.match(config, /property:\s*'og:image'/)
  assert.match(config, /name:\s*'twitter:card',\s*content:\s*'summary_large_image'/)
  assert.match(config, /rel:\s*'canonical'/)
  assert.match(config, /<ClientOnly><TpfMermaid graph=/)
  assert.doesNotMatch(config, /A framework for building reactive pipeline processing systems/)
})

test('desktop 1280px navbar stays unclipped and managed hosting bridges preserve OSS neutrality', () => {
  const managedHostingDoc = readFileSync(
    new URL('../deploy/managed-hosting.md', import.meta.url),
    'utf8'
  )
  const deployIndex = readFileSync(
    new URL('../deploy/index.md', import.meta.url),
    'utf8'
  )
  const operateIndex = readFileSync(
    new URL('../operate/index.md', import.meta.url),
    'utf8'
  )
  const liveDemo = readFileSync(
    new URL('../.vitepress/theme/components/HomeLiveDemo.vue', import.meta.url),
    'utf8'
  )
  assert.match(customStyles, /@media \(min-width: 960px\) and \(max-width: 1439px\)/)
  assert.match(customStyles, /\.VPNavBarSearch \.DocSearch-Button\s*\{[^}]*width:\s*104px/)
  assert.match(config, /\{text:\s*'Hosting',\s*link:\s*'https:\/\/runtpf\.com'\}/)
  assert.match(managedHostingDoc, /https:\/\/runtpf\.com/)
  assert.match(managedHostingDoc, /https:\/\/app\.runtpf\.com/)
  assert.match(managedHostingDoc, /Java 25 \(Quarkus \+ SnapStart\)/)
  assert.match(managedHostingDoc, /TypeScript \(Node\.js 22\)/)
  assert.match(managedHostingDoc, /Python 3\.13/)
  assert.match(managedHostingDoc, /us-east-2/)
  assert.match(managedHostingDoc, /eu-central-1/)
  assert.match(managedHostingDoc, /native cron schedules/)
  assert.match(managedHostingDoc, /inbound webhooks/)
  assert.match(managedHostingDoc, /\/v1\/queries\/\{queryId\}/)
  assert.match(managedHostingDoc, /IAM_GRANT/)
  assert.match(managedHostingDoc, /Moving between managed hosting and self-hosting/)
  assert.match(deployIndex, /\/deploy\/managed-hosting/)
  assert.match(operateIndex, /\/deploy\/managed-hosting/)
  assert.match(liveDemo, /https:\/\/runtpf\.com\/demo/)
  assert.match(liveDemo, /aria-controls="demo-panel-studio"/)
  assert.match(liveDemo, /aria-controls="demo-panel-tpl"/)
  assert.match(liveDemo, /role="tabpanel"/)
  assert.match(liveDemo, /onTabKeydown/)
  assert.match(liveDemo, /return `\$\{currency\} \$\{price\}`/)
  for (const content of [managedHostingDoc, deployIndex, operateIndex, liveDemo]) {
    assert.doesNotMatch(content, /\bTPF Cloud\b/i)
  }
})
