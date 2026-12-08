import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  SCARF_PIXELS,
  SCARF_PIXEL_ENDPOINT,
  buildScarfPixelUrl,
  normalizeRoutePath,
  resolveScarfPixelId,
  resolveScarfPixelUrl
} from '../.vitepress/theme/scarf.js'

test('Scarf pixel endpoint uses the custom CNAME domain and appends nav sequence only on SPA transitions', () => {
  assert.equal(SCARF_PIXEL_ENDPOINT, 'https://scarf.pipelineframework.org/a.png')
  assert.equal(
    buildScarfPixelUrl(SCARF_PIXELS.frontPage),
    'https://scarf.pipelineframework.org/a.png?x-pxid=e72e00c4-7cba-46a9-8dff-8c077c4edfef'
  )
  assert.equal(
    resolveScarfPixelUrl('/architecture/await-boundaries', 0),
    'https://scarf.pipelineframework.org/a.png?x-pxid=18b5072c-b20a-4e49-bb0a-59b49381e51e'
  )
  assert.equal(
    resolveScarfPixelUrl('/architecture/execution-safety', 1),
    'https://scarf.pipelineframework.org/a.png?x-pxid=18b5072c-b20a-4e49-bb0a-59b49381e51e&nav=1'
  )
  assert.equal(
    resolveScarfPixelUrl('/architecture/await-boundaries', 2),
    'https://scarf.pipelineframework.org/a.png?x-pxid=18b5072c-b20a-4e49-bb0a-59b49381e51e&nav=2'
  )
})

test('normalizeRoutePath strips queries, hashes, .html suffixes, and trailing slashes', () => {
  assert.equal(normalizeRoutePath('/'), '/')
  assert.equal(normalizeRoutePath('/index.html'), '/')
  assert.equal(normalizeRoutePath('/develop/pipeline-language/'), '/develop/pipeline-language')
  assert.equal(normalizeRoutePath('/deploy/cli-installation.html?ref=home#install'), '/deploy/cli-installation')
  assert.equal(normalizeRoutePath('architecture/coffee-machine/index.html'), '/architecture/coffee-machine')
})

test('Scarf route resolver maps every funnel stage and preserves specificity precedence', () => {
  // Front page
  assert.equal(resolveScarfPixelId('/'), SCARF_PIXELS.frontPage)
  assert.equal(resolveScarfPixelId('/index.html'), SCARF_PIXELS.frontPage)

  // Hands-on adoption intent (including /deploy/cli-installation ahead of /deploy/**)
  assert.equal(resolveScarfPixelId('/develop/pipeline-language/'), SCARF_PIXELS.handsOnAdoption)
  assert.equal(resolveScarfPixelId('/develop/pipeline-language/expressions-and-parallel'), SCARF_PIXELS.handsOnAdoption)
  assert.equal(resolveScarfPixelId('/deploy/cli-installation'), SCARF_PIXELS.handsOnAdoption)
  assert.equal(resolveScarfPixelId('/develop/examples/catalogue'), SCARF_PIXELS.handsOnAdoption)

  // Ecosystem demand signal
  assert.equal(resolveScarfPixelId('/develop/polyglot/'), SCARF_PIXELS.ecosystemDemand)
  assert.equal(resolveScarfPixelId('/develop/polyglot/typescript'), SCARF_PIXELS.ecosystemDemand)
  assert.equal(resolveScarfPixelId('/develop/polyglot/python'), SCARF_PIXELS.ecosystemDemand)
  assert.equal(resolveScarfPixelId('/develop/polyglot/php'), SCARF_PIXELS.ecosystemDemand)
  assert.equal(resolveScarfPixelId('/develop/spring-support'), SCARF_PIXELS.ecosystemDemand)

  // Organic / social content funnel (Coffee Machine ahead of /architecture/**)
  assert.equal(resolveScarfPixelId('/architecture/coffee-machine/'), SCARF_PIXELS.organicContent)
  assert.equal(resolveScarfPixelId('/architecture/coffee-machine/quotes'), SCARF_PIXELS.organicContent)

  // Architect / staff-engineer evaluation
  assert.equal(resolveScarfPixelId('/architecture/await-boundaries'), SCARF_PIXELS.architectEvaluation)
  assert.equal(resolveScarfPixelId('/architecture/execution-safety'), SCARF_PIXELS.architectEvaluation)
  assert.equal(resolveScarfPixelId('/architecture/caching/'), SCARF_PIXELS.architectEvaluation)
  assert.equal(resolveScarfPixelId('/decisions/0092-polyglot-java-execution-engine-and-foreign-function-host'), SCARF_PIXELS.architectEvaluation)

  // Use-case intent
  assert.equal(resolveScarfPixelId('/value/ai-and-agentic-applications'), SCARF_PIXELS.useCaseIntent)
  assert.equal(resolveScarfPixelId('/value/saas-integration'), SCARF_PIXELS.useCaseIntent)
  assert.equal(resolveScarfPixelId('/develop/extension/mcp-connector-import'), SCARF_PIXELS.useCaseIntent)
  assert.equal(resolveScarfPixelId('/develop/extension/graphql-connector'), SCARF_PIXELS.useCaseIntent)
  assert.equal(resolveScarfPixelId('/develop/extension/llm-query'), SCARF_PIXELS.useCaseIntent)
  assert.equal(resolveScarfPixelId('/develop/connectors/openapi-import'), SCARF_PIXELS.useCaseIntent)
  assert.equal(resolveScarfPixelId('/develop/oauth-connections/'), SCARF_PIXELS.useCaseIntent)

  // Production-readiness intent
  assert.equal(resolveScarfPixelId('/deploy/aws-lambda'), SCARF_PIXELS.productionReadiness)
  assert.equal(resolveScarfPixelId('/deploy/polyglot'), SCARF_PIXELS.productionReadiness)
  assert.equal(resolveScarfPixelId('/operate/circuit-breakers'), SCARF_PIXELS.productionReadiness)
  assert.equal(resolveScarfPixelId('/operate/observability/metrics'), SCARF_PIXELS.productionReadiness)

  // Replay viewer
  assert.equal(resolveScarfPixelId('/replay-viewer/'), SCARF_PIXELS.replayViewer)

  // Unmatched routes emit no pixel
  assert.equal(resolveScarfPixelUrl('/versions/'), null)
  assert.equal(resolveScarfPixelUrl('/glossary'), null)
})

test('README embeds the GitHub top-of-funnel Scarf pixel via custom CNAME', () => {
  const readme = readFileSync(new URL('../../README.md', import.meta.url), 'utf8')
  assert.match(
    readme,
    /src="https:\/\/scarf\.pipelineframework\.org\/a\.png\?x-pxid=326ecf70-e79a-4230-b566-1a2aa2531c28"/
  )
})
