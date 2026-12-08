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

export const SCARF_PIXEL_ENDPOINT = 'https://scarf.pipelineframework.org/a.png'

export const SCARF_PIXELS = Object.freeze({
  frontPage: 'e72e00c4-7cba-46a9-8dff-8c077c4edfef',
  handsOnAdoption: 'ed92fe92-0934-4ed8-9a5b-5f7589d86a81',
  ecosystemDemand: 'f1e046d2-bfc3-4e6e-a9a0-7ac8bc07e857',
  architectEvaluation: '18b5072c-b20a-4e49-bb0a-59b49381e51e',
  useCaseIntent: '7ed77884-3af4-4e98-a83c-085f6645c18c',
  productionReadiness: '8259c036-0220-4141-a6fd-53fe922776d0',
  replayViewer: '7f309e87-d1be-4cad-86e2-731df4315998',
  githubTraffic: '326ecf70-e79a-4230-b566-1a2aa2531c28',
  organicContent: '6f186b83-c82f-4f65-8031-849fd69547bb'
})

export function normalizeRoutePath(rawPath) {
  if (typeof rawPath !== 'string' || rawPath.length === 0) {
    return '/'
  }
  const withoutHashOrQuery = rawPath.split(/[?#]/, 1)[0]
  let normalized = withoutHashOrQuery.startsWith('/') ? withoutHashOrQuery : `/${withoutHashOrQuery}`
  normalized = normalized.replace(/\/index(?:\.html)?$/i, '/')
  normalized = normalized.replace(/\.html$/i, '')
  if (normalized.length > 1) {
    normalized = normalized.replace(/\/+$/, '')
  }
  return normalized || '/'
}

function matchesPrefix(path, prefix) {
  return path === prefix || path.startsWith(`${prefix}/`)
}

const ROUTE_RULES = [
  {
    pixelId: SCARF_PIXELS.frontPage,
    match: (path) => path === '/'
  },
  {
    // Evaluate Coffee Machine before general /architecture
    pixelId: SCARF_PIXELS.organicContent,
    match: (path) => matchesPrefix(path, '/architecture/coffee-machine')
  },
  {
    // Evaluate CLI installation before general /deploy
    pixelId: SCARF_PIXELS.handsOnAdoption,
    match: (path) =>
      matchesPrefix(path, '/develop/pipeline-language') ||
      matchesPrefix(path, '/deploy/cli-installation') ||
      matchesPrefix(path, '/develop/examples') ||
      matchesPrefix(path, '/develop/pipeline-template') ||
      matchesPrefix(path, '/develop/code-a-step')
  },
  {
    pixelId: SCARF_PIXELS.ecosystemDemand,
    match: (path) =>
      matchesPrefix(path, '/develop/polyglot') ||
      matchesPrefix(path, '/develop/spring-support')
  },
  {
    pixelId: SCARF_PIXELS.useCaseIntent,
    match: (path) =>
      path === '/value/ai-and-agentic-applications' ||
      path === '/value/saas-integration' ||
      matchesPrefix(path, '/develop/blocks') ||
      matchesPrefix(path, '/develop/connectors') ||
      matchesPrefix(path, '/develop/expansions') ||
      matchesPrefix(path, '/develop/oauth-connections') ||
      path === '/develop/extension/mcp-connector-import' ||
      path === '/develop/extension/graphql-connector' ||
      path === '/develop/extension/llm-query' ||
      path === '/develop/extension/embedding-and-vector-connectors' ||
      path === '/develop/extension/command-connectors' ||
      path === '/develop/extension/pinned-http-connector'
  },
  {
    pixelId: SCARF_PIXELS.architectEvaluation,
    match: (path) =>
      matchesPrefix(path, '/architecture') ||
      matchesPrefix(path, '/decisions')
  },
  {
    pixelId: SCARF_PIXELS.productionReadiness,
    match: (path) =>
      matchesPrefix(path, '/deploy') ||
      matchesPrefix(path, '/operate')
  },
  {
    pixelId: SCARF_PIXELS.replayViewer,
    match: (path) =>
      matchesPrefix(path, '/replay-viewer') ||
      matchesPrefix(path, '/replay-viewer-app')
  }
]

export function resolveScarfPixelId(rawPath) {
  const path = normalizeRoutePath(rawPath)
  for (const rule of ROUTE_RULES) {
    if (rule.match(path)) {
      return rule.pixelId
    }
  }
  return null
}

export function buildScarfPixelUrl(pixelId, navigationSequence = 0) {
  const base = `${SCARF_PIXEL_ENDPOINT}?x-pxid=${pixelId}`
  return navigationSequence > 0 ? `${base}&nav=${navigationSequence}` : base
}

export function resolveScarfPixelUrl(rawPath, navigationSequence = 0) {
  const pixelId = resolveScarfPixelId(rawPath)
  return pixelId ? buildScarfPixelUrl(pixelId, navigationSequence) : null
}
