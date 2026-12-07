# Invalidation

Invalidation is needed for replay/rewind. TPF supports three levels:

- **Version tags**: logical invalidation by changing `x-pipeline-version`.
- **Explicit invalidation**: a dedicated invalidation step.
- **Bulk invalidation**: clear all entries for a step input type.

## Version tags (preferred)

Set a new version tag to avoid reusing stale data:

```yaml
x-pipeline-version: v3
```

This keeps old cache entries but makes them unreachable.

## Explicit invalidation (per item)

Declare the invalidation plugin and attach it before the target step (at pipeline ingress with `and cache-invalidate` on the pipeline header, or on the preceding step):

```tpl
plugin cache-invalidate = org.pipelineframework.plugin.cache.CacheInvalidationService
bind ProcessParseDocumentService = java org.pipelineframework.search.service.ProcessParseDocumentService

pipeline of ParsedDocument: parse and cache-invalidate
  parse RawDocument using ProcessParseDocumentService
```

This uses the configured cache key strategies to invalidate a single entry.

Invalidation runs only when replay is explicitly requested:

```yaml
x-pipeline-replay: true
```

## Bulk invalidation (by input type)

Use the bulk invalidation plugin to clear all entries for a step input type:

```tpl
plugin cache-invalidate-all = org.pipelineframework.plugin.cache.CacheInvalidationAllService
bind ProcessParseDocumentService = java org.pipelineframework.search.service.ProcessParseDocumentService

pipeline of ParsedDocument: parse and cache-invalidate-all
  parse RawDocument using ProcessParseDocumentService
```

Bulk invalidation requires a backend that can enumerate keys (Redis or in-memory). Caffeine does not support prefix invalidation.

Bulk invalidation also requires `x-pipeline-replay: true`.

## Search example snippets

Equivalent `.tpl` form of [`search/config/pipeline.yaml`](https://github.com/The-Pipeline-Framework/pipelineframework-reference-implementations/blob/main/search/config/pipeline.yaml):

```tpl
plugin cache-invalidate = org.pipelineframework.plugin.cache.CacheInvalidationService
plugin cache-invalidate-all = org.pipelineframework.plugin.cache.CacheInvalidationAllService

bind ProcessParseDocumentService = java org.pipelineframework.search.service.ProcessParseDocumentService
bind ProcessTokenizeContentService = java org.pipelineframework.search.service.ProcessTokenizeContentService

pipeline of TokenizedContent: main and cache-invalidate-all
  parse RawDocument using ProcessParseDocumentService and cache-invalidate
  tokenize ParsedDocument using ProcessTokenizeContentService
```

Why these targets?

- `ProcessTokenizeContentService` invalidation is per-item: if you update tokenisation logic or fix a tokenizer bug, you can rewind from the tokenize step and ensure each document is re-tokenised instead of served from cache. This clears a single document entry for that step, which is efficient during a replay pass.
- `ProcessParseDocumentService` bulk invalidation is a step-wide reset: if the HTML parser changes or you need to re-run parsing for all documents, you invalidate everything for that step input type in one go, then replay the pipeline. This avoids stale parse outputs while keeping earlier crawl data intact.

## TTL backstop

TTL is not a correctness mechanism, but a safety net:

```properties
pipeline.cache.ttl=PT10M
```

Use it to limit resource growth, even when relying on version tags.
