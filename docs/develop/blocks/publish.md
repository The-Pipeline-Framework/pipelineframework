# Publish a Block

A Block artifact contains a schema-1 manifest at `META-INF/pipeline/blocks.json` and one or more
`.tpl` or `.yaml` Pipeline definition resources.

```mermaid
flowchart TB
    M[blocks.json] --> D[Definition resources]
    D --> T[Canonical types]
    D --> S[Services and nested pipelines]
    D --> Q[Declared Query or Command requirements]
```

```json
{
  "schemaVersion": 1,
  "namespace": "org.example.documents",
  "artifact": {
    "groupId": "org.example",
    "artifactId": "document-block",
    "version": "${project.version}"
  },
  "definitions": [
    {
      "name": "extract-document",
      "resource": "META-INF/pipeline/document.tpl",
      "requires": {
        "document.lookup": { "kind": "QUERY" }
      }
    }
  ]
}
```

```tpl
java org.example.documents
  record DocumentLookupRequest
    documentId: string
  record RawDocument
    documentId: string
    body: string
  record ExtractedDocument
    documentId: string
    text: string

bind ExtractDocumentService = java org.example.documents.ExtractDocumentService

pipeline of ExtractedDocument: extract-document
  query DocumentLookupRequest using document.lookup/fetch.document@1 (capture = [documentId])
  extract RawDocument using ExtractDocumentService
```

Inside the referenced `.tpl` fragment (with no `app` or `module` header), authored services and
nested `pipeline <Input> using <name>` composition use the same shape as local definitions. A Query
or Command step refers to the manifest requirement name and operation in
`using <capability>/<operation>@1` (for example `document.lookup/fetch.document@1` or
`graphql.read/execute.query@1`). It cannot own the consuming application's connector binding,
credentials, or Command identity policy.

Current Block imports deliberately reject application/runtime declarations, Await boundaries, remote
operators, connector bindings, and checkpoint behaviour. A Block may declare a finite dynamic
callable catalogue, or one application-bound typed Query callable slot, and dispatch it through
ordinary Query semantics. Package definitions
must not collide with local definitions or another package's qualified identity. Prefer qualified
`namespace/name` references when ambiguity is possible.

Use the shipped
[`document-text-extraction`](https://github.com/The-Pipeline-Framework/pipelineframework-blocks/tree/main/document-text-extraction)
and [`graphql`](https://github.com/The-Pipeline-Framework/pipelineframework-blocks/tree/main/graphql)
artifacts as current examples. The durable rationale is recorded in [ADR-0024](/decisions/0024-packaged-blocks-are-static-composition-imports)
and [ADR-0028](/decisions/0028-block-connector-capabilities-are-application-bound). Repository
ownership is recorded in [ADR-0057](/decisions/0057-packaged-blocks-have-independent-release-ownership).
