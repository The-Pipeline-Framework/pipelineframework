# Blocks and Connectors in TPL

TPF draws a strict ownership boundary between reusable computation (**Blocks**) and
application-owned external authority (**Connectors** and **Command policies**). `.tpl` expresses
both sides cleanly with zero ambiguity.

```mermaid
flowchart TB
    subgraph BLOCK["Packaged Block JAR (META-INF/pipeline/)"]
      BJ["blocks.json manifest\n(declares required capabilities)"]
      BT["graphql.tpl\n(uses graphql.read/execute.query@1)"]
      BJ --> BT
    end
    subgraph APP["Consuming Application (pipeline.tpl)"]
      CONN["connector primary-graphql = graphql.smallrye@1 (...)"]
      USE["use block org.pipelineframework.graphql/graphql-query\n  bind graphql.read to primary-graphql"]
      PIPE["pipeline of GraphQlResult: main\n  pipeline GraphQlQueryRequest using graphql-query"]
      CONN --> USE --> PIPE
    end
    BT -. "linked at compile time" .-> USE
```

## 1. Declaring Application Connectors

Connectors themselves are implemented as Java SPI providers (see [Author a Boundary](../connectors/authoring)).
An application declares and configures its Connector instances at the top of `pipeline.tpl`:

```tpl
connector decision-model = llm.openai@1 (
  connection = "primary-llm",
  model      = "gpt-4.1-mini"
)

connector primary-graphql = graphql.smallrye@1 (
  connection = "primary-graphql",
  operations = (
    "customer.lookup" = (
      kind          = QUERY,
      operationName = CustomerLookup,
      resource      = "graphql/customer-lookup.graphql",
      sha256        = "bce03f6448ac6810ddd31d019cc6f6ebb9644d1c556d1b67fd64328fe91bdc18"
    ),
    "customer.update" = (
      kind          = MUTATION,
      operationName = CustomerUpdate,
      resource      = "graphql/customer-update.graphql",
      sha256        = "d8880449c38b3c50c2102bff7a8132267d31ec249ba6e60d2d721d6c21235514"
    )
  )
)
```

Quoted string keys (`"customer.lookup" = (...)`) work anywhere inside parameter maps whenever a
provider expects dotted configuration keys.

## 2. Consuming a Packaged Block (`use block`)

When an application adds a Block dependency to its POM, it binds the Block’s required capabilities
to application-owned Connectors—and supplies Command authority (`id`, `duplicates`, `policy`) for
any `COMMAND` requirement—using `use block`:

```tpl
module org.acme.customerops
app "Customer Operations" via local on compute

bind GraphQlEffectKeyCommandIdGenerator = java org.pipelineframework.connector.graphql.GraphQlEffectKeyCommandIdGenerator
bind GraphQlAgentState = java org.pipelineframework.blocks.graphql.agent.GraphQlAgentState
bind GraphQlAgentCompletion = java org.pipelineframework.blocks.graphql.agent.GraphQlAgentCompletion

connector decision-model = llm.openai@1 (connection = "primary-llm")
connector primary-graphql = graphql.smallrye@1 (connection = "primary-graphql")

use block org.pipelineframework.graphql/graphql-agent
  bind llm.decide to decision-model
  bind graphql.read to primary-graphql
  bind graphql.write to primary-graphql (
    id         = GraphQlEffectKeyCommandIdGenerator,
    duplicates = return_recorded,
    policy     = (
      requiredExecutionPosture   = AUTOMATED,
      minimumMachineConfirmation = PROVIDER_ACKNOWLEDGED
    )
  )

pipeline of GraphQlAgentCompletion: main
  pipeline GraphQlAgentState using graphql-agent terminal
```

- `use block <namespace>/<name> [as <alias>]` imports the Block and registers `<alias>` (defaulting
  to `<name>`) for `pipeline <In> using <alias>`.
- Each `bind <capability> to <connector>` line links a Block requirement at compile time.
- Command requirements supply `id` (lowers to `commandIdGenerator`), `duplicates` (lowers to
  `duplicatePolicy`), and `policy`.
- `use block` bindings are compile-time only: they are linked and removed before runtime execution
  and never become ambient configuration.

## 3. Authoring a Reusable Block in `.tpl`

A Block module packages two resources under `src/main/resources/META-INF/pipeline/`:

1. **`blocks.json`** — the static Block manifest declaring the namespace, artifact coordinates,
   `.tpl` resource path, and required `QUERY`/`COMMAND` capabilities.
2. **`<block-name>.tpl`** — the Block fragment itself (with **no `app` or `module` header**).

### Example 1: Protocol Types & Dotted Capabilities (`graphql.tpl`)

```tpl
bind <tpf.graphql.GraphQlQueryRequest> = java org.pipelineframework.connector.graphql.GraphQlQueryRequest
bind <tpf.graphql.GraphQlMutationRequest> = java org.pipelineframework.connector.graphql.GraphQlMutationRequest
bind <tpf.graphql.GraphQlResponse> = java org.pipelineframework.connector.graphql.GraphQlResponse
bind <tpf.graphql.GraphQlResult> = java org.pipelineframework.connector.graphql.GraphQlResult

bind CanonicalizeGraphQlQueryService = java org.pipelineframework.blocks.graphql.CanonicalizeGraphQlQueryService
bind CanonicalizeGraphQlMutationService = java org.pipelineframework.blocks.graphql.CanonicalizeGraphQlMutationService
bind NormalizeGraphQlResponseService = java org.pipelineframework.blocks.graphql.NormalizeGraphQlResponseService

pipeline of GraphQlResult: graphql-query
  canonicalize GraphQlQueryRequest using CanonicalizeGraphQlQueryService
  query GraphQlQueryRequest using graphql.read/execute.query@1 (capture = [operationKey, variablesJson])
  normalize GraphQlResponse using NormalizeGraphQlResponseService

pipeline of GraphQlResult: graphql-mutation
  canonicalize GraphQlMutationRequest using CanonicalizeGraphQlMutationService
  command GraphQlMutationRequest using graphql.write/execute.mutation@1
  normalize GraphQlResponse using NormalizeGraphQlResponseService
```

Notice two features tailored to Blocks:

- **`bind <tpf.graphql.GraphQlQueryRequest> = java ...`** binds the protocol type to its Java class
  and registers its short name (`GraphQlQueryRequest`) so the pipeline body reads cleanly while
  lowering back to `<tpf.graphql.GraphQlQueryRequest>`.
- **`using graphql.read/execute.query@1`** uses `/` to separate a dotted required capability name
  (`graphql.read`) from a dotted operation name (`execute.query`).

Its companion `META-INF/pipeline/blocks.json` simply points `resource` to the `.tpl` file:

```json
{
  "schemaVersion": 1,
  "namespace": "org.pipelineframework.graphql",
  "artifact": {
    "groupId": "org.pipelineframework.blocks",
    "artifactId": "graphql",
    "version": "${project.version}"
  },
  "definitions": [
    {
      "name": "graphql-query",
      "resource": "META-INF/pipeline/graphql.tpl",
      "requires": { "graphql.read": { "kind": "QUERY" } }
    },
    {
      "name": "graphql-mutation",
      "resource": "META-INF/pipeline/graphql.tpl",
      "requires": { "graphql.write": { "kind": "COMMAND" } }
    }
  ]
}
```

### Example 2: Representation Mapping Options & Step Java Override (`document-text-extraction.tpl`)

```tpl
java org.pipelineframework.blocks.document
  record DocumentFile
    sourceId: string
    fileName: string
    contentType: string
    content: payload_ref
    mapping file to MaterializedDocument (fields = [sourceId, fileName, contentType, content], maxBytes = 10485760)

  record ExtractionDiagnostics
    format: string
    selectedBy: string
    contentType: string
    inputBytes: int64
    extractedCharacters: int32
    notes: list<string>

  record ExtractedDocument
    sourceId: string
    text: string
    diagnostics: ExtractionDiagnostics

bind ExtractDocumentTextService = java org.pipelineframework.blocks.document.ExtractDocumentTextService

pipeline of ExtractedDocument: document-text-extraction
  extract DocumentFile using ExtractDocumentTextService (java = (input = MaterializedDocument, output = ExtractedDocument))
```

### Example 3: Sibling Block Calls and Callable Loops

Blocks may invoke sibling Blocks defined in another dependency jar directly (for example
`pipeline ChatState using chat-context`), declare LLM `callables` or `callableSlot`, dispatch
selected calls via `dynamic AgentCall using "<decision step name>"`, and recur via
`pipeline <State> using self` inside a `match` arm.

See [Publish a Block](../blocks/publish) for packaging and release requirements.
