# Use a Block

Add the Block as a normal dependency. Its definitions become compile-time candidates for ordinary
`pipeline <Input> using <block>` steps; an unqualified name works only when it is unique.

```mermaid
flowchart LR
    D[Maven dependency] --> B[Imported Block]
    B --> S[pipeline: definition]
    S --> G[Application graph]
    M[blockBindings] --> B
```

```xml
<dependency>
  <groupId>org.pipelineframework.blocks</groupId>
  <artifactId>document-text-extraction</artifactId>
  <version>${tpf.version}</version>
</dependency>
```

```tpl
use block org.pipelineframework.document/document-text-extraction

pipeline of ExtractedDocument: main
  pipeline DocumentFile using document-text-extraction as "Extract document text"
```

A Block may require named Query or Command capabilities. The Block chooses the required operation;
the application maps that requirement to one of its connector bindings and retains Command authority:

```tpl
bind GraphQlEffectKeyCommandIdGenerator = java org.pipelineframework.blocks.graphql.GraphQlEffectKeyCommandIdGenerator

use block org.pipelineframework.graphql/graphql-mutation
  bind graphql.write to primary-graphql (
    id         = GraphQlEffectKeyCommandIdGenerator,
    duplicates = return_recorded,
    policy     = (requiredExecutionPosture = AUTOMATED)
  )
```

Missing, unknown, mismatched, or extra requirement mappings fail compilation. Generated contract
metadata records package and linked fingerprints plus sanitised requirement resolution; it does not
record raw connector configuration or credentials. See the
[GraphQL Block proof](https://github.com/The-Pipeline-Framework/pipelineframework-examples/blob/main/graphql-block-proof/README.md)
for a complete Query-and-Command consumer.
