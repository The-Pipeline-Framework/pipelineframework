# Author a Connector Boundary

Declare one named Connector with `connector`, then reference that binding from an operation-first
Query or Command step. Provider discovery and operation compatibility are checked during compilation;
provider credentials and endpoints remain deployment configuration.

```mermaid
sequenceDiagram
    participant Y as pipeline.yaml
    participant C as Compiler
    participant R as Connector runtime
    participant P as Provider
    Y->>C: binding + operation + typed step
    C->>C: validate provider and contract
    R->>P: execute configured operation
    P-->>R: external result
    R-->>Y: typed observation or outcome
```

```tpl
bind <tpf.graphql.GraphQlQueryRequest> = java org.pipelineframework.connector.graphql.GraphQlQueryRequest
bind <tpf.graphql.GraphQlResponse> = java org.pipelineframework.connector.graphql.GraphQlResponse

connector primary-graphql = graphql.smallrye@1 (
  connection = "primary-graphql",
  operations = (
    "customer.lookup" = (
      kind          = QUERY,
      operationName = CustomerLookup,
      resource      = "graphql/customer-lookup.graphql",
      sha256        = "<reviewed-document-digest>"
    )
  )
)

pipeline of GraphQlResponse: main
  query GraphQlQueryRequest using primary-graphql.execute.query@1 (
    capture = [operationKey, variablesJson]
  ) as "Find customer"
```

The binding selects a provider. The step selects a declared capability. Query capture records an
external observation for replay; a Command instead needs stable logical effect identity and a
duplicate policy. Neither belongs inside an authored business service.

Provider metadata normally publishes exact input and output types, which the compiler checks when
linking a Block. A Query provider that validates and projects application-authored canonical types
may explicitly publish `APPLICATION_PROJECTED` type mode with `Object` input and output. That is a
provider contract, not an authoring switch: the application still declares its step types, and the
provider must validate the projected result at execution. Existing providers default to `EXACT`.

Keep provider secrets out of `pipeline.tpl`. When authentication is host-managed, the binding uses
a deployment-owned connection reference and the host resolves an initialised client at invocation
time. See [experimental OAuth connections](/develop/oauth-connections/) for the provisional Quarkus path.

Detailed authoring pages cover [Command connectors](/develop/extension/command-connectors),
[GraphQL](/develop/extension/graphql-connector), [MCP imports](/develop/extension/mcp-connector-import),
[OpenAPI imports](/develop/connectors/openapi-import),
[LLM Query](/develop/extension/llm-query), and [embedding/vector operations](/develop/extension/embedding-and-vector-connectors).
