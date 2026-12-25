# Connector Catalogue

Current connectors separate portable operation contracts from provider adapters where that
distinction is useful.

```mermaid
flowchart TB
    A[Application step] --> P[Portable Connector contract]
    P --> I[Provider adapter]
    I --> E[External system]
    A --> D[Direct boundary connector]
    D --> E
```

| Capability | Modules | Start here |
| --- | --- | --- |
| Object ingest | `object-ingest` | [Object ingest and publish](/architecture/object-ingest) |
| Hibernate/JPA Query | `query-jpa`, `query-hibernate-reactive`, `query-hibernate-common` | [JPA Query Connector](/architecture/jpa-query-connector/) |
| MongoDB Query (`mongodb.query@1`) | `query-mongodb-connector` | [MongoDB Query Connector](/develop/connectors/mongodb-query) |
| DynamoDB Query (`dynamodb.query@1`) | `query-dynamodb-connector` | [DynamoDB Query Connector](/develop/connectors/dynamodb-query) |
| `http.client`: pinned HTTP Query, Command, and Command completion callbacks | `http-contract`, `http-connector`, `representation-provider-http` | [Pinned HTTP Connector capabilities](/develop/extension/pinned-http-connector) |
| OpenAPI capability import | `connector-openapi-maven-plugin`, `openapi-representation-mapper`; executes through the pinned HTTP modules | [Import OpenAPI operations](/develop/connectors/openapi-import) |
| `asyncapi.client`: pinned AsyncAPI 3.0 messaging Commands and opt-in transports | `asyncapi-contract`, `asyncapi-connector`, `asyncapi-transport-http`, `asyncapi-transport-aws`, `representation-provider-asyncapi`, `connector-asyncapi-maven-plugin` | [Import AsyncAPI 3.0 operations](/develop/connectors/asyncapi-import) |
| GraphQL Query and Command | `graphql-connector`, `graphql-smallrye-connector` | [GraphQL Connector](/develop/extension/graphql-connector) |
| MCP Query and Command | `mcp`; internal pin model in `mcp-contract` | [Import MCP tools](/develop/extension/mcp-connector-import) |
| One-turn LLM Query | `llm-query`, `llm-query-langchain4j` | [LLM Query](/develop/extension/llm-query) |
| Conversation scope, history and context assembly values | `conversation-context-connector` | [Conversation context for an LLM Query](/develop/connectors/conversation-context) |
| Embeddings | `embedding-query`, `embedding-query-langchain4j` | [Embedding and vector connectors](/develop/extension/embedding-and-vector-connectors) |
| Vector storage | `vector-store`, `vector-store-pgvector` | [Embedding and vector connectors](/develop/extension/embedding-and-vector-connectors) |
| Gmail read Query | `gmail-query` | [Host-authenticated Connectors](/develop/oauth-connections/reference) |
| Stripe billing, checkout, invoicing, metering and webhooks | `stripe-connector` | [Stripe Connector](/develop/connectors/stripe) |

The complete module source is in the
[`pipelineframework-connectors`](https://github.com/The-Pipeline-Framework/pipelineframework-connectors) repository.
`query-hibernate-common` and `mcp-contract` are shared implementation/contract modules rather than
application-selected providers.

The pinned HTTP Connector turns immutable, release-generated HTTP operation descriptions into
ordinary Query and Command capabilities. The host supplies the HTTP client, base URI and resolved
authorisation material—including any OAuth tokens—through its connection boundary; the Connector
does not own credentials or the OAuth lifecycle. For a selected Command completion callback,
the host also owns the public base URI and raw-request authentication policy; TPF's Quarkus
ingress validates the pinned contract and admits completion through ordinary Await.

The OpenAPI importer is the release-time front door for generic SaaS REST integration. It discovers
from a vendored contract, imports only author-selected operations with explicit Query or Command
classification, and emits the standard provider manifest and immutable HTTP pins. Import is not
callable exposure, and runtime never contains or refetches the OpenAPI document.

Choose the portable contract first when several providers can satisfy the same application
operation. Choose a direct connector only when the external boundary itself defines the portable
semantics. Do not infer production support merely from a module name: follow its specialist page and
matching example, then verify the version your application pins.
