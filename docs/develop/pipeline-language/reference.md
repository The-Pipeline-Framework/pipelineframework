# Complete TPL Language Reference

This reference documents every construct in **The Pipeline Language (`.tpl`)**. TPL uses
spaces-only indentation (tabs are rejected with a source-span diagnostic), `//` line
comments, and lowers deterministically to TPF’s canonical v3 model.

```mermaid
flowchart TB
    HDR["Header: module, app, import"] --> DECL["Declarations: bind, connector, source, publish, payload, representation, plugin, use block"]
    DECL --> TYPES["Types: record, wrap, alias, union, mapping"]
    TYPES --> FLOW["Pipelines: pipeline of Output: name"]
    FLOW --> STAGES["Stages: step, query, command, dynamic, pipeline, match, parallel/join, inline expressions"]
```

## 1. File Discovery and Precedence

TPF discovers pipeline contracts in the following order within a module (checking module root,
`config/`, and `src/main/resources/`):

1. Explicit `-Apipeline.config=<path>` (Java compiler) or CLI path argument (`tpf generate`,
   `tpf dev`).
2. `pipeline.tpl`
3. `pipeline.yaml`

> [!WARNING]
> Do not place both `pipeline.tpl` and a YAML contract (`pipeline.yaml` or `pipeline.yml`)
> anywhere in the same module's discovery paths. Ambiguity fails compilation immediately so the
> source of truth is never guessed.

Both `pipeline.tpl` and `pipeline.yaml` share the exact same `pipeline.idl.json` compatibility
lockfile (`<basename>.idl.json`), so migrating from YAML to `.tpl` preserves every generated Proto
field tag and union variant tag.

## 2. Headers, Modularity, and Asset Includes

```tpl
module com.acme.billing
app "Invoice Billing" via rest on function

import ./types/billing-types.tpl
import ./flows/reconcile.tpl
```

- **`module <package>`** — base package for the application (lowers to `basePackage`). Omit in
  reusable Block fragments.
- **`app "<Name>" [via <grpc|rest|local>] [on <compute|function>]`** — application display name,
  transport mode, and platform mode.
- **`import ./relative/path.tpl`** — merges types, bindings, connectors, plugins, and helper
  pipelines from another `.tpl` file inside the project root. Cycles and root-escaping paths are
  rejected at compile time. Imported files must not redeclare `app` or `module`.
- **`include("./prompts/triage.md")`** — embeds an external UTF-8 text asset (such as an LLM prompt
  or schema snippet) directly as a string value inside any parameter map, with its SHA-256 recorded
  in the compilation source manifest.

## 3. Canonical Types and Mappings

### Records, Wrappers, Aliases, and Unions

```tpl
record Customer
  id: uuid
  email: string (pattern = "^[^@]+@[^@]+$")
  nickname?: string                 // OPTIONAL presence
  deletedAt: timestamp?             // NULLABLE value
  tags: list<string>[0..20]         // repeated with minItems / maxItems

wrap CurrencyCode = string (pattern = "^[A-Z]{3}$")

alias OrderId = uuid

union PaymentStatus
  approved: ApprovedPayment
  declined: DeclinedPayment
```

Built-in canonical scalar types match DSL v3: `string`, `bool`, `int32`, `int64`, `uint32`,
`uint64`, `float64`, `decimal`, `uuid`, `timestamp`, `date`, `duration`, `currency`, `path`,
`bytes`, `payload_ref`, plus protocol-contributed types written `<tpf.namespace.TypeName>`.

### External Representation Mappings

Attach `mapping` clauses inside a `record`, `wrap`, or `union` to declare persistence, file,
OpenCSV, or custom surface representations:

```tpl
java org.pipelineframework.blocks.document
  record DocumentFile
    sourceId: string
    fileName: string
    contentType: string
    content: payload_ref
    mapping file to MaterializedDocument (
      fields = [sourceId, fileName, contentType, content],
      maxBytes = 10485760
    )
```

With an explicit mapper:

```tpl
record PaymentRecord
  id: uuid
  amount: decimal
  mapping persistence to java org.acme.PaymentEntity via PaymentEntityMapper
```

### Representation Provider Configuration (`representation`)

Configure a representation provider globally across the module using a top-level `representation`
declaration (lowering to top-level `representations:`):

```tpl
representation persistence (dialect = postgresql)
```

## 4. Explicit Java Bindings (`bind ... = java ...` and `java <package>`)

TPL never uses `import java ...`. Every Java class boundary is written explicitly so the
distinction between canonical TPF concepts (left) and Java implementation classes (right) is
obvious at a glance:

```tpl
// Bind protocol types to Java classes (also registers short names for clean pipelines)
bind <tpf.graphql.GraphQlQueryRequest> = java org.pipelineframework.connector.graphql.GraphQlQueryRequest
bind <tpf.graphql.GraphQlResponse> = java org.pipelineframework.connector.graphql.GraphQlResponse

// Optional explicit alias when two protocol types share a simple name
bind <tpf.graphql.GraphQlResult> as GqlResult = java org.pipelineframework.connector.graphql.GraphQlResult

// Bind an external canonical type or Java service / mapper / ID generator
bind ChatState = java org.pipelineframework.blocks.chat.ChatState
bind CanonicalizeGraphQlQueryService = java org.pipelineframework.blocks.graphql.CanonicalizeGraphQlQueryService
```

To group several records or bindings that share a Java package, use a `java <package>` block:

```tpl
java org.acme.orders.domain
  record RawOrder
    orderId: uuid
  record PricedOrder
    orderId: uuid
    total: decimal

java org.acme.orders.mapper
  bind RawOrderMapper
  bind PricedOrderMapper
```

You can also bind inline on a step or mapper with `using java <FQCN>` or `via java <FQCN>`, or
override a single step’s Java input/output classes with `(java = (input = MaterializedDocument, output = ExtractedDocument))`.

Polyglot pipelines (TypeScript, Python, PHP) omit Java bindings completely—the compiler generates
idiomatic language stubs directly from the canonical types and step verbs.

## 5. Pipelines, Steps, and Streaming Cardinality (`*`)

### Pipeline Header

```tpl
pipeline of <OutputType>[*]: <name> [and <ingressPlugin> ...]
  [from <source | subscription ...>]
  <stages...>
  [to <publish | checkpoint ...>]
```

- When a pipeline is named `main` (or is the sole pipeline in an application with `app`/`module`),
  it becomes the root application pipeline.
- Additional named `pipeline of <Out>: <helper>` blocks become reusable child pipelines invoked via
  `pipeline <In> using <helper>`.
- `and <plugin>` on the `pipeline of ...` header attaches a `BEFORE_STEP` plugin to pipeline ingress
  (for example, persisting the accepted ingress record).

### Authored Steps

```tpl
<verb> <InputType>[*] [using <ServiceOrSymbol>] [via <Mapper>] [and <plugin> ...] [(params)] [as "Display Name"] [terminal]
```

- **Implicit output inference**: each step’s output type is the next stage’s input type (or the
  enclosing pipeline’s declared output type for the final stage).
- **Conventional Java service resolution**: when `using` is omitted in a Java-bound pipeline,
  `<verb> <InputType>` resolves automatically against explicit `bind` / `java <package>`
  declarations in deterministic order — covering both historical `Process<Verb><Type>Service`
  names, `*Step` names, and concise verb-first names without `Process` or `Service` (e.g.
  `ProcessValidateOrderService`, `NormalizeGraphQlResponseService`,
  `PrepareInvoiceAnalysisStep`, `CreateRecordUnapprovedPaymentOutput`,
  `ValidateCitationsService`, or `CreateRecord`).
- **Inferred mappers**: omit `via <Mapper>` whenever the compiler already generates or infers the
  canonical transport mapper (which is almost always); only pass `via <Mapper>` when overriding a
  mapper explicitly.
- **Step display name**: derived automatically from the resolved service class or `<Verb> <InputType>`
  so `as "..."` is only needed to disambiguate duplicate names or when a `dynamic` step references a
  decision step by name.

### Streaming Cardinality (`*`)

| Transition | Inferred cardinality |
| --- | --- |
| `RawOrder` → `PricedOrder` | `ONE_TO_ONE` |
| `CsvFile` → `Row*` | `ONE_TO_MANY` (fan-out) |
| `Row*` → `BatchSummary` | `MANY_TO_ONE` (reduction) |
| `Row*` → `EnrichedRow*` (default per-item) | `ONE_TO_ONE` applied per stream element |
| `Row* (streaming = true)` → `WindowedRow*` | `MANY_TO_MANY` (full-duplex streaming) |
| `Order (sideEffect = true)` | `SIDE_EFFECT` |

```tpl
pipeline of BatchSummary: main
  parse CsvFile
  window Row* (streaming = true)
  summarize WindowedRow*
```

## 6. Semantic Step Kinds

### Query (Captured External Observation)

```tpl
query PullRequestInput using github.observe.feature@1 (capture = [pulls])
```

For dotted capability names (common in reusable Blocks), separate capability and operation with `/`:

```tpl
query GraphQlQueryRequest using graphql.read/execute.query@1 (capture = [operationKey, variablesJson])
```

### Command (Durable External Effect)

```tpl
command DispatchRequest using actions.dispatch.verified@1 (
  id = ActionsCommandIdGenerator,
  duplicates = return_recorded,
  policy = (requiredExecutionPosture = AUTOMATED, minimumMachineConfirmation = PROVIDER_ACKNOWLEDGED)
)
```

Native (non-connector) commands omit the connector prefix:

```tpl
command CreateOrderRequest using create_order (id = OrderCommandIdGenerator, duplicates = reject)
```

### Dynamic Operation (LLM Callable Dispatch)

```tpl
query AgentTurn using llm.decide/decide@1 (callableSlot = tools, config = (...)) as "Decide next action"
dynamic AgentCall using "Decide next action"
```

### Child Pipeline & Bounded Self-Recursion

```tpl
pipeline ChatState using chat-context       // child pipeline or Block
pipeline AgentState using self              // bounded self-recursion
```

## 7. Union Branching (`match`)

Branch exhaustively over a declared `union` type:

```tpl
match PaymentStatus* to PaymentOutputBranch*
  approved of ApprovedPaymentOutput:
    process ApprovedPaymentStatus
  declined of DeclinedPaymentOutput:
    process DeclinedPaymentStatus
```

Inside a `match` arm:
- **`bypass`** passes the variant payload straight through to the stage following `match`.
- **`terminal`** (on its own as `variant: terminal`, or on the last step of an arm) terminates the
  enclosing pipeline early with the variant (or arm output) when its type matches the pipeline’s
  declared output.
- **`to <TargetUnion>`** explicitly declares the output union when arms return heterogeneous types
  that converge into a single downstream union.
- **Staged convergence**: when a non-final `match` has arms producing distinct live types (for
  example via `bypass` on a multi-entry union), downstream stages can consume subsets of those live
  types in order until the flow converges to the pipeline’s declared output.

## 8. Durable Await Modifier (`await`)

Indent `await` directly beneath the step whose completion is deferred:

```tpl
command ActionsDispatchRequest using actions.dispatch.verified@1 (id = ActionsCommandId, duplicates = return_recorded)
  await ActionsAcknowledgement (
    timeout     = 30m,
    correlation = signedResumeToken,
    callback    = completed (endpoint = ActionsCallbackEndpointResolver, auth = ActionsCallbackAuthenticator),
    completion  = WorkflowRunObservation via ActionsCompletionProjector
  )
```

Supported `await` parameters:
- Immediate type right after `await` (e.g. `await ActionsAcknowledgement`), lowering to `operationOutput`.
- `timeout` — ISO-8601 or terse duration literal (`30s`, `5m`, `2h`, `1d`).
- `correlation` — `interactionId`, `signedResumeToken`, or custom field name.
- `idempotency` — list of canonical field names (`[csvId, recipient, amount]`).
- `transport` — `interaction-api`, `kafka (request = (...), response = (...), group = "...")`, etc.
- `callback` — `completed (endpoint = ..., auth = ...)`.
- `completion` — `<PayloadType> via <ProjectorClass>` or inline pure expression `<PayloadType> using <PureExpr>` (see [Pure Inline Expressions](./expressions-and-parallel)).

## 9. Object & Checkpoint Boundaries (`from` / `to`)

Declare boundary providers at the top level and attach them to the root pipeline:

```tpl
source csv-files = object.filesystem (
  root    = "./input",
  include = ["*.csv"],
  poll    = (enabled = true, interval = 10s, batchSize = 50),
  payload = (mode = reference)
)

publish csv-output = object.filesystem (
  root        = "./output",
  keyTemplate = "{groupKey}.out",
  contentType = "text/csv"
)

pipeline of PaymentOutput*: main
  from csv-files via CsvPaymentFileObjectMapper
  process CsvPaymentsInputFile
  to csv-output via CsvPaymentOutputPublishMapper
```

Cross-pipeline checkpoint handoff and subscription boundaries use `to checkpoint` and
`from subscription` on each pipeline’s root contract:

```tpl
module com.acme.orders.ingest
app "Order Ingest" via rest on compute

record RawOrder
  orderId: uuid

record OrderAccepted
  orderId: uuid

pipeline of OrderAccepted: main
  validate RawOrder
  to checkpoint "orders.accepted" (idempotencyKeyFields = ["orderId"])
```

```tpl
module com.acme.orders.fulfil
app "Order Fulfilment" via rest on compute

record OrderAccepted
  orderId: uuid

record FulfilledOrder
  orderId: uuid

pipeline of FulfilledOrder: main
  from subscription "orders.accepted"
  fulfil OrderAccepted
```

### Owned HTTP Payload Boundaries (`payload`)

Declare generated HTTP upload and download boundaries for Connector-owned `payload_ref` fields
(lowering to top-level `httpPayloads:`):

```tpl
payload invoice-upload = upload invoices (
  canonicalType      = InvoiceInput,
  referenceField     = payload_ref,
  contentTypes       = ["application/pdf"],
  maxBytes           = 10485760,
  authorizationScope = "invoice.write"
)

payload receipt-download = download receipts (
  field        = ReceiptOutput.payload_ref,
  contentTypes = ["application/pdf"],
  scope        = "receipt.read"
)
```

`field = Type.referenceField` is shorthand for `canonicalType` + `referenceField`, and `scope` is
shorthand for `authorizationScope`. See [Handling File Operations](/develop/handling-file-operations)
for runtime behaviour on COMPUTE and FUNCTION.

## 10. Plugins (`plugin` and `and`)

Declare cross-cutting plugins once and attach them where needed with `and <plugin>`:

```tpl
plugin persist = org.pipelineframework.plugin.persistence.PersistenceService
plugin cache   = org.pipelineframework.plugin.cache.CacheService

pipeline of PricedOrder: main and persist
  validate RawOrder and cache and persist
  price ValidatedOrder and persist
```

Optional plugin parameters `position` (`BEFORE_STEP` / `AFTER_STEP`), `scope` (`STEPS` / `GLOBAL`),
`order`, and `enabled` promote to top-level aspect metadata; a plugin declaring `targetTypes = [...]`
without step attachments defaults to `scope: GLOBAL`.

`and <plugin>` on a step attaches an `AFTER_STEP` aspect; `and <plugin>` on the `pipeline of ...`
header attaches a `BEFORE_STEP` aspect on pipeline ingress. Legacy `before`/`after` step modifiers
are rejected in `.tpl`.
