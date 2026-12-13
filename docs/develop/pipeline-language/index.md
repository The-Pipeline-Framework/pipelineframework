# The Pipeline Language (TPL)

**The Pipeline Language (`.tpl`)** is TPF’s austere, indentation-based authoring language for
declaring strongly typed application flows. Instead of writing verbose YAML trees with repeated
input/output types, explicit cardinalities, and framework boilerplate, you write a concise sequence
of **verb + noun** steps. The TPL frontend compiles `.tpl` directly into TPF’s canonical v3 model,
so **Quarkus Java**, **Spring Boot**, **TypeScript**, **Python**, and **PHP** all share one
compile-time contract, one `pipeline.idl.json` lockfile, and identical runtime guarantees.

```mermaid
flowchart LR
    TPL["pipeline.tpl + imported .tpl modules"] --> PARSE["TPL Parser & Module Resolver"]
    PARSE --> CHECK["Type, Flow & Expression Checker"]
    CHECK --> V3["Canonical v3 Pipeline Model"]
    V3 --> COMP["TPF Compiler / tpf CLI"]
    COMP --> GEN["Generated Adapters, Stubs & Metadata"]
    COMP --> IDL["pipeline.idl.json Compatibility Lock"]
```

## Why TPL

- **A sequence reads like a sequence.** Each step is `<verb> <InputType>`. A step’s output type is
  inferred automatically from the next stage (or from the pipeline header’s `pipeline of <OutputType>`),
  so data types flow cleanly without arrow noise or nested YAML keys.
- **Cardinality disappears behind `*`.** Appending `*` to a type marks a stream: going from
  `CsvFile` to `Row*` deduces `ONE_TO_MANY`; consuming `Row*` into `Summary` deduces `MANY_TO_ONE`;
  adding `(streaming = true)` on `Row*` deduces `MANY_TO_MANY`.
- **Parentheses are only for parameters.** Step options, connector settings, and `await`
  configuration live inside `(key = value, ...)`, keeping data flow and configuration visually
  distinct.
- **Pure glue stays inline; Java stays explicit.** Small projections, guards, and routing
  decisions can be authored inline as deterministic pure expressions—eliminating boilerplate
  micro-services. When a step or type binds to a Java class, `= java <FQCN>` places the Java
  boundary unmistakably on the right.
- **One contract across every language.** Polyglot applications omit Java bindings altogether and
  run identically across TypeScript, Python, PHP, Spring Boot, and Quarkus Java.

## A First Pipeline in `.tpl`

```tpl
module com.acme.orders
app "Order Pricing" via rest on compute

record RawOrder
  orderId: uuid
  customerId: string
  subtotal: decimal

record ValidatedOrder
  orderId: uuid
  customerId: string
  subtotal: decimal

record PricedOrder
  orderId: uuid
  total: decimal

pipeline of PricedOrder: main
  validate RawOrder
  price ValidatedOrder
  publish PricedOrder
```

Place this file at `pipeline.tpl` (or `src/main/resources/pipeline.tpl`). At build time, TPF
checks every type transition, infers `ONE_TO_ONE` cardinality on each step, and generates the
transport and runtime shell. TypeScript, Python, and PHP use class-free handlers.

When a step has a Java-bound input or output, put its conventional Java service in the declared
module package. For example, `parse ByodS3Invocation` resolves to
`ProcessParseByodS3InvocationService`. Use `bind` when you need to override a type or service
binding, such as a service that lives in a different package.

If a service name depended on the older casing after a digit, rename the class to match the
corrected convention or retain the existing name with an explicit `using java <FQCN>`.

## Real-World Shape: Durable Await and Union Branching

```tpl
module org.pipelineframework.restaurantapproval
app "Restaurant Approval" via rest on compute

bind ProcessValidateOrderRequestService = java org.pipelineframework.restaurantapproval.validate_order_request.service.ProcessValidateOrderRequestService
bind ProcessCreatePendingApprovalService = java org.pipelineframework.restaurantapproval.create_pending_approval.service.ProcessCreatePendingApprovalService
bind ProcessFinalizeRestaurantDecisionService = java org.pipelineframework.restaurantapproval.finalize_restaurant_decision.service.ProcessFinalizeRestaurantDecisionService

java org.pipelineframework.restaurantapproval.common.domain
  record PlaceRestaurantOrderRequest
    requestId: uuid
    customerName: string
    totalAmount: decimal

  record ValidatedRestaurantOrderRequest
    requestId: uuid
    validatedAt: timestamp

  record PendingRestaurantApproval
    orderId: uuid
    createdAt: timestamp

  record RestaurantOrderAccepted
    orderId: uuid
    note: string

  record RestaurantOrderDeclined
    orderId: uuid
    declineReason: string

  record TerminalOrderState
    orderId: uuid
    outcome: string

  union RestaurantDecision
    accepted: RestaurantOrderAccepted
    declined: RestaurantOrderDeclined

pipeline of TerminalOrderState: main
  validate PlaceRestaurantOrderRequest using ProcessValidateOrderRequestService
  create ValidatedRestaurantOrderRequest using ProcessCreatePendingApprovalService
    await PendingRestaurantApproval (
      timeout     = 30m,
      correlation = interactionId,
      transport   = interaction-api
    )
  finalize RestaurantDecision using ProcessFinalizeRestaurantDecisionService
```

Here `create ValidatedRestaurantOrderRequest` suspends durably on an `interaction-api` Await
boundary (`PendingRestaurantApproval`) and resumes when an external `RestaurantDecision` arrives,
all declared in 40 readable lines with zero framework classes in your domain logic.

## Explore the TPL Guide

| Guide | What it covers |
| --- | --- |
| [Complete Language Reference](./reference) | Full grammar for headers, types, Java bindings, steps, `*` streams, `match`, `query`, `command`, `await`, `from`/`to` boundaries, plugins, and modular imports |
| [Pure Inline Expressions & Parallel Fork-Join](./expressions-and-parallel) | Zero-boilerplate inline projections, `route`, `guard`, inline `await` projectors, and structured `parallel` / `join` |
| [Blocks and Connectors in TPL](./blocks-and-connectors) | Declaring Connectors, consuming packaged Blocks with `use block`, and authoring reusable Blocks in `.tpl` |
| [Migrating from `pipeline.yaml`](./migrating-from-yaml) | Side-by-side DSL v3 ↔ TPL cheatsheet and zero-downtime migration checklist |

> [!NOTE]
> `pipeline.yaml` (DSL v3) remains fully supported as TPF’s canonical interchange format and
> compatibility surface. See the [Pipeline Template Guide](../pipeline-template/) if you maintain
> existing YAML templates or inspect lowered canonical v3 output.
