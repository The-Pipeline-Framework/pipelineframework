# Pure Inline Expressions and Parallel Fork-Join

Two capabilities built directly into `.tpl` eliminate boilerplate without sacrificing determinism,
replay safety, or compile-time type verification:

1. **Pure inline expressions** (ADR-0097) — project records, guard invariants, route into
   discriminated unions, and project `await` completions right inside `.tpl`.
2. **Structured `parallel` / `join`** (ADR-0098) — run two or more independent arms concurrently
   from one typed input and combine their outputs into one strongly typed join record.

```mermaid
flowchart LR
    IN["OrderRequest"] --> GUARD["guard (inline expression)"]
    GUARD --> PAR{"parallel fork"}
    PAR --> A1["arm pricing: query pricing-api.quote@1"]
    PAR --> A2["arm inventory: query stock-api.check@1"]
    PAR --> A3["arm loyalty: project inline"]
    A1 --> JOIN["join EnrichedOrder"]
    A2 --> JOIN
    A3 --> JOIN
    JOIN --> ROUTE["route -> OrderDecision"]
```

## 1. Pure Inline Expressions

Every inline expression is **statically type-checked** against your canonical types at compile time
and guaranteed **pure and deterministic**: no I/O, no system clock, no randomness, no loops, and
no ambient state. Optional/nullable dereferences are rejected unless explicitly narrowed with
`present(...)` or unwrapped with `??`, and raw decimal division `/` is rejected in favour of
explicit rounding `round(a / b, scale, HALF_UP)`.

### Inline Projections

Use a colon (`:`) after `<verb> <InputType>` to project directly into the next stage’s type:

```tpl
module com.acme.pricing
app "Order Pricing" via local on compute

record RawOrder
  id: uuid
  subtotal: decimal
  taxRate: decimal
  vip: bool

record PricedOrder
  id: uuid
  total: decimal
  tier: string

pipeline of PricedOrder: main
  price RawOrder: PricedOrder (
    id    = input.id,
    total = input.subtotal * (1.0 + input.taxRate),
    tier  = when (input.vip: "VIP", otherwise: "STANDARD")
  )
```

Inside a projection body, `input` refers to the step’s typed incoming record.

### Inline Guards

Validate domain invariants and reject invalid items straight to the Item Reject Sink with zero
Java/TS/Python/PHP service boilerplate:

```tpl
module com.acme.pricing
app "Guarded Pricing" via local on compute

record RawOrder
  id: uuid
  subtotal: decimal
  taxRate: decimal

record PricedOrder
  id: uuid
  total: decimal

pipeline of PricedOrder: main
  guard RawOrder (
    when   = input.subtotal > 0.0 && input.taxRate >= 0.0,
    code   = "INVALID_AMOUNT",
    reason = "Order subtotal must be positive and taxRate non-negative"
  )
  price RawOrder: PricedOrder (
    id    = input.id,
    total = input.subtotal * (1.0 + input.taxRate)
  )
```

A `guard` passes the input value through unchanged when `when` evaluates to `true`, and emits a
structured rejection with `code` and `reason` when `false`.

### Inline Union Routing (`route`)

Construct a discriminated union branch declaratively without writing a routing service:

```tpl
module com.acme.routing
app "Order Routing" via local on compute

record PricedOrder
  id: uuid
  total: decimal

record AutoApproved
  orderId: uuid
  total: decimal

record ReviewRequest
  orderId: uuid
  amount: decimal

record Decision
  orderId: uuid
  status: string

union OrderRoute
  autoApproved: AutoApproved
  needsReview: ReviewRequest

pipeline of Decision: main
  route PricedOrder to OrderRoute
    when input.total <= 500.0: autoApproved (orderId = input.id, total = input.total)
    otherwise: needsReview (orderId = input.id, amount = input.total)
  match OrderRoute
    autoApproved:
      confirm AutoApproved
    needsReview:
      review ReviewRequest
```

Each `when <boolExpr>: <variant> (...)` clause is checked in order, and `otherwise:` guarantees
exhaustiveness at compile time.

### Inline `await` Completion Projectors

Instead of authoring a separate Java projector class for `await`, project the resumed `answer` and
stored `pending` state inline:

```tpl
module com.acme.approvals
app "Order Approval" via rest on compute

record OrderDraft
  orderId: uuid

record PendingApproval
  orderId: uuid

record ApprovalAnswer
  approved: bool
  reviewer?: string

record FinalDecision
  orderId: uuid
  approved: bool
  reviewer: string

pipeline of FinalDecision: main
  request OrderDraft
    await PendingApproval (
      timeout     = 30m,
      correlation = interactionId,
      transport   = interaction-api,
      completion  = ApprovalAnswer using FinalDecision (
        orderId  = pending.orderId,
        approved = answer.approved,
        reviewer = answer.reviewer ?? "auto"
      )
    )
```

In an inline completion projector, `pending` is bound to the step’s immediate `PendingApproval`
record and `answer` is bound to the admitted `ApprovalAnswer` payload.

### Supported Pure Expression Operations

| Category | Syntax | Notes |
| --- | --- | --- |
| Field access | `input.customer.tier` | Checked against declared record fields; optional/nullable fields require `present(...)` or `??` |
| Null / absence coalescing | `input.nickname ?? "Guest"` | Unwraps optional/nullable fields safely |
| Presence narrowing | `present(input.customer)` | Narrows optional/nullable values inside `when (...)` or `&&` |
| Arithmetic | `+`, `-`, `*`, `round(a / b, 2, HALF_UP)` | Exact numeric semantics; raw `/` and float/decimal mixing are rejected |
| Comparisons | `==`, `!=`, `<`, `<=`, `>`, `>=` | Type-checked operands |
| Boolean logic | `&&`, `\|\|`, `!` | Short-circuit boolean evaluation |
| Conditionals | `when (cond: a, otherwise: b)` | Total conditional; all branches must agree in type |
| Record construction | `Target (field = expr, ...)` | All required fields verified at compile time |
| String helpers | `concat("order-", input.id)` | Pure deterministic built-ins |

## 2. Structured Parallel Fork-Join (`parallel` / `join`)

When multiple independent lookups or pure computations share one input, express concurrent
execution declaratively with `parallel` and `join` (assuming the referenced HTTP operations such
as `pricing-api.quote@1` and `stock-api.check@1` are imported and pinned per
[OpenAPI Connector Import](/develop/connectors/openapi-import)):

```tpl
module com.acme.enrichment
app "Order Enrichment" via rest on compute

connector pricing-api = http.client@1
connector stock-api = http.client@1

record OrderRequest
  sku: string
  qty: int64

record QuoteResult
  price: decimal

record StockResult
  available: bool

record LoyaltyTier
  points: int64

record EnrichedOrder
  pricing: QuoteResult
  inventory: StockResult
  loyalty: LoyaltyTier

record PricedOrder
  sku: string
  total: decimal

pipeline of PricedOrder: main
  parallel OrderRequest
    pricing: query using pricing-api.quote@1 (capture = [sku, qty])
    inventory: query using stock-api.check@1 (capture = [sku])
    loyalty: project: LoyaltyTier (points = input.qty * 10)
  join EnrichedOrder
  finalize EnrichedOrder
```

### How `parallel` / `join` Works

- **Explicit join record**: each arm name (`pricing`, `inventory`, `loyalty`) must match a field
  name and type on the target `join` record (`EnrichedOrder`). The compiler verifies every arm
  output type against the join record at build time.
- **Anonymous local join**: if the join result is consumed immediately by the next step in the
  same local segment (for example an inline projection) and never crosses a remote or durable
  boundary or escapes as a terminal pipeline output, you may declare arm outputs
  (`a of QuoteResult: ...`) and join into a compiler-synthesised local record. Otherwise declare
  an explicit canonical record in `pipeline.idl.json`.
- **Deterministic lineage & replay**: arms execute concurrently while recording deterministic
  branch-indexed lineage (`armIndex` / `armName`), so replays, traces, and the Replay Viewer
  reconstruct every parallel fork and join cleanly.

### Safety Guardrails

To keep concurrent execution deterministic and replay-safe, the compiler rejects the following
inside a `parallel` arm:

- `command` steps (external mutations must stay on the linear, causally ordered trunk);
- `dynamic` callable steps;
- `await` modifiers (deferred suspension belongs outside concurrent fork arms);
- `pipeline ... using self` recursion (and recursive child pipelines);
- Streaming cardinality (`*`).

> [!TIP]
> Need to run an external `command` or `await` after gathering evidence concurrently? Put the
> read-only `query` and pure computation steps inside `parallel` / `join`, then execute the
> `command` or `await` linearly right after the join.
