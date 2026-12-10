# Await Runtime Setup

The `await:` modifier gives an ordinary authored operation durable deferred completion inside `QUEUE_ASYNC` execution. TPF persists the operation's immediate result, dispatches through the configured adapter, and admits a correlated final completion back into the owning execution. Scalar and recovery paths suspend as `WAITING_EXTERNAL`; brokered itemized streams can also flow through a live await session while the transition is active.

## Single-process LOCAL execution

`LOCAL` selects generated in-process pipeline contracts; it does not select a different await model. In-process queue-async execution may retain a live session only when the await adapter supports one. `interaction-api` and webhook awaits suspend through the normal await interaction and continuation path, while Kafka and SQS itemized streams may use a live completion window with durable fallback. SQS is an await adapter for provider requests and completions, not a transition-worker transport. An eligible portable transition worker invoked over REST or gRPC keeps that live session and terminal stream in the worker; every other portable shape retains coordinator-owned durable handoff. `FUNCTION` selects a platform mode; `REST`, `GRPC`, and `LOCAL` are the only `pipeline.transport` values.

The memory execution, await, and event-dispatch providers support this behavior for a single running process. They preserve the typed interaction, completion, and continuation lifecycle while the process is alive, but lose all orchestration state on process exit. They are suitable for local development and attended single-process applications; they do not provide restart recovery, multi-replica coordination, or high availability. Those require a complete durable coordination-store suite, not an application registry adapter.

For modeling guidance, start with [Await Boundaries](/architecture/await-boundaries). For production operation, see [Await Boundary Operations](/operate/await-boundaries). Internally, await is backed by durable await units; for implementation diagrams and the state model, see [Await Unit Runtime](/evolve/await-unit-runtime/).

## Durable completion storage

With the Dynamo execution and Await providers, provision the table selected by
`pipeline.orchestrator.dynamo.await-completion-lifecycle-table` before admitting
completions. Its default name is `tpf_await_completion_lifecycle`, with string
`pk` and `sk` partition/sort keys and no secondary index. It retains immutable
completion admissions and exact parent-release acknowledgements alongside bounded
outstanding-work projections. The interaction lookup table has a different key
schema and cannot substitute for it. Completion and parent release require
transaction permissions across their existing semantic tables and this table.

Before upgrading an existing Dynamo-backed deployment to this completion lifecycle,
create `tpf_await_completion_lifecycle` (or the configured name) with the schema above,
wait until the table is active, and grant the runtime role transaction access. Complete
these steps before rolling out hosts that admit Await completions or acknowledge parent
release. Runtime code does not create the table; an existing interaction lookup table
cannot replace it. For AWS Durable hosting, include its exact ARN in
`SemanticDynamoResourceArns` as described in [AWS Durable Coordination](/deploy/orchestrator-runtime/aws-durable).

Recovery also requires the interaction table's `await-interaction-by-execution`
index (`query_execution_key` / `query_execution_sort`, both strings) and
`await-interaction-continuation-work` index (`query_continuation_key` string /
`query_continuation_due_epoch_ms` number), both with `ALL` projection.
Provision these for ordinary queue-async hosts as well as AWS Durable hosts.

## Scalar completion in function hosts

When an external job takes longer than the current invocation should remain active,
the function hands the pending scalar Await to durable storage and returns. An
admitted completion later schedules work to resume the same execution.

```mermaid
sequenceDiagram
    participant Work as Work function
    participant State as Durable execution and Await state
    participant Provider as External provider
    Work->>Provider: Dispatch operation
    Work->>State: Commit WAITING_EXTERNAL and acknowledgement
    Note over Work: Invocation returns
    Provider->>State: Admit correlated completion through callback
    State-->>Work: Deliver resume work in a new invocation
```

Use matching runtime and native entry adapters, and verify that the first
invocation returns before supplying completion. A successful package or a test
whose completion arrives early does not establish this lifecycle. The stores and
work delivery need durable production bindings; memory providers can exercise the
same-process lifecycle but cannot prove recovery after a restart. Brokered itemised
streams may retain a live window as described above; do not assume every Await
shape has the scalar Command's invocation lifetime.

For step grouping, physical functions and the cost of I/O within an invocation, see
[grouping work around deferred completion](/deploy/runtime-layouts/using-runtime-mapping#group-work-around-deferred-completion).

## Version 3 completion representation

Version 3 generated completion modifiers keep business code on canonical domain types while their adapter
boundary can use protobuf. At completion, TPF validates the transport value first and invokes the
generated domain/protobuf adapter before it resumes the canonical pipeline. This preserves a
concrete union arm across a durable handoff instead of asking JSON conversion to instantiate an
abstract domain union.

This is generated wiring, not a transport-mode exception: LOCAL, REST, and GRPC pipeline
contracts all use the same canonical/transport distinction when deferred completion has a representation
boundary. The generated descriptor pins that boundary; runtime does not reconstruct it from
`pipeline.yaml`.

For request-aware completion, the completion representation and the operation's final output can
be different canonical types. The generated `AwaitCompletionDescriptor.outputFromTransport`
conversion (for example, `fromProto`) runs before
`AwaitCompletionProjector` receives the restored canonical request, canonical completion and
completion metadata. The projector is a pure transformation into the canonical final output;
it must not receive the wire representation or perform provider I/O.

```mermaid
flowchart TD
    Wire[Validated wire completion] --> Convert[Generated fromTransport conversion]
    Convert --> Completion[Canonical completion]
    Request[Restored canonical request] --> Projector[Pure completion projector]
    Completion --> Projector
    Projector --> Final[Validated canonical final output]
    Final --> Store[Persist admitted final value]
    Store --> Resume[Resume or replay stored value without reprojection]
```

Conversion, projection and final-type validation precede durable completion admission. Rejected
conversion or projection does not record a completed interaction or resume the pipeline. New
interaction records retain the canonical final value, so restart and replay restore it without
running the conversion or projector again. The existing legacy transport-value restoration path
remains available for older records; it is not permission to reproject a stored canonical final value.
Non-request-aware completion continues to use its generated transport-to-output conversion without
a request-aware projector.

## Supported Runtime Shapes

| Authored operation cardinality | Immediate operation results | Deferred completion |
| --- | --- | --- |
| `ONE_TO_ONE` | one result | one interaction for that result |
| `ONE_TO_MANY` / `EXPANSION` | zero or more emitted results | one interaction per emitted result |
| `MANY_TO_ONE` / `REDUCTION` | one reduced result | one interaction for that result |
| `MANY_TO_MANY` | zero or more emitted results | one interaction per emitted result |

There is no aggregate Await cardinality. Model a provider-visible batch as an explicit
bounded canonical collection and use ordinary expansion or reduction around it.

`csv-payments` uses an authored paged `ONE_TO_MANY` operation that emits `PaymentRecord`
results. Each record receives one unary completion interaction; the framework does
not materialize the page or source into an aggregate Await request. `EXPANSION` remains
the historical compatibility alias for the same emitted-result shape.

## Proposed independently packaged workers

The candidate uses a queue-async Coordinator with serialized payload materialization and registered remote workers. Package each worker with its compiled types, projector and generated boundary metadata. Keep application classes in the worker package and give the worker scoped access to the Coordinator lifecycle endpoint. The Coordinator holds the stores and the resume-token signing authority.

```mermaid
flowchart LR
    C["Coordinator: claim, admit, commit, resume"] --> S["Durable state"]
    C --> A["Typed worker for the pinned Release"]
    A --> E["External participant"]
    E --> C
```

Use matching compiler, contracts and runtime versions. The existing connector-specific HTTP callback ingress still requires its typed local assembly. For activation, capability checks and retained bindings, see [runtime layouts](/deploy/runtime-layouts/) and [ADR-0089](/decisions/0089-typed-worker-operations-preserve-coordinator-authority).

## Exact interaction reads and trusted human completion

[Runtime PR130](https://github.com/The-Pipeline-Framework/pipelineframework-runtime/pull/130)
adds a host boundary for reading one interaction under its exact execution,
contract and Release checkpoint. The trusted caller must authorise the actor
and scope before invoking `READ_AWAIT_INTERACTION` or exposing its result;
exact execution, contract and Release checkpoint checks are separate
requirements and do not establish read authorisation. The view carries the
canonical pending request, completion input type, deadline and transport
classification. For example, a restaurant approval screen can display the
retained order and submit the corresponding decision without scanning a
tenant's pending work. The retained Release supplies the request type; a newer
application loaded in the process cannot change it. Missing retained type
authority fails closed.

The `COMPLETE_HUMAN_AWAIT` Action accepts only an authoritatively classified
`interaction-api`, non-Command interaction. Its trusted caller must establish
scope and actor authority before invoking it. This does not grant assignee or
group permissions merely because those fields exist. It neither issues nor
recovers a callback token; signed Command/provider callbacks retain their
original token requirement and existing completion route.

`READ_AWAIT_INTERACTION` and `COMPLETE_HUMAN_AWAIT` require a matching published
and qualified host/runtime version. Older Action enums reject them. This
boundary adds no new interaction registry, transport or execution semantics;
see [ADR-0089](/decisions/0089-typed-worker-operations-preserve-coordinator-authority).

## Itemized Queue-Async Mechanics

When a decorated operation emits a stream, TPF creates one owning await unit and one interaction per operation result. For a paged source, the unit belongs to the current page transition. The unit gives that boundary one durable identity, while each item keeps its own correlation id, request payload, response payload, and page-relative item index.

For brokered completion transports such as Kafka, the normal path is a live await session:

1. the source stream dispatches item interactions up to the configured live in-flight window,
2. each provider completion is recorded against its interaction before it is emitted,
3. the live session emits completed items to the resumed segment only as downstream requests them,
4. the source parser receives more demand as accepted completions free capacity.

This is still durable completion, not a plain in-memory request/reply stream. If the worker crashes, the live session is cancelled, or a completion arrives with no live session, the queue-async coordinator falls back to durable item continuation:

1. the source stream must finish dispatching the unit and persist `dispatchComplete`,
2. the parent execution must be durably parked as `WAITING_EXTERNAL` for the same await unit,
3. the item completion must be recorded against the expected interaction,
4. only then can the queue-async coordinator dispatch that item's continuation.

This handles crash recovery, fast providers, and broker redelivery safely. A completion that cannot be accepted by a live session is recorded, then released through durable continuation only when the parent execution is actually waiting on that unit. Duplicate completions resolve through the same interaction record instead of re-running the continuation.

The live path does not write `dispatchComplete` or update item aggregate state merely to deliver a completed item. Those are fallback-only facts, rebuilt from durable interaction rows when a live owner has been lost. Durable Await inside a LOCAL `ONE_TO_ONE` invocation chain retains the child execution position and caller return positions, including self-calls. Every definition in that chain must be unary. Nested suspension across streaming or remote invocation boundaries is rejected at compilation. The live itemised-stream behaviour described here applies to the existing non-nested streaming path. See [resuming nested Await](/operate/await-boundaries#resuming-nested-await).

For `csv-payments`, `Process Csv Payments Input` emits `PaymentRecord` rows incrementally from one bounded page and dispatches each trusted result through its deferred-completion overlay. The approved or unapproved status branch runs as completions are accepted by the live session or durable fallback, and `Finalize Payment Output` joins and normalises the terminal branches before Object Publish stages `PaymentOutput` page parts. A page-part manifest and fenced page commit precede the next page; final object composition happens after source exhaustion.

```mermaid
sequenceDiagram
    participant Input as "Input stream"
    participant Await as "AwaitCompletionSupport"
    participant Interaction as "Await interaction store"
    participant Unit as "Await unit / fallback state"
    participant Kafka as "Kafka/provider"
    participant Queue as "QueueAsyncCoordinator"
    participant Live as "Live await session"
    participant Status as "Item continuation"
    participant Exec as "Execution store"
    participant Page as "Page state"

    Input->>Await: item 0
    Await->>Interaction: create durable interaction pageIndex=0, itemIndex=0
    Await-->>Kafka: dispatch request 0
    Kafka-->>Queue: completion item 0
    Queue->>Interaction: complete durable interaction 0
    Queue->>Live: signal item 0
    Live-->>Status: emit when downstream requests

    alt no live session
      Queue->>Exec: require parent WAITING_EXTERNAL(awaitUnitId)
      Queue->>Unit: require dispatchComplete for fallback release
      Queue->>Status: dispatch durable item continuation
      Note over Exec,Page: WAITING_EXTERNAL retains validated page completion when the source publisher has finished
      Status-->>Page: terminal suffix completes current page
      Page->>Exec: advance page or finalise exhausted source
    end
```

The page result becomes usable only after the source publisher completes normally and releases its resources. Cancellation or failure cannot advance its checkpoint. This page lifecycle is shown end to end in [Queue-Async And Background Execution](/deploy/orchestrator-runtime/queue-async#execution-lifecycle).

The built-in `interaction-api` adapter is for human/UI inboxes and mock-provider style flows where another client queries pending interactions and later calls the generated completion API. The built-in `webhook` adapter dispatches an HTTP request to an external system and includes a signed resume token in the envelope. The built-in `kafka` adapter publishes a request envelope to Kafka and admits completion envelopes from a configured response channel. The built-in `sqs` adapter does the same request/completion pattern with SQS standard queues.

For runnable examples, use [`pipelineframework-examples/restaurant-approval`](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/restaurant-approval) for human/UI await and [`csv-kafka-payments`](https://github.com/The-Pipeline-Framework/csv-kafka-payments) for brokered unary await over a stream.

## Runtime Guardrails

Await has the same side-effect rule as the rest of `QUEUE_ASYNC`: orchestrator state transitions are guarded, but external dispatch and external side effects are at-least-once. Use stable business idempotency keys at the external boundary.

Deferred completion applies once to each result emitted by the authored operation. It does not define aggregate Await cardinalities. Model whole-batch requests or completions as explicit bounded canonical collection types and use ordinary expansion or reduction steps around them.

The runtime also enforces aggregate materialization guardrails:

| Config key | Default | Applies to |
| --- | --- | --- |

Set either value to `0` only when the application has its own upstream size control and storage budget. Prefer stable business limits at the API/file/broker boundary rather than relying on these guards as the first line of defense.

### Durable admission budget

Durable provider admission is enabled by default for endpoint-capable `ONE_TO_ONE` awaits in `QUEUE_ASYNC`. Use Dynamo for a multi-replica deployment (requires `org.pipelineframework:pipelineframework-runtime-aws`; see [Optional runtime modules](/deploy/dependency-management#optional-runtime-modules)):

```properties
pipeline.await-admission.store=dynamo
pipeline.orchestrator.dynamo.await-admission-table=tpf_await_admission
# Configure pipeline.orchestrator.dynamo.region and endpoint-override for the deployment.
# This existing value is the pending-interaction budget.
pipeline.max-concurrency=250
```

TPF derives one shared budget scope from the logical pipeline, decorated operation, and request endpoint. It acquires a conditional Dynamo slot before creating the interaction and holds it until durable completion handoff or a terminal transition. Use the in-memory store only for local development and tests; it cannot coordinate replicas.

Replay records `await_admission_acquired`, `await_admission_reused`, `await_admission_reconciled`, and `await_admission_released` before the normal provider-completion lifecycle. This separates admission pressure from an await unit that is already waiting for an external completion.

Transport choice changes operational responsibility. `interaction-api` requires an API consumer to query and complete pending work. `webhook` requires stable resume-token signing and callback reachability. `kafka` requires broker channel configuration, consumer health, and response-envelope monitoring. `sqs` requires request/response queue configuration, poller health, visibility-timeout sizing, and queue DLQ policy. The operational checklist is covered in [Await Boundary Operations](/operate/await-boundaries).

That matters for plugin-style side effects after an await boundary. A resumed queue-async execution can replay the remainder of the pipeline after a downstream retry, so once-only side-effect checkpointing is a separate concern from await durability itself.

## Webhook Example

```tpl
java com.example
  bind FraudCheckRequest
  bind FraudCheckDecision
  bind CreateFraudCheckRequestService

pipeline of FraudCheckDecision: main
  create FraudCheckRequest using CreateFraudCheckRequestService as "Fraud Check"
    await FraudCheckRequest (
      timeout     = 10m,
      idempotency = [orderId],
      correlation = signedResumeToken,
      transport   = webhook (
        request  = (url = "https://partner.example/fraud-check"),
        callback = (baseUrl = "https://orchestrator.example")
      )
    )
```

Webhook dispatch sends an envelope containing the interaction id, correlation id, resume token, deadline, request payload, tenant id, step id, output type, and callback metadata when configured. Completion is submitted through the generated REST/gRPC completion APIs; TPF validates the token before accepting the response snapshot.

## Kafka Example

```tpl
java com.example
  bind FraudCheckRequest
  bind FraudCheckDecision
  bind CreateFraudCheckRequestService

pipeline of FraudCheckDecision: main
  create FraudCheckRequest using CreateFraudCheckRequestService as "Brokered Fraud Check"
    await FraudCheckRequest (
      timeout     = 10m,
      idempotency = [orderId],
      correlation = signedResumeToken,
      transport   = kafka (
        request  = (topic = "fraud-check.requests", key = correlationId), // optional: interactionId or correlationId
        response = (topic = "fraud-check.decisions"),
        group    = "fraud-check-orchestrator", // optional; channel config remains authoritative
        headers  = ("x-source" = "tpf")
      )
    )
```

Kafka dispatch sends a framework-owned JSON envelope containing tenant id, execution id, interaction id, correlation id, step id, deadline, input/output types, resume token, request payload, and dispatch metadata. The response envelope is consumed by TPF and completed directly through `AwaitCoordinator`, not by looping back through REST. Use the generated REST/gRPC completion APIs for human/UI or webhook clients that are not broker consumers.

```tpl
java org.pipelineframework.csv.common.domain
  bind PaymentRecord
  bind PaymentStatus

bind RequestPaymentProviderService = java org.pipelineframework.csv.orchestrator.service.RequestPaymentProviderService

pipeline of PaymentStatus: main
  request PaymentRecord using RequestPaymentProviderService as "Process Csv Payments Input"
    await PaymentRecord (
      timeout     = 5m,
      idempotency = [csvId, recipient, amount, currency],
      correlation = signedResumeToken,
      transport   = kafka (
        request  = (topic = "csv-payments.payment.requests", key = correlationId),
        response = (topic = "csv-payments.payment.results")
      )
    )
```

Add `org.pipelineframework:pipelineframework-runtime-kafka` (managed by `pipelineframework-bom`) and `io.quarkus:quarkus-messaging-kafka` to the application that hosts the orchestrator, enable the default Kafka bridge with `tpf.await.kafka.reactive-messaging.enabled=true`, then configure the SmallRye channels:

```properties
tpf.await.kafka.reactive-messaging.enabled=true
mp.messaging.outgoing.tpf-await-kafka-requests.connector=smallrye-kafka
mp.messaging.outgoing.tpf-await-kafka-requests.value.serializer=org.apache.kafka.common.serialization.StringSerializer
mp.messaging.incoming.tpf-await-kafka-responses.connector=smallrye-kafka
mp.messaging.incoming.tpf-await-kafka-responses.topic=csv-payments.payment.results
mp.messaging.incoming.tpf-await-kafka-responses.value.deserializer=org.apache.kafka.common.serialization.StringDeserializer
```

## SQS Example

```tpl
java com.example
  bind FraudCheckRequest
  bind FraudCheckDecision
  bind CreateFraudCheckRequestService

pipeline of FraudCheckDecision: main
  create FraudCheckRequest using CreateFraudCheckRequestService as "Brokered Fraud Check"
    await FraudCheckRequest (
      timeout     = 10m,
      idempotency = [orderId],
      correlation = signedResumeToken,
      transport   = sqs (
        request  = (queueUrl = "https://sqs.us-east-1.amazonaws.com/123456789012/fraud-check-requests"),
        response = (queueUrl = "https://sqs.us-east-1.amazonaws.com/123456789012/fraud-check-decisions")
      )
    )
```

SQS dispatch sends a framework-owned JSON envelope with the same interaction identity and resume token fields as Kafka. The coordinator-side SQS completion poller consumes the response queue and admits completions through the await coordinator. SQS await requires `org.pipelineframework:pipelineframework-runtime-aws` on the hosting service (see [Optional runtime modules](/deploy/dependency-management#optional-runtime-modules)). SQS await v1 supports standard queues, not FIFO queue URLs. This is separate from SQS work dispatch, SQS DLQ publication, and the SQS transition-worker request/reply protocol.

```properties
tpf.await.sqs.poller.enabled=true
tpf.await.sqs.response-queue-url=https://sqs.us-east-1.amazonaws.com/123456789012/fraud-check-decisions
pipeline.orchestrator.sqs.region=us-east-1
```

When a separately configured completion host owns admission, select its response
binding explicitly instead of naming a coordinator-side response queue:

```tpl
java com.example
  bind FraudCheckRequest
  bind FraudCheckDecision
  bind CreateFraudCheckRequestService

pipeline of FraudCheckDecision: main
  create FraudCheckRequest using CreateFraudCheckRequestService as "Brokered Fraud Check"
    await FraudCheckRequest (
      timeout     = 10m,
      idempotency = [orderId],
      correlation = signedResumeToken,
      transport   = sqs (
        request  = (queueUrl = "https://sqs.us-east-1.amazonaws.com/123456789012/fraud-check-requests"),
        response = (mode = HOST_MANAGED)
      )
    )
```

Keep `tpf.await.sqs.poller.enabled=false` for this binding. `HOST_MANAGED` rejects
an authored response `queueUrl`, an enabled local response poller, and unknown
mode values. The request still requires a standard queue. Existing configurations
without `response.mode` continue to require `response.queueUrl` and retain their
coordinator-side poller behavior.

The provider sends the existing signed completion envelope to the actual
completion destination supplied by the host. For AWS Durable, deployment binds
that provider to the native `AwaitCompletionQueueUrl`; the application does not
need to compile that generated queue URL into its descriptor. This selection
does not create a completion receiver or change resume-token, admission, retry,
timeout, or recovery checks. Dispatch metadata records
`responseMode=HOST_MANAGED` and omits `responseQueueUrl`; the adapter never claims
a coordinator-side live await window for this binding.

`pipeline.orchestrator.resume-token-secret` must be stable for the lifetime of outstanding webhook, Kafka, and SQS interactions. If `pipeline.orchestrator.resume-token-secret` is missing, signed dispatch and token validation fail with a clear error rather than allowing insecure or unsigned resumptions.
