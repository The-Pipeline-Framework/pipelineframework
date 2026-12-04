# Annotations

The Pipeline Framework uses `@PipelineStep` to mark internal execution services that are referenced from `pipeline.tpl` (or canonical v3 `pipeline.yaml`).

## `@PipelineStep`

`@PipelineStep` is the discovery marker for internal service steps. It does not define the step contract by itself.
`pipeline.tpl` (or `pipeline.yaml`) owns pipeline topology, step sequence, cardinality, and types; the annotation supplies Java-local discovery
and execution hints such as ordering and thread safety. Current internal-step contract metadata belongs in `pipeline.tpl`.
The annotation is part of `pipelineframework-api`; the current production discovery host is the JSR-269 deployment processor.

For internal services, the pipeline contract is the canonical source of truth for:

- service binding (`using`)
- cardinality (inferred from `*` stream transitions)
- input and output types
- `inboundMapper` (`via` or `inboundMapper`)
- `outboundMapper`

### Current Usage

```tpl
bind PaymentRecord = java com.app.domain.PaymentRecord
bind PaymentStatus = java com.app.domain.PaymentStatus
bind ProcessPaymentService = java com.app.payment.ProcessPaymentService
bind PaymentRecordMapper = java com.app.payment.PaymentRecordMapper
bind PaymentStatusMapper = java com.app.payment.PaymentStatusMapper

pipeline of PaymentStatus: main
  process PaymentRecord using ProcessPaymentService (
    inboundMapper  = PaymentRecordMapper,
    outboundMapper = PaymentStatusMapper
  ) as "process-payment"
```

```java
@PipelineStep(
    ordering = OrderingRequirement.RELAXED,
    threadSafety = ThreadSafety.SAFE
)
@ApplicationScoped
public class ProcessPaymentService implements ReactiveService<PaymentRecord, PaymentStatus> {
    @Override
    public Uni<PaymentStatus> process(PaymentRecord input) {
        // Implementation
    }
}
```

### Keep on the Annotation

Use `@PipelineStep` for Java-local execution concerns:

- `cacheKeyGenerator`
- `ordering`
- `threadSafety`
- `sideEffect`
- `delegate` (for operator steps only)

`cacheKeyGenerator` defaults to `Void.class`, which means no override is selected.

### Compatibility-Only Members

The following `@PipelineStep` members remain supported for legacy internal services, but are deprecated for current authoring:

- `inputType`
- `outputType`
- `inboundMapper`
- `outboundMapper`
- `stepType`
- `backendType`

New internal services should not author those members.

### Operator-Specific YAML Fields (Legacy)

For operator/delegated steps, the following fields were previously supported on the `@PipelineStep` annotation but are now configured exclusively in YAML:

- `operator` (use a `class::method` reference, e.g., `operator: com.example.OperatorClass::method`)
- `operatorMapper`
- `externalMapper`

These operator-specific fields must use fully-qualified class::method references in YAML and are resolved/validated at build time. They are not part of the current `@PipelineStep` authoring surface for internal services.

## Usage

1. Define the internal step contract in `pipeline.tpl` (or `pipeline.yaml`).
2. Annotate the implementation class with `@PipelineStep`.
3. Implement the matching reactive service interface:
   - `ReactiveService<I, O>`
   - `ReactiveStreamingService<I, O>`
   - `ReactiveStreamingClientService<I, O>`
   - `ReactiveBidirectionalStreamingService<I, O>`
   - or the matching blocking interface when the step is intentionally synchronous:
     - `BlockingService<I, O>`
     - `BlockingStreamingService<I, O>`
     - `BlockingIteratorService<I, O>`
     - `BlockingStreamingClientService<I, O>`
     - `BlockingBidirectionalStreamingService<I, O>`
4. Keep declared cardinality aligned with the implemented interface, reactive or blocking.

Parallelism is configured at the pipeline level (`pipeline.parallelism` and `pipeline.max-concurrency`).
The `ordering` and `threadSafety` values on `@PipelineStep` are propagated to the generated client step,
which the runtime uses to decide parallelism under `AUTO`.

Blocking services are offloaded by default onto worker threads so the framework does not execute them on event-loop threads.
Virtual-thread offload is configured in YAML-owned execution metadata, not on `@PipelineStep`.
For Quarkus, YAML-declared internal blocking services that implement the existing blocking service interfaces can set `runOnVirtualThreads: true`; generated bridges pass `true` to `BlockingExecutionSupport`, and generated REST/gRPC entrypoints receive `@RunOnVirtualThread`.
For Spring, YAML-only `REST` or `LOCAL` + `COMPUTE` unary blocking internal steps can set the same flag; the generated Spring step calls `RuntimeAdapters.executeBlocking(..., true)`.

Transport selection (gRPC vs REST) is configured in `pipeline.tpl` (`via grpc` / `via rest`), not on the annotation.

## Blocking vs Reactive

Use the blocking path when the business code is naturally synchronous and the team is not going to maintain Mutiny-based implementations.

- The framework still generates reactive transport adapters.
- Internal blocking services are wrapped in a generated reactive bridge.
- `BlockingStreamingService`, `BlockingStreamingClientService`, and `BlockingBidirectionalStreamingService` use materialized `List` semantics.
- `BlockingIteratorService` keeps `ONE_TO_MANY` incremental without forcing Mutiny into user method signatures.

Decision guide:

| Need | Contract |
| --- | --- |
| Bounded batch, blocking SDKs, or simple synchronous code | Materializing blocking interfaces |
| Incremental blocking streaming from an iterator/reader/cursor API | `BlockingIteratorService` |
| End-to-end backpressure, async I/O, or highest streaming throughput | Reactive interfaces |
