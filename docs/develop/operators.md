# Developing with Operators

TPF supports two operator execution models:

- local Java operators resolved at build time with `operator = "fully.qualified.Class::method"`
- remote v3 operators declared with `execution = (mode = REMOTE, ...)`

## Minimal Example

```tpl
pipeline of PaymentOut: main
  enrich PaymentIn (operator = "com.acme.payment.PaymentOperators::enrich")
    as "Enrich Payment"
```

```java
package com.acme.payment;

public class PaymentOperators {
    public PaymentOut enrich(PaymentIn in) {
        return new PaymentOut(in.id(), "ENRICHED");
    }
}
```

For a wholly linear pipeline in `.tpl`, each step declares its input type and its output type is inferred from the next stage (or the enclosing `pipeline of <OutputType>:` header), while Java operator signatures continue to supply and validate the runtime Java types:

```tpl
record PaymentRequest
  orderId: uuid

record EnrichedPayment
  orderId: uuid

record PaymentOutcome
  orderId: uuid

pipeline of PaymentOutcome: main
  enrich PaymentRequest (operator = "com.acme.payment.PaymentOperators::enrich")
    as "Enrich Payment"
  complete EnrichedPayment (operator = "com.acme.payment.PaymentOperators::complete")
    as "Complete Payment"
```

An explicit step input is an assertion and must equal the inherited logical contract. Branch-aware templates keep
explicit logical `input` declarations because their reachable predecessor contract may contain several types.

## Remote Operator Example

Use the remote form when the executable code is outside the current Java build, but the step contract is still owned by `pipeline.tpl` (or canonical v3 `pipeline.yaml`).

```tpl
record ChargeRequest
  orderId: uuid

record ChargeResult
  paymentId: uuid

pipeline of ChargeResult: main
  charge ChargeRequest (
    execution = (
      mode       = REMOTE,
      operatorId = "charge-card",
      protocol   = PROTOBUF_HTTP_V1,
      timeoutMs  = 3000,
      target     = (
        urlConfigKey = "tpf.remote-operators.charge-card.url"
      )
    )
  ) as "Charge Card"
```

At runtime, the generated adapter:
- serializes the step input message as protobuf,
- issues an HTTP `POST` with `Content-Type: application/x-protobuf`,
- propagates canonical `x-tpf-*` metadata headers,
- decodes either the output protobuf message or a `google.rpc.Status` failure envelope.

Proto generation emits an external step-host contract pack beside the generated `.proto` files:

- `external-step-hosts.json` for tooling and conformance fixtures.
- `EXTERNAL-STEP-HOSTS.md` for implementers.
- `pipeline-types.proto` and each remote step service proto for language-specific codegen.

Remote operators are still immediate request/response steps. The remote implementation may use async I/O internally, but the pipeline execution remains on the same invocation lease and expects the reply inline. If an operation starts now and its final answer arrives later through a broker, webhook, or human task, attach `await:` to that semantic operation instead.

## Operator vs Await

Use this rule to pick the step model:

| External shape | Use |
| --- | --- |
| Inline HTTP/gRPC call returning now | Operator / remote execution |
| Broker request/reply with later correlated message | Operation with `await:` |
| Webhook callback later | Operation with `await:` |
| UI/human approval | Authored service with `await:` |

Anti-pattern: if the remote system acknowledges the request now and produces the real business result later, do not model that as an immediate remote operator. Operators are for immediate replies; `await:` decorates an operation whose final result is deferred.

## Method Contract Checklist

- Format: `fully.qualified.Class::method`.
- Method must be public and non-abstract.
- At most one input parameter.
- No ambiguous overload resolution.
- Reactive returns should be explicit (`Uni<T>` / `Multi<T>` with generic type).

## Library Packaging Requirements

- Operator class is shipped in a module/JAR available at build/runtime.
- The library is visible in Jandex indexing.
- Instance operators are CDI-manageable.

## Mapper and Transport Notes

When application domain types differ from operator I/O types, mapper coverage is required for delegated/operator adapter paths.

- REST flow can work with direct JSON/domain mapping paths.
- gRPC flow requires descriptor + mapper-compatible bindings.
- Mapper fallback policies are configuration-driven; implicit conversion is not enabled by default.

- Remote v3 operators use the compiler-owned logical step contract directly.
- The generated adapter uses the canonical generated Java and protobuf types for that contract.
- It does not resolve a Java operator implementation.
- It does not use the FUNCTION remote adapter’s `BytesValue` + JSON contract.

## Remote Operator Constraints

- New remote operators use `version: 3` logical input and output contracts. Version 2 remains a temporary compatibility input until the v2 DSL removal.
- Only `ONE_TO_ONE` is supported currently.
- Remote operators are immediate request/response only; they do not persist durable waiting state or resume later from a correlated completion.
- The generated adapter sends its HTTP `POST` to the fully configured target URL. If you use `execution.target.url`, include the full path to call. If you use `execution.target.urlConfigKey`, the configured value must also be the full target URL, including any path segment.
- The value of `execution.target.urlConfigKey` is resolved at application startup; if it is missing or blank, the application will fail to start.
- `execution.timeoutMs`, when set, caps the outbound HTTP call. The runtime also applies the propagated deadline if one is present, using the smaller of the two budgets.
- Retries and duplicate dispatch are possible. This can happen due to automatic retries, transport-layer or network duplicates, and manual replays. For example, an automatic retry after a timeout can race with the original in-flight request. Remote operators are expected to be idempotent and to honour `x-tpf-idempotency-key` across those cases.

## Example: AI Pipeline Chain

```tpl
pipeline of CompletionResponse: main
  chunk Document (operator = "com.example.ai.sdk.service.DocumentChunkingUnaryService::process")
    as "Chunk Document"
  embed DocumentChunk (operator = "com.example.ai.sdk.service.ChunkEmbeddingService::process")
    as "Embed Chunk"
  store EmbeddedChunk (operator = "com.example.ai.sdk.service.VectorStoreService::process")
    as "Store Vector"
  search StoredVector (operator = "com.example.ai.sdk.service.SimilaritySearchUnaryService::process")
    as "Search Similar"
  build ScoredChunks (operator = "com.example.ai.sdk.service.ScoredChunkPromptService::process")
    as "Build Prompt"
  complete PromptRequest (operator = "com.example.ai.sdk.service.LLMCompletionService::process")
    as "LLM Complete"
```

## Troubleshooting

- `class not found`: verify module dependency, package name, and that the operator uses `operator: fully.qualified.Class::method` rather than a shortened class name.
- `method not found/ambiguous`: verify signature, overloads, and the `fully.qualified.Class::method` double-colon syntax.
- `unsupported return shape`: verify unary constraints for current invoker scope.
- `gRPC mapper/proto error`: verify mapper binding and descriptor generation.
- `remote target missing at startup`: verify the property named by `execution.target.urlConfigKey` resolves to a non-blank URL.
- `remote operator deadline exceeded before dispatch`: verify step timeout, upstream deadline budget, and clock skew between caller and remote service.
- `remote operator returned non-retryable status`: inspect the `google.rpc.Status` envelope and validate request contract correctness before retrying.
- Build/CI failures: for failure signatures and triage flow, use [Operator Build Troubleshooting](/develop/operators-build-troubleshooting).

## Related

- [Operators](/architecture/operators)
- [External Library Delegation](/develop/external-library-delegation)
- [Mappers and DTOs](/develop/mappers-and-dtos)
- [Extending TPF with Operator Libraries](/develop/extension/operator-libraries)
