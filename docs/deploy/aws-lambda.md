# AWS Lambda Platform (Development)

This page is the canonical TPF guide for `FUNCTION` platform builds that target AWS Lambda. For the broader multi-cloud function story, pair it with the [Multi-Cloud Function Providers Guide](/deploy/function-providers).

## What TPF Supports Today

- Java runtime: **`java25` (recommended default)** and `java21` (supported minimum) per [ADR-0106](/decisions/0106-java-21-minimum-java-25-lts-recommended). On `java25` Lambda runtimes, set `JAVA_TOOL_OPTIONS=--add-opens=java.base/java.lang=ALL-UNNAMED` (configured automatically by TPF's AWS Durable CloudFormation templates when `WorkerRuntime`/`LambdaRuntime` is `java25`).
- Platform mode: `FUNCTION` (default platform remains `COMPUTE`)
- Transport mode: `REST` (required in Function mode)
- Step shapes: unary and streaming shapes are supported in FUNCTION mode through generated adapter/bridge wiring

`FUNCTION` does not currently support `gRPC` transport. If you select `FUNCTION`, the generated runtime must use `REST`.

## Durability Scope

`FUNCTION` is worker placement and packaging; it is not itself a coordination host. AWS deployments may combine `FUNCTION` workers with the supported AWS Durable `QUEUE_ASYNC` host.

| Path | Current support |
| --- | --- |
| `COMPUTE` + `QUEUE_ASYNC` | TPF-owned execution records, leases, await units, retry/DLQ, re-drive, release pinning, and worker lifecycle. |
| `FUNCTION` | Generated Lambda handlers and adapters for supported REST-backed pipeline or step invocations. With AWS Durable coordination, TPF semantic state remains in its stores while Lambda owns mechanical liveness. |

Use Lambda mode for stateless or caller-retried function invocations. Use the durable coordinator path when the application requires TPF-owned recovery, await resume, DLQ/re-drive, or checkpoint handoff.

Supported FUNCTION step shapes today:

| Step shape | Status in FUNCTION mode | Notes |
|------------|-------------------------|-------|
| `UNARY_UNARY` | Supported | Canonical handler path in bridge-backed FUNCTION mode. |
| `UNARY_STREAMING` | Supported | Adapter/bridge generated (`invokeOneToMany`). |
| `STREAMING_UNARY` | Supported | Adapter/bridge generated (`invokeManyToOne`). |
| `STREAMING_STREAMING` | Supported | Adapter/bridge generated (`invokeManyToMany`). |

Set platform mode during build:

```bash
./mvnw -f <app-parent>/pom.xml \
  -Dtpf.build.platform=FUNCTION \
  -Dtpf.build.transport=REST \
  -Dtpf.build.lambda.scope=compile \
  -Dquarkus.profile=lambda \
  clean verify
```

TPF uses build switches for this mode. It does not require a dedicated Maven profile.

## Other Function Targets

AWS Lambda is the most complete provider-specific development guide in the current docs, but it is not the only `FUNCTION` target in the repo.

Current repo-supported function targets are:

1. AWS Lambda
2. Azure Functions
3. Google Cloud Run functions

Use these guides for the broader function-platform story:

- [Multi-Cloud Function Providers Guide](/deploy/function-providers)
- [Azure Functions Platform](/deploy/azure-functions)
- [Google Cloud Run Functions Platform](/deploy/google-cloud-run-functions)
- [Search Azure Verification Lane](/deploy/search-azure-functions)

Current scope notes:

1. The Google function path is best described today as Cloud Run functions; the current repo implementation still uses the Quarkus Google Cloud Functions extension.
2. Azure Durable Functions are not a separate TPF platform mode and do not change TPF runtime semantics.
3. Queue-backed HA and checkpoint handoff remain `QUEUE_ASYNC` semantics. On AWS, they may be hosted natively or by Lambda Durable Functions with SQS workers.

For supported packaging, storage, IAM and recovery requirements, see [AWS Durable Coordination](/deploy/orchestrator-runtime/aws-durable). The native coordinator remains the portable reference and fallback.

::: warning Checkpoint Handoff Is Not Available In FUNCTION Mode
Checkpoint publication and subscription are not available in `FUNCTION` mode.

If your application depends on reliable cross-pipeline handoff, use `COMPUTE` + `QUEUE_ASYNC` orchestrators instead.
This is a platform-selection constraint for multi-pipeline applications requiring reliable checkpoint handoff, such as multi-pipeline checkout topologies.
:::

## Required and Optional Quarkus Extensions

Required for FUNCTION runtime wiring and generated handlers:

- `io.quarkus:quarkus-amazon-lambda`

Optional API Gateway REST bridge (v1 events):

- `io.quarkus:quarkus-amazon-lambda-rest`
- `io.quarkus:quarkus-amazon-lambda-rest-event-server` (test/dev mock server for REST gateway events)

The ordinary generated function handlers use the native Lambda path. Generated
owned-payload control routes use the HTTP bridge in a separate deployment.

## Owned-payload HTTP control plane

An application using `httpPayloads` on FUNCTION needs a separate Quarkus HTTP
control-plane deployment with `io.quarkus:quarkus-amazon-lambda-http`, fronted by an
API Gateway HTTP API. Keep it separate from modules using TPF's native generated
Lambda handlers so the HTTP bridge has one Lambda handler. Configure the API Gateway
authoriser and `quarkus.lambda-http.enable-security=true`; the generated resources
also require an authenticated principal and an application `PayloadBoundaryAuthorizer`.

The control calls carry JSON only. Lambda's synchronous request payload limit is
[6 MB](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html), and
API Gateway HTTP API has a [10 MB payload limit](https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-quotas.html).
Large upload bytes travel directly to S3 through short-lived multipart part URLs.
Downloads use an authorised short-lived S3 GET capability because the HTTP bridge
does not provide a proven bounded Lambda response-streaming path.

The S3 target and source must share a configured
`TPF_OBJECT_REFERENCE_HMAC_KEY` (Base64, at least 32 bytes) across all instances.
The Lambda role needs `s3:PutObject` for multipart creation, part upload, and
completion, plus `s3:ListMultipartUploadParts`, `s3:AbortMultipartUpload`,
`s3:GetObject`, and `s3:DeleteObject` on the configured object prefix. Grant
`s3:ListBucket` limited to that prefix so a missing reservation marker returns 404.
Configure
an S3 lifecycle rule to abort incomplete multipart uploads and expire
`.tpf-delegated/` reservation markers after one day; reservation tokens expire after
15 minutes. The client needs bucket CORS permission for PUT and GET from its origin.
Use a new idempotency key after abort or expiry.

The generated API and request sequence are in
[Handling File Operations](/develop/handling-file-operations#generated-owned-payload-boundaries).
After deployment, run
[`tools/smoke-owned-payload-lambda.py`](https://github.com/The-Pipeline-Framework/pipelineframework/blob/main/tools/smoke-owned-payload-lambda.py)
against an authenticated API Gateway HTTP API with a file larger than 6 MiB. Supply
an ordinary Pipeline admission URL and JSON template containing
`{{PAYLOAD_REFERENCE}}`, plus the response path of its result reference, to cover
upload, typed admission, and authorised result download in one run.

## Generated Lambda Handlers

In FUNCTION mode, TPF generates native Lambda handlers for REST bindings across supported cardinalities:

- Step handlers implement `RequestHandler<I, O>`
- Orchestrator handler implements `RequestHandler<I, O>`
- Handlers delegate to generated TPF resources, preserving pipeline behavior

When multiple handlers exist in one module, choose one explicitly:

```properties
quarkus.lambda.handler=PipelineRunFunctionHandler
```

TPF-generated handlers are annotated with `@Named("<HandlerClassName>")`.

For a standalone Java `pipeline.tpl` application using `via rest on function`, the compiler
defaults to monolith placement and generates `PipelineRunFunctionHandler`. Use the default
annotation-processor output so Maven compiles the handler and the local step adapters in the
same javac invocation. The `pipeline.orchestrator.generate` option and role-specific source
roots remain available for explicit role builds. See [runtime mapping](./runtime-layouts/using-runtime-mapping.md)
for inline layout and external placement overrides.

Define request and response types in TPL and use the generated handler as the application's Lambda
entry point. A closed union uses a `discriminator` and one matching typed payload property.
A required `map<string, string>` field is a JSON object with string values. An omitted `note?: string`
decodes as absent. For example, the `partner` variant of `BrokerRequest` can accept:

```json
{"discriminator":"partner","partner":{"attributes":{"tenant":"north"}}}
```

For `@QuarkusTest` on Quarkus 4.0.1, the HTTP listener and the Lambda mock event server can both
claim port 8081. Give the mock server an ephemeral port with
`%test.quarkus.lambda.mock-event-server.test-port=0`. When the test invokes
`AmazonLambdaRecorder.handle` directly, disable the mock server with
`%test.quarkus.lambda.mock-event-server.enabled=false`.
See the [Quarkus AWS Lambda guide](https://quarkus.io/version/main/guides/aws-lambda/).

## Function Transport Contracts (Preview)

TPF now defines function-transport runtime contracts for native Lambda/event-driven wiring:

- `org.pipelineframework.transport.function.FunctionSourceAdapter`
- `org.pipelineframework.transport.function.FunctionInvokeAdapter`
- `org.pipelineframework.transport.function.FunctionSinkAdapter`
- `org.pipelineframework.transport.function.TraceEnvelope`

These abstractions separate:

1. Event ingress → reactive stream (`SourceAdapter`)
2. Orchestrator-to-step invocation across function boundaries (`InvokeAdapter`)
3. Reactive output → egress target (`SinkAdapter`)

`TraceEnvelope` carries lineage, payload model/version, and idempotency metadata without forcing
application DTOs to become envelope types.

### Invocation Contract Baseline (Milestone C Slice 1)

`FunctionTransportContext` now defines explicit invocation contract metadata for cross-runtime paths:

- `tpf.function.invocation.mode=LOCAL|REMOTE` (defaults to `LOCAL`)
- `tpf.function.target.runtime=<runtime-name>` (optional)
- `tpf.function.target.module=<module-name>` (optional)
- `tpf.function.target.handler=<handler-name>` (optional)

Current baseline behavior:

- intra-runtime generated handler paths execute with `LOCAL` invocation semantics
- runtime mapping still controls placement/topology; invocation metadata provides a stable contract for future/optional remote adapters
- when `REMOTE` is set, `InvocationModeRoutingFunctionInvokeAdapter` delegates to the remote adapter; if no concrete adapter is configured, `UnsupportedRemoteFunctionInvokeAdapter` throws `UnsupportedOperationException` with `Function invocation mode is REMOTE but no remote invoke adapter is configured`, so invocation fails immediately instead of falling back to `LOCAL`

### Protobuf-over-HTTP (Unary v1) in FUNCTION Remote Paths

For remote function invocation, you can opt into unary Protobuf-over-HTTP.
This protocol variant requires remote mode and keeps REST as the underlying transport:

```properties
pipeline.transport=REST
tpf.function.invocation.mode=REMOTE
tpf.transport.protocol=PROTOBUF_HTTP_V1
```

`PROTOBUF_HTTP_V1` only takes effect when `tpf.function.invocation.mode=REMOTE`.
It configures payload/error encoding (`application/x-protobuf` + `google.rpc.Status`) while REST remains the wire transport.

Choose `PROTOBUF_HTTP_V1` when you need smaller binary payloads, existing protobuf schema reuse, or tighter runtime serialisation costs.
Trade-offs are reduced ad-hoc readability and stricter schema/tooling compatibility requirements compared with JSON.

When enabled:
- request/response media type is `application/x-protobuf`
- failure envelope is `google.rpc.Status`
- canonical dispatch metadata is propagated via headers:
  - `x-tpf-correlation-id`
  - `x-tpf-execution-id`
  - `x-tpf-idempotency-key`
  - `x-tpf-retry-attempt`
  - `x-tpf-deadline-epoch-ms`
  - `x-tpf-dispatch-ts-epoch-ms`
  - `x-tpf-parent-item-id` (optional)

Behavior rules:
- correlation id is immutable after ingress
- deadline is absolute epoch milliseconds
- JSON remote behavior remains default unless this protocol is explicitly enabled

Successful response contract:
- success payload must follow the current adapter decoder contract: protobuf `google.protobuf.BytesValue` whose `value` bytes contain UTF-8 JSON for the envelope payload.
- malformed/missing canonical headers should be rejected with deterministic `4xx` responses and failure envelopes; non-conforming protobuf payloads should also fail deterministically (`4xx` for validation/contract errors, `5xx` for unexpected server failures).
- validate and sanitize incoming header values (including numeric fields), and keep TLS plus gateway/signature validation in place to reduce header injection/tampering risk.

## ID Ownership and Idempotency Boundaries

TPF distinguishes between business IDs and transport IDs:

- Business IDs (for example CSV row IDs, domain entity IDs) are application-owned.
- Transport IDs (`traceId`, `itemId`, transport `idempotencyKey`) are framework-owned and opaque to business logic.

TPF does not impose business semantics on transport IDs. Authoritative dedupe/rejection remains in application and data layers (for example domain rules, warehouse checks, JPA/SQL primary keys and unique constraints).

## Function Transport Idempotency Policy

Function transport adapters support policy-driven idempotency derivation through `FunctionTransportContext` attributes:

- `tpf.idempotency.policy=CONTEXT_STABLE|EXPLICIT` (legacy `RANDOM` accepted as alias)
- `tpf.idempotency.key=<caller-stable-key>`

Behavior:

- `CONTEXT_STABLE` (default): adapter-generated deterministic transport keys from stable context/envelope identifiers (non-authoritative dedupe behavior).
  These keys provide transport-level correlation and can reduce duplicate processing attempts, but they do not guarantee business/data uniqueness and do not replace explicit business idempotency rules.
- `EXPLICIT`: uses caller-provided key where supported; this is the recommended mode when the application already has stable business identifiers.
  If the key is missing (or an adapter/runtime path does not support explicit override), adapters log a warning and fall back to `CONTEXT_STABLE` derivation.
- `RANDOM`: legacy compatibility alias mapped to `CONTEXT_STABLE`.

`EXPLICIT` is an opt-in transport assist, not a replacement for business/data-level uniqueness enforcement.

## Shape-To-Bridge Mapping And Failure Semantics

FUNCTION generation supports unary and streaming step cardinalities through bridge/adapters.

| Pipeline shape | Function bridge mapping | Failure semantics |
|----------------|-------------------------------|-------------------|
| `UNARY_UNARY` | Generated Lambda handler delegates to generated REST resource for step/orchestrator. | Step/resource failure becomes handler failure for that invocation.<br>Retry/timeout behaviour is controlled by Lambda invoke source and TPF retry configuration inside the runtime. |
| `UNARY_STREAMING` | Generated handler delegates through `FunctionTransportBridge.invokeOneToMany`. | Adapter/bridge path returns bounded list-sink output and fails on `maxItems` overflow unless `DROP` was explicitly selected. |
| `STREAMING_UNARY` | Generated handler delegates through `FunctionTransportBridge.invokeManyToOne`. | Adapter/bridge path reduces stream input to unary output with bounded collection policy. |
| `STREAMING_STREAMING` | Generated handler delegates through `FunctionTransportBridge.invokeManyToMany`. | Adapter/bridge path processes streaming input/output with bounded ingress/sink behavior. |

Failure semantics summary:

- Validation failures in FUNCTION mode are now primarily transport-mode related (`pipeline.transport=REST` required), while supported streaming shapes generate adapter/bridge wiring.
- Invocation failures in unary handlers fail the current function call.
- Retries are not implicit in the bridge itself; they follow configured TPF retry behaviour and upstream Lambda/event-source policies.

## Backpressure Model in Function Deployments

Backpressure remains active inside each runtime via Mutiny `Multi`/`Uni`, but Lambda invocation
boundaries are explicit adaptation points:

- inside a runtime: normal reactive demand and overflow handling
- across runtime boundaries: flow control is managed by adapter batching policies and Lambda/event-source concurrency

## Operator Notes: Bounded Waits, Timeouts, And Adapter Behavior

Operators should configure bounded waits and clear timeout ownership at function boundaries.

- Lambda timeout should be finite and aligned to worst-case step latency plus retry budget.
- Startup/dependency waits should stay bounded (`pipeline.health.startup-timeout`).
- Function adapters are boundary adapters, not infinite buffers.
  Retry/backoff should stay bounded (`pipeline.defaults.retry-limit`, `pipeline.defaults.retry-wait-ms`, `pipeline.defaults.max-backoff`).
- Backpressure behaviour inside a runtime remains controlled by step/runtime overflow strategy and capacity settings.
- Adapters preserve reactive semantics inside a runtime; cross-runtime pacing is bounded by Lambda concurrency, event source behaviour, and configured batching/overflow policy.

## Hosted App Config & Secrets (MicroProfile Config)

Pinned AWS Durable / RunTPF REST workers built with `pipelineframework` +
`pipelineframework-runtime-aws` + `quarkus-amazon-lambda-http` automatically resolve
version-pinned App Config and Secrets parameters into **MicroProfile Config** (`SmallRye Config`)
at startup — with zero AWS Lambda Layers, zero app-side SSM boilerplate, and fail-closed startup
if any bound parameter cannot be read or validated.

Read application config and secrets via MicroProfile Config:

```java
@ConfigProperty(name = "OPENAI_API_KEY") String apiKey;
// or programmatically:
String apiKey = ConfigProvider.getConfig().getValue("OPENAI_API_KEY", String.class);
```

::: warning Do Not Use `System.getenv()` for Hosted App Config or Secrets
Console-managed App Config and Secrets are materialized into MicroProfile Config, **not**
injected into the Lambda OS process environment. Calling `System.getenv("OPENAI_API_KEY")`
inside a hosted worker silently returns `null`. Always use `@ConfigProperty` or
`ConfigProvider.getConfig()`, which also supports normalized lookup (`OPENAI_API_KEY`,
`openai.api.key`, `openai.api-key`) and preserves literal `${...}` tokens.
:::

## Quarkus Integrations You Can Leverage in TPF Apps

With Quarkus Lambda integrations, app developers can leverage:

- AWS request context injection (request/event/context objects)
- request context attributes via Quarkus REST context (when REST gateway extensions are enabled)
- Security integration and custom identity provider hooks
- Custom Lambda auth mechanism hooks

These are application-level integrations layered on top of generated TPF resources.

## X-Ray Extension

For AWS X-Ray integration, use:

- `io.quarkus:quarkus-amazon-lambda-xray`

This is particularly relevant for Lambda deployments, including native-image scenarios where Quarkus supplies required substitutions/runtime support.

## Related Docs

- [Search Lambda Verification Lane](/deploy/search-lambda)
- [AWS Lambda SnapStart (Operate)](/operate/aws-lambda-snapstart)
- [Configuration (Overview)](/develop/configuration/)
