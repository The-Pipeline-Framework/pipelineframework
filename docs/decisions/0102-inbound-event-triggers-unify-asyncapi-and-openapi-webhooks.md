---
title: Inbound event triggers unify AsyncAPI receive operations and OpenAPI 3.1 webhooks
status: accepted
---

# ADR-0102: Inbound event triggers unify AsyncAPI receive operations and OpenAPI 3.1 webhooks

## Context

Event-driven applications receive unsolicited external notifications from two major contract families:

- **AsyncAPI 3.0 `action: receive` operations** (EventBridge API Destinations, SNS HTTPS push, SQS
  queues, Kafka, AMQP, or CloudEvents over HTTP webhooks); and
- **OpenAPI 3.1 `webhooks`** (independent partner webhooks that are not correlated callbacks of an
  initiating Command).

Neither is a mid-pipeline `Query` (an observation pulled during an execution) nor a mid-pipeline
`Command` (an outbound effect), nor a correlated `await.callback` (which resumes an existing
suspended execution). Instead, both represent an **external admission boundary** that starts a new
durable pipeline execution from a typed canonical entry payload.

Earlier work left OpenAPI 3.1 webhooks and AsyncAPI `action: receive` operations descriptive-only in
discovery reports. Without a single framework-owned trigger contract, applications would be forced
to hand-roll unverified JAX-RS endpoints or broker listeners that bypass release-pinned wire schema
validation, skip mandatory idempotency extraction, blur authentication boundaries, or turn
connectors into private orchestrators.

## Decision

TPF introduces a single, transport-neutral **Inbound Event Trigger** boundary (`input.event` in
YAML v3 and `from event` in `.tpl`) shared identically across AsyncAPI 3.0 `action: receive`
operations and OpenAPI 3.1 `webhooks`.

```mermaid
flowchart LR
    A[AsyncAPI 3.0 receive] --> M[Manifest schema 9 inboundEvents]
    O[OpenAPI 3.1 webhooks] --> M
    M --> C[Compiler validates input.event]
    C --> H[Generated PipelineInboundEventHandler]
    HTTP[POST /pipeline/events/binding/eventId] --> S[InboundEventAdmissionService]
    SQS[AwsSqsInboundEventAdapter] --> S
    SNS[AwsSnsWebhookVerifier] --> S
    S --> Auth[InboundEventAuthenticator]
    S --> Prov[InboundEventIngressProvider]
    S --> Idem[Mandatory Idempotency Key]
    S --> H
    H --> Exec[PipelineExecutionService.executePipelineAsync]
```

1. **Contract & manifest model (`pipelineframework-contracts`):**
   - `ConnectorProviderManifest` advances to **schema version `9`** with an optional provider-level
     `inboundEvents` list of `ConnectorInboundEventDescriptor(id, majorVersion, typeContract)` (input
     canonical type only, no output type). Providers without `inboundEvents` continue emitting schema
     `7` or `8` unchanged.
   - `runtime-core` defines the framework-neutral inbound event SPI: `ConnectorInboundEventIdentity`,
     `InboundEventRequest`, `InboundEventAuthenticationRequest` (bounded headers and body, accepting
     `POST`, `MESSAGE`, and `EVENT` methods), `AuthenticatedInboundEvent`,
     `InboundEventAuthenticator`, `InboundEventIdempotencyExtractor`, and `InboundEventDisposition`.
   - `semantic-model` and `dsl` add `PipelineEventInputConfig` on `PipelineInputBoundaryConfig`
     (`input.event`, mutually exclusive with `input.subscription` and `input.object`) with full
     `.tpl` parity:

     ```tpl
     input:
       from event orders.order.created@1 (
         auth = OrderWebhookAuthenticator,
         idempotency = OrderIdempotencyExtractor
       )
     ```

2. **Compile-time validation and thin handler generation (`pipelineframework-compiler`):**
   - `CheckpointBoundaryValidator` and `PipelineGenerationPhase` validate that `input.event.using`
     resolves to a declared connector binding, that the provider manifest advertises the exact
     `(event, eventVersion)` with a matching canonical entry type, and that `authenticator` (and
     optional `idempotencyExtractor`) implement the required contracts.
   - `input.event` is valid on both `COMPUTE` and `FUNCTION` platforms (scale-to-zero compatible).
   - `InboundEventHandlerRenderer` generates `PipelineInboundEventHandler`, a thin CDI adapter that
     merely binds the compiled `InboundEventSelection` and delegates admitted events to
     `PipelineExecutionService.executePipelineAsync(canonicalPayload, tenantId, idempotencyKey)`.
   - `PipelineContractMetadataGenerator` projects optional `inboundEvent` provenance (binding,
     provider, event identity, canonical type, authenticator, route) into `pipeline-contract.json`
     schema 3 when `input.event` is declared.

3. **Shared transport-neutral runtime admission (`pipelineframework-runtime`):**
   - `InboundEventAdmissionService` owns the uniform admission pipeline for every transport:
     1. Reject oversized bodies and unbounded headers fail-closed.
     2. Resolve the single compiled `InboundEventHandler` and matching `InboundEventIngressProvider`.
     3. Authenticate first via the application's `InboundEventAuthenticator` (`401` / `REJECT` on
        failure) before any canonical mapping or execution admission.
     4. Validate the wire payload against the release-pinned schema (unwrapping structured
        CloudEvents only when explicitly framed as `application/cloudevents+json`) and map to the
        canonical entry type via the provider's `InboundEventIngressProvider`.
     5. Extract a mandatory non-blank, bounded idempotency key (from an authored
        `InboundEventIdempotencyExtractor` or the release-pinned key location such as CloudEvents
        `id`, a pinned header, a payload pointer, or SQS `MessageDeduplicationId` / `MessageId`).
        Events without a valid idempotency key fail closed (`400` / `REJECT`).
     6. Admit the execution via `PipelineExecutionService.executePipelineAsync(...)`, mapping
        duplicates cleanly to `InboundEventDisposition.DUPLICATE` with the same pinned 2xx
        acknowledgement status so webhook senders and brokers stop redelivering safely.
   - `InboundEventResource` exposes `POST /pipeline/events/{binding}/{eventId}` for scale-to-zero
     HTTP push ingress accepting `application/json` and `application/*+json` (webhooks, CloudEvents
     HTTP, EventBridge API Destinations, and SNS subscriptions configured with
     `headerContentType=application/json`; default SNS `text/plain` envelopes are verified first via
     `AwsSnsWebhookVerifier` and verified `Notification` payloads are forwarded directly to
     `InboundEventAdmissionService`).

4. **Importer and AWS ingress adapters (`pipelineframework-connectors`):**
   - Both `connector-asyncapi-maven-plugin` (`action: receive` -> `META-INF/pipeline/asyncapi-inbound-events.json`)
     and `connector-openapi-maven-plugin` (OpenAPI 3.1 `webhooks` -> `META-INF/pipeline/http-inbound-events.json`)
     support explicit `inboundEvents:` selection with `server: APPLICATION_BOUND`, emitting schema 9
     provider manifests and provenance.
   - `AsyncApiInboundEventIngressProvider` (`asyncapi.client` v1) and
     `HttpInboundEventIngressProvider` (`http.client` v1) plug into `InboundEventAdmissionService`.
   - `asyncapi-transport-aws` adds `AwsSqsInboundEventAdapter` (bridging SQS `Message` and Lambda
     Event Source Mapping records into `InboundEventAdmissionService` with `ACKNOWLEDGE` / `REJECT`
     / `RETRY` dispositions) and `AwsSnsWebhookVerifier` (strictly pinning `SigningCertURL` to
     `https://sns.<region>.amazonaws.com/...pem`, verifying RSA signatures, and separating
     `SubscriptionConfirmation` from `Notification` envelopes so subscription handshakes never
     trigger pipeline executions).

## Rationale

- **One trigger abstraction, zero connector orchestration:** Connectors validate wire contracts,
  map canonical payloads, and extract pinned idempotency metadata, while `PipelineExecutionService`
  retains sole ownership of durable execution admission, deduplication, replay, and failure
  semantics.
- **Scale-to-zero compatibility:** HTTP push ingress (`/pipeline/events/{binding}/{eventId}`),
  EventBridge API Destinations, SNS HTTPS push, and Lambda SQS Event Source Mappings all execute on
  scale-to-zero `FUNCTION` runtimes without resident consumer processes, while pull protocols such as
  Kafka or AMQP can plug into the exact same `InboundEventAdmissionService` in resident self-hosted
  deployments.
- **Fail-closed security and idempotency:** Requiring explicit application authentication and a
  non-blank idempotency key at the admission seam eliminates duplicate-execution storms under
  at-least-once webhook and broker redelivery.

## Consequences

- Applications declare inbound AsyncAPI events and OpenAPI 3.1 webhooks with identical YAML v3 and
  `.tpl` syntax (`input.event` / `from event`), authentication contracts, and execution admission
  semantics.
- Existing manifests without `inboundEvents` stay on schema `7` or `8` and require no migration.
- Future resident broker adapters (Kafka, AMQP, NATS) plug into `InboundEventAdmissionService`
  without introducing new DSL constructs or runtime admission paths.
