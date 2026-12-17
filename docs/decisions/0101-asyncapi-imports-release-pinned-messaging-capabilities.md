---
title: AsyncAPI 3.0 imports release-pinned messaging capabilities, not authority
status: accepted
---

# ADR-0101: AsyncAPI 3.0 imports release-pinned messaging capabilities, not authority

## Context

Event-driven applications frequently exchange typed messages across systems using EventBridge, SQS,
SNS, CloudEvents over HTTP webhooks, Kafka, AMQP, or similar asynchronous transports. Writing a
bespoke Connector for every event contract repeats schema validation, representation mapping,
idempotency projection, confirmation honesty, and provenance work that TPF already owns.

As with OpenAPI ([ADR-0035](./0035-openapi-imports-release-pinned-capabilities-not-authority.md)),
an AsyncAPI document describes wire possibilities rather than application authority. An AsyncAPI
`servers` block, `channel.address`, `security` declaration, or message schema cannot authorise an
external effect, choose physical broker coordinates (bus ARNs, queue URLs, topic ARNs, webhook base
URIs), supply credentials, or establish Command identity and policy.

Unlike OpenAPI (which assumes HTTP), AsyncAPI is transport-agnostic. Pulling heavy JVM broker SDKs
into a single monolithic connector would violate lean scale-to-zero deployment budgets. Meanwhile,
AsyncAPI 2.x suffered from inverted `publish`/`subscribe` terminology and lacked first-class
request-reply contracts; AsyncAPI 3.0 introduces unambiguous `action: send` / `action: receive`
semantics and explicit `operation.reply` definitions.

## Decision

AsyncAPI `3.0.0` is qualified as a release-time capability source for typed event-driven
system-to-system messaging. AsyncAPI 2.x and unverified future minor versions are rejected fail-closed.
Email APIs, Slack, and Microsoft Teams remain HTTP/OpenAPI/Graph integrations rather than AsyncAPI
bindings.

1. **Release-time import boundary (`connector-asyncapi-maven-plugin`):**
   - `asyncapi:acquire` is the only network-capable goal. It vendors a bounded HTTPS `$ref` closure
     without following redirects and records byte digests in `.acquisition.json`.
   - `asyncapi:discover` is local-only and grants no authority. It catalogues channels, outbound
     `send` operations, and independent `receive` operations (classified descriptively as
     `independentInboundEvent`).
   - `asyncapi:refresh-import` and offline `asyncapi:verify-import` require explicit selection in
     `asyncapi-import.yaml`: `action: send`, `channel`, single `message`, `kind: COMMAND`,
     `server: APPLICATION_BOUND`, `channelBinding.protocol`, `cloudEvents` mode, `security`,
     optional `providerIdempotencyKey`, and explicit `acknowledgement.confirmation`.
   - Payload schemas initially support JSON Schema / AsyncAPI Schema / OpenAPI Schema formats;
     Avro and Protobuf `schemaFormat` declarations fail closed until separately qualified.
   - `ConnectorImportWriter` merges both `META-INF/pipeline/connector-providers.json` (by provider
     ID) and `META-INF/pipeline/connector-operation-provenance.json` (by provider and import ID) so
     OpenAPI and AsyncAPI imports coexist safely in the same application module.

2. **Single protocol-neutral provider with pluggable lean transport SPI:**
   - Provider `asyncapi.client` version 1 (`asyncapi-connector`) executes immutable operation pins
     from `META-INF/pipeline/asyncapi-operations.json` through ordinary `CommandOperation` and
     `RepresentationProvider` (`representation-provider-asyncapi`) contracts, with zero broker SDK
     dependencies and no AsyncAPI parser at runtime.
   - `asyncapi-contract` remains portable ([ADR-0040](./0040-portable-connector-contracts.md)) and
     defines `AsyncApiConnection` and `AsyncApiTransportProvider`.
   - Runtime transports are lean, opt-in modules discovered via CDI or `ServiceLoader`, starting
     with `asyncapi-transport-http` (HTTP / CloudEvents webhooks reusing `HttpClientConnection`) and
     `asyncapi-transport-aws` (AWS EventBridge `PutEvents`, SQS / SQS FIFO `SendMessage`, and SNS /
     SNS FIFO `Publish` via AWS SDK v2 `UrlConnectionHttpClient`, excluding Netty and Apache HTTP).
   - Startup fails closed if any pinned operation protocol lacks a registered
     `AsyncApiTransportProvider`.

3. **Honest confirmation, deduplication, and ambiguity:**
   - Broker acceptance is at most `PROVIDER_ACKNOWLEDGED` (never `READ_AFTER_WRITE_VERIFIED`).
   - `CommandCapabilities.providerIdempotencySupported` is advertised as `true` only when the pin
     selects a protocol that actually enforces cross-attempt deduplication (`sqs-fifo` / `sns-fifo`
     with `BROKER_DEDUPLICATION_ID` and `BROKER_ENFORCED`, or `http` with `PROVIDER_ENFORCED`).
     Projecting `providerIdempotencyKey` onto CloudEvents `id` or a header for EventBridge, SQS
     Standard, SNS Standard, or Kafka is explicitly marked `CONSUMER_PROPAGATED` and does not claim
     broker-enforced deduplication.
   - Transport adapters must not introduce hidden retry loops. Uncertain post-dispatch failures
     (timeouts, dropped connections, unclassified 5xx, malformed broker receipts) return
     `CommandOutcome.Ambiguous` so `CommandEffectStore` retains authority.

4. **Correlated `reply` attaches to native `await:` and shares runtime callback ingress:**
   - An AsyncAPI 3.0 `send` operation with a `reply` object maps onto `await.callback` on the
     initiating Command ([ADR-0036](./0036-await-is-orthogonal-deferred-completion.md),
     [ADR-0037](./0037-command-deferred-completion-joins-effect-and-callback.md)), never a separate
     step kind. Independent `action: receive` operations are modelled as pipeline entry triggers
     rather than mid-pipeline Commands or Queries.
   - `ConnectorCallbackContext` carries `correlationId`, `resumeToken`, optional `callbackUri`, and
     optional `replyAddress` (with all sensitive values redacted in `toString()`). `endpointResolver`
     is optional on `await.callback` in YAML v3 and `.tpl` when a broker uses a static reply channel.
   - The `/pipeline/callbacks/{token}` HTTP callback endpoint (`ProviderCallbackResource`) is owned
     by `pipelineframework-runtime` and dispatches by `(providerId, providerMajorVersion)` to CDI
     `ProviderCallbackIngressHandler` beans (`http.client` v1 and `asyncapi.client` v1), sharing
     `ProviderCallbackAdmissionSupport` with broker reply adapters such as `AwsSqsAsyncApiReplyAdapter`.
   - `ProviderCallbackAuthenticationRequest` accepts `POST`, `MESSAGE`, and `EVENT` methods and
     `HEADER`, `QUERY`, `COOKIE`, `MESSAGE_HEADER`, and `BROKER_ATTRIBUTE` security targets while
     preserving strict header and body bounds.

## Consequences

- Applications import typed AsyncAPI 3.0 outbound messaging operations without vendor glue or
  runtime schema parsers while keeping broker coordinates and credentials in `ConnectionResolver`.
- Serverless and scale-to-zero deployments pull only the transport module they actually bind (for
  example `asyncapi-transport-aws` or `asyncapi-transport-http`) without Netty, Kafka, or JDBC bloat.
- Imported operations participate in `connector-bindings.json` and `pipeline-contract.json`
  provenance hashes without exposing server URLs, physical ARNs, or secrets.
