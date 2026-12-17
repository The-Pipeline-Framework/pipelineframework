# Import AsyncAPI 3.0 operations

Use the AsyncAPI importer when an event-driven system publishes an AsyncAPI `3.0.0` contract and the
application needs selected outbound `send` operations as ordinary TPF Command capabilities. As with
OpenAPI import, the AsyncAPI document is a release-time source, never a runtime dependency.

```mermaid
flowchart LR
    A[Acquire local closure] --> D[Discover channels and operations]
    D --> S[Select send operations in asyncapi-import.yaml]
    S --> I[Emit provider manifest, pins, and provenance]
    I --> C[Compile deterministic mappings]
    C --> P[asyncapi.client Command]
    P --> H[asyncapi-transport-http]
    P --> W[asyncapi-transport-aws]
```

Discovery, import, and callable exposure remain separate gates. Discovering an operation grants no
authority; importing it does not make it model-callable.

## Supported contracts and boundaries

The importer qualifies **AsyncAPI `3.0.0`** with JSON Schema, AsyncAPI Schema, or OpenAPI Schema
payload definitions. AsyncAPI 2.x, unverified newer versions, and Avro or Protobuf `schemaFormat`
payloads fail closed.

- **`action: send`** maps to an ordinary `COMMAND` capability under provider `asyncapi.client`
  version `1`.
- **`action: send` with `reply`** pins a correlated completion callback (`await.callback`) on the
  initiating Command rather than creating another step.
- **Independent `action: receive`** is surfaced as `independentInboundEvent` during discovery and
  imported explicitly under `inboundEvents:` (never `operations[]`) as a pipeline entry trigger
  (`input.event` / `from event`).

Physical broker coordinates (EventBridge bus ARNs, SQS queue URLs, SNS topic ARNs, webhook base
URIs) and credentials remain with the application host via `ConnectionResolver`.

## Add the importer and opt-in transport

Add the core `asyncapi-connector`, the compile-time representation provider, and only the lean
transport module your deployment uses:

```xml
<dependencies>
  <dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>asyncapi-connector</artifactId>
  </dependency>
  <!-- Choose only the transport(s) your application binds: -->
  <dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>asyncapi-transport-aws</artifactId>
  </dependency>
  <!-- Or for HTTP / CloudEvents webhooks:
  <dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>asyncapi-transport-http</artifactId>
  </dependency>
  -->
  <dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>representation-provider-asyncapi</artifactId>
    <scope>provided</scope>
  </dependency>
</dependencies>

<build>
  <plugins>
    <plugin>
      <groupId>org.pipelineframework</groupId>
      <artifactId>connector-asyncapi-maven-plugin</artifactId>
      <version>${pipelineframework.connectors.version}</version>
      <configuration>
        <importFile>${project.basedir}/asyncapi-import.yaml</importFile>
        <outputDirectory>${project.basedir}/src/main/resources</outputDirectory>
      </configuration>
    </plugin>
  </plugins>
</build>
```

## Acquire, discover, and select explicitly

`asyncapi:acquire` is the only network-capable goal. It accepts an absolute HTTPS URL, follows no
redirects, restricts external `$ref` files to the root origin or explicit `allowedOrigins`, rewrites
references locally, and writes `.acquisition.json`.

Run `asyncapi:discover` against the local snapshot to inspect channels, `send` operations, and
independent `receive` events under `target/asyncapi-discovery.json`.

Author explicit selections in `asyncapi-import.yaml`:

```yaml
schemaVersion: 1
importId: risk-events

source:
  snapshot: contract/asyncapi.yaml
  closureSha256: <sha256-of-local-closure>

operations:
  - source:
      operation: publishOrderCreated
      action: send
      channel: orderEvents
      message: orderCreated
    operation: order.created.publish
    version: 1
    kind: COMMAND
    input: OrderCreatedEvent
    output: PublishReceipt
    server: APPLICATION_BOUND
    channelBinding:
      protocol: eventbridge
      eventSource: com.acme.orders
      detailType: OrderCreated
    security: { none: true }
    message:
      contentType: application/json
      payloadRepresentation: asyncapi.order.created.payload
      cloudEvents:
        mode: STRUCTURED
        specVersion: "1.0"
        type: com.acme.order.created.v1
        source: APPLICATION_BOUND
    providerIdempotencyKey:
      location: CLOUDEVENTS_ID
      guarantee: CONSUMER_PROPAGATED
    acknowledgement:
      confirmation: PROVIDER_ACKNOWLEDGED
      representation: asyncapi.publish.receipt
```

## Honest broker confirmation and deduplication

TPF distinguishes broker-enforced deduplication from consumer-propagated idempotency keys:

| Protocol | `BROKER_ENFORCED` / `PROVIDER_ENFORCED` | Notes |
| --- | --- | --- |
| `sqs-fifo`, `sns-fifo` | Allowed with `BROKER_DEDUPLICATION_ID` | Requires `messageGroupIdPath`; AWS enforces a 5-minute deduplication window and 128-character ID bound (use `transform: SHA256_HEX` when occurrence IDs may exceed 128 characters). |
| `http` | Allowed with `HEADER` or `CLOUDEVENTS_ID` | Depends on the target webhook endpoint honouring the pinned header. |
| `eventbridge`, `sqs`, `sns`, `kafka` | Rejected | Use `guarantee: CONSUMER_PROPAGATED`; the key is still projected onto the header, payload pointer, or CloudEvents `id`, while `CommandCapabilities.providerIdempotencySupported` remains `false`. |

Broker acceptance is at most `PROVIDER_ACKNOWLEDGED` (`READ_AFTER_WRITE_VERIFIED` is rejected at
import time). Uncertain post-dispatch failures return `CommandOutcome.Ambiguous` rather than
retrying silently inside the transport adapter.

## Refresh, verify, and execute

Run `asyncapi:refresh-import` when intentionally updating the imported contract, commit the
generated metadata (`META-INF/pipeline/connector-providers.json`,
`META-INF/pipeline/asyncapi-operations.json`, and
`META-INF/pipeline/connector-operation-provenance.json`), and bind `asyncapi:verify-import` to your
normal build. OpenAPI and AsyncAPI imports merge cleanly in both the provider manifest and
provenance resource.

Invoke the imported operation like any other Command step in `pipeline.yaml`:

```yaml
connectors:
  orders-bus:
    provider: asyncapi.client
    version: 1
    config:
      connection: orders-eventbridge
      maxMessageBytes: 262144
      sendTimeout: PT5S

steps:
  - name: Publish order created
    kind: command
    using: orders-bus
    operation: order.created.publish
    operationVersion: 1
    input: OrderCreatedEvent
    output: PublishReceipt
    commandIdGenerator: com.acme.orders.OrderEventCommandIdGenerator
    duplicatePolicy: RETURN_RECORDED
    policy:
      minimumMachineConfirmation: PROVIDER_ACKNOWLEDGED
```

## Correlated `send/reply` with native `await:`

When an AsyncAPI 3.0 `send` operation declares a `reply` object, TPF binds it to `await.callback`
on the initiating Command rather than introducing a second pipeline step.

- **Dynamic HTTP / CloudEvents reply callbacks**: supply `endpointResolver` on `await.callback`
  (or `endpoint = ...` in `.tpl`). The runtime generates a signed resume token, injects the
  callback URI into `reply.addressLocation` and the correlation token into
  `reply.correlationIdLocation`, and routes inbound replies arriving at `/pipeline/callbacks/{token}`
  through the shared runtime `ProviderCallbackResource` to `AsyncApiProviderCallbackIngressHandler`
  (unwrapping `application/cloudevents+json` envelopes before pinned schema validation and
  canonical mapping).
- **Static broker reply queues (for example AWS SQS)**: omit `endpointResolver` when the reply
  channel is pre-configured on the broker. The runtime still generates the signed resume token and
  correlation identifier in `ConnectorCallbackContext`, injects the token into the pinned
  `reply.correlationIdLocation`, and admits inbound SQS messages through
  `AwsSqsAsyncApiReplyAdapter` + `AsyncApiReplyAdmissionService` (authenticating via
  `ProviderCallbackAuthenticator` with `method = "MESSAGE"` and `BROKER_ATTRIBUTE` targets and
  returning `ACKNOWLEDGE`, `REJECT`, or `RETRY`).

```tpl
pipeline of RiskResult: main
  command RiskRequest using events.credit.risk.request@1 (id = RiskCommandId)
    await PublishReceipt (
      timeout     = 10m,
      correlation = signedResumeToken,
      callback    = risk.reply (auth = RiskReplyAuthenticator),
      completion  = RiskDecision via RiskDecisionProjector
    )
    as "Request credit risk check"
```

See [ADR-0101](/decisions/0101-asyncapi-imports-release-pinned-messaging-capabilities) for the
authority boundary and transport SPI design, and
[ADR-0102](/decisions/0102-inbound-event-triggers-unify-asyncapi-and-openapi-webhooks) for unified
inbound event triggers.

## Independent `action: receive` inbound event triggers

Import an unsolicited AsyncAPI 3.0 `action: receive` operation under `inboundEvents:` in
`asyncapi-import.yaml`. The importer emits `META-INF/pipeline/asyncapi-inbound-events.json` and
publishes the event descriptor under `inboundEvents` in a schema `9` provider manifest:

```yaml
inboundEvents:
  - source:
      operation: onInvoicePaid
      action: receive
      channel: invoiceEvents
      message: invoicePaid
    event: invoice.paid
    version: 1
    input: InvoicePaid
    server: APPLICATION_BOUND
    protocol: http
    security: { require: [webhookHmac] }
    message:
      contentType: application/json
      cloudEventsMode: STRUCTURED
    idempotencyKey:
      location: CLOUDEVENTS_ID
      guarantee: CONSUMER_PROPAGATED
    acknowledgement:
      status: "202"
```

Bind the imported trigger as the pipeline's entry boundary in `.tpl` (or `input.event` in YAML v3):

```tpl
input:
  from event billing.invoice.paid@1 (
    auth = BillingWebhookAuthenticator
  )
```

At runtime, all inbound transports share `InboundEventAdmissionService`:

- **HTTP / CloudEvents push** (including EventBridge API Destinations) delivers `application/json`
  or `application/*+json` payloads to `POST /pipeline/events/{binding}/{eventId}` via
  `InboundEventResource`.
- **AWS SQS / Lambda Event Source Mapping** delegates via `AwsSqsInboundEventAdapter`, returning
  `ACKNOWLEDGE` on accepted or duplicate events, `REJECT` on authentication/schema/idempotency
  failures, and `RETRY` when admission is temporarily unavailable.
- **AWS SNS HTTPS push** verifies `SigningCertURL` pinning
  (`https://sns.<region>.amazonaws.com/...pem`) and RSA signatures via `AwsSnsWebhookVerifier`,
  separating `SubscriptionConfirmation` from `Notification` payloads and forwarding verified
  `Notification` JSON bodies directly into `InboundEventAdmissionService` (note that SNS defaults to
  `text/plain; charset=UTF-8` unless `headerContentType=application/json` is configured on the
  subscription, so `/pipeline/events/{binding}/{eventId}` itself stays strictly JSON / `+json`).
