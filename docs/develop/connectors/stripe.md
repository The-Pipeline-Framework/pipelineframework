# Stripe Connector

The Stripe Connector (`org.pipelineframework:stripe-connector`, provider `stripe.api@1`) models Stripe
billing, checkout, invoicing, metering, and refund integrations behind ordinary TPF Query and Command
boundaries. Application steps remain pure typed transformations while the Connector owns Stripe HTTP
transport, deterministic `Idempotency-Key` propagation, read-only reconciliation, and constant-time
webhook signature verification.

```mermaid
sequenceDiagram
    participant P as "Pipeline (pipeline.tpl)"
    participant R as "TPF Command/Query Runtime"
    participant S as "Stripe Connector (stripe.api@1)"
    participant API as "Stripe REST API"
    participant WH as "Webhook Receiver"

    P->>R: command CreateCheckoutSession
    R->>S: dispatch(occurrenceId, canonical input)
    S->>API: POST /v1/checkout/sessions + Idempotency-Key
    API-->>S: StripeCheckoutSession (or 5xx / timeout -> Ambiguous)
    S-->>R: Succeeded / RetryableFailure / TerminalFailure / Ambiguous
    WH->>S: verify Stripe-Signature + decode StripeWebhookEvent
    S-->>R: Deterministic Await completion (Idempotency-Key: stripe-evt-<id>)
```

## Maven dependency

Add the Connector module to your application alongside the active TPF product BOM (`26.12.5-SNAPSHOT`+):

```xml
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>stripe-connector</artifactId>
</dependency>
```

The module uses Java 21's standard `java.net.http.HttpClient` and Jackson 3 directly—with no third-party
Stripe SDK dependency—so Quarkus and serverless Lambda packages remain compact and free of provider DTOs
in durable pipeline state.

## Authoring in `pipeline.tpl`

Bind the contributed protocol types under `<tpf.stripe.*>`, declare a named `stripe.api@1` connector
binding, and invoke its Commands and Queries directly from `pipeline.tpl`:

```tpl
module com.acme.billing
app "Acme Billing" via rest on function

bind <tpf.stripe.StripeCreateCustomerRequest> = java org.pipelineframework.connector.stripe.StripeCreateCustomerRequest
bind <tpf.stripe.StripeCustomer> = java org.pipelineframework.connector.stripe.StripeCustomer
bind <tpf.stripe.StripeInvoiceLookup> = java org.pipelineframework.connector.stripe.StripeInvoiceLookup
bind <tpf.stripe.StripeInvoice> = java org.pipelineframework.connector.stripe.StripeInvoice

connector billing-stripe = stripe.api@1 (
  connection = "billing",
  accountId  = "acct_1Example"
)

record CustomerOnboardingResult
  customer: <tpf.stripe.StripeCustomer>

pipeline of <tpf.stripe.StripeCustomer>: onboard-customer
  command <tpf.stripe.StripeCreateCustomerRequest> using billing-stripe.create.customer@1 (
    id = com.acme.billing.CustomerCommandId,
    duplicates = returnRecorded
  ) as "Create Stripe customer"

pipeline of <tpf.stripe.StripeInvoice>: inspect-invoice
  query <tpf.stripe.StripeInvoiceLookup> using billing-stripe.get.invoice@1 (
    capture = [invoiceId]
  ) as "Fetch Stripe invoice"
```

Keep API keys and webhook signing secrets out of `pipeline.tpl`. The binding carries only the logical
`connection` reference and optional non-secret defaults (`baseUrl`, `stripeVersion`, `accountId`,
`webhookToleranceSeconds`).

## Operations and durability guarantees

### Commands

Every mutating Command propagates TPF's deterministic `CommandDispatchIdentity.providerIdempotencyKey()`
(`occurrenceId`) to Stripe's `Idempotency-Key` header and never runs private retry loops. Where Stripe
supports object metadata, the Connector also stamps `tpf_command_id`, `tpf_occurrence_id`, and a
canonical SHA-256 request digest (`tpf_request_sha256`) so read-only reconciliation can verify an exact
match against the original `CommandRecoveryBinding` (reserving 3 keys out of Stripe's 50-key metadata
limit).

| Operation (`@1`) | Input → Output (`tpf.stripe.*`) | Idempotent | Read-only reconciliation |
| :--- | :--- | :---: | :--- |
| `create.customer` | `StripeCreateCustomerRequest` → `StripeCustomer` | Yes | Yes (`/v1/customers/search` metadata triple match) |
| `create.checkout.session` | `StripeCreateCheckoutSessionRequest` → `StripeCheckoutSession` | Yes | Yes (`/v1/checkout/sessions` metadata triple match; supports catalog `priceId` or inline `StripePriceData`, optional Stripe Tax & tax ID collection, optional callback `stripe.checkout.completed`; `currency` required in `setup` mode) |
| `create.billing.portal.session` | `StripeCreateBillingPortalSessionRequest` → `StripeBillingPortalSession` | Yes | No (`reconciliationSupported = false`; ephemeral short-lived session URL) |
| `create.subscription` | `StripeCreateSubscriptionRequest` → `StripeSubscription` | Yes | Yes (`/v1/subscriptions` metadata triple match; catalog `priceId` items; optional `automaticTax`) |
| `cancel.subscription` | `StripeCancelSubscriptionRequest` → `StripeSubscription` | Effect-idempotent (`providerIdempotencySupported = false`: Stripe v1 ignores `Idempotency-Key` on `DELETE`) | Yes (`GET /v1/subscriptions/{id}` verifying `canceled` or metadata-correlated `cancel_at_period_end`) |
| `record.meter.event` | `StripeRecordMeterEventRequest` → `StripeMeterEventReceipt` | Yes (`identifier` = `providerIdempotencyKey`) | No (`reconciliationSupported = false`; write-only asynchronous meter ingest) |
| `create.invoice` | `StripeCreateInvoiceRequest` → `StripeInvoice` | Yes | Yes (`/v1/invoices` metadata triple match; optional `automaticTax`; optional callback `stripe.invoice.settled`) |
| `finalize.invoice` | `StripeFinalizeInvoiceRequest` → `StripeInvoice` | Yes | Yes (`GET /v1/invoices/{id}` non-draft state verification; optional callback `stripe.invoice.settled`) |
| `create.refund` | `StripeCreateRefundRequest` → `StripeRefund` | Yes | Yes (`/v1/refunds` metadata triple match) |

Reconciliation is strictly read-only, single-connection, and conservative: missing records, multiple
ambiguous matches, incomplete paginated pages (`has_more=true`), metadata digest mismatches, or a
changed recovery target (`target-mismatch`) return `CommandReconciliationResult.Unresolved` rather than
promoting absence or partial evidence to success.

### Inline Checkout `price_data` and Stripe Tax

- **Inline `price_data` (Checkout only):** `StripeLineItem` accepts either a catalog `priceId` (`new StripeLineItem("price_...", 1)`) or an inline `StripePriceData` (`StripeLineItem.ofPriceData(new StripePriceData("eur", 4900L, "Starter Plan", "month", "exclusive", "txcd_10103001"), 1)`) for applications that own versioned pricebooks outside Stripe's product catalog. `create.subscription@1` enforces catalog `priceId` items (matching Stripe's `/v1/subscriptions` API).
- **Stripe Tax & B2B VAT collection:** `StripeCreateCheckoutSessionRequest` supports `automaticTax` (`automatic_tax[enabled]=true`), `taxIdCollection` (`tax_id_collection[enabled]=true`), `customerUpdateAddress` (`"auto"` / `"never"`), and `customerUpdateName` (`"auto"` / `"never"`, requiring `customerId`). `StripeCreateSubscriptionRequest` and `StripeCreateInvoiceRequest` also support `automaticTax`.
- **Net-of-tax amounts:** `StripeCheckoutSession` (`amountSubtotalMinor`, `amountTaxMinor`), `StripeInvoice` (`subtotalMinor`, `taxMinor`), and `StripeWebhookEvent` (`subtotalMinor`, `taxMinor`) expose pre-tax subtotals and collected tax amounts in exact `int64` minor units—supporting both top-level `tax` / `total_tax_amounts[]` and Stripe Basil (`2025-03-31`+) `subtotal_excluding_tax` + `total_taxes[]`. Note that Stripe's invoice `subtotal` / `subtotal_excluding_tax` reflects the pre-tax amount *before invoice-level discounts*; revenue and gross-margin ledgers should account for invoice-level discounts (for example using paid/total amounts minus tax) rather than relying on `subtotalMinor` alone.

### Queries

All Queries are `ONE_TO_ONE` and declare `QueryCapabilities.cacheable()` so they integrate with TPF's
`QueryCaptureStore` for deterministic replay under changed external state. Subscription items retain
their own item-level `currentPeriodStart` and `currentPeriodEnd` timestamps (Stripe API `2025-03-31`
Basil and later) rather than overwriting subscription-level periods.

| Operation (`@1`) | Input → Output (`tpf.stripe.*`) | Not-found behaviour |
| :--- | :--- | :--- |
| `get.customer` | `StripeCustomerLookup` → `StripeCustomer` | HTTP `404` → `QueryOutcome.NotFound` |
| `get.subscription` | `StripeSubscriptionLookup` → `StripeSubscription` | HTTP `404` → `QueryOutcome.NotFound` |
| `list.subscriptions` | `StripeListSubscriptionsRequest` → `StripeSubscriptionPage` | Bounded `limit` (`1..100`, default `25`) + `startingAfter` cursor |
| `get.invoice` | `StripeInvoiceLookup` → `StripeInvoice` | HTTP `404` → `QueryOutcome.NotFound` |
| `list.invoices` | `StripeListInvoicesRequest` → `StripeInvoicePage` | Bounded `limit` (`1..100`, default `25`) + `startingAfter` cursor |

### Error classification

| Stripe HTTP / transport outcome | Command outcome | Query outcome |
| :--- | :--- | :--- |
| `401` / `403` | `TerminalFailure` (`stripe-auth-failed` / `stripe-forbidden`) | `AuthenticationRequired` |
| `400` / `402` / `404` / `422` | `TerminalFailure` (`stripe-invalid-request` / `stripe-card-error` / `stripe-not-found`) | `NotFound` (`404` on single-item lookups) or `TerminalFailure` |
| `409` (`Stripe-Should-Retry: true`) | `Ambiguous` (`stripe-idempotency-in-progress`) | `TerminalFailure` (`stripe-invalid-request`) |
| `409` or `idempotency_error` | `TerminalFailure` (`stripe-idempotency-conflict`) | `TerminalFailure` (`stripe-invalid-request`) |
| `429` | `RetryableFailure` (`stripe-rate-limited`) | `TemporarilyUnavailable` (`stripe-rate-limited`) |
| `5xx`, full-exchange timeout, or post-write 2xx decode failure | `Ambiguous` (`stripe-upstream-5xx` / `stripe-transport-timeout` / `stripe-response-decode-failed`) | `TemporarilyUnavailable` |

## Runtime configuration and credentials

The Connector resolves an `AuthenticatedStripeConnection` via the host's `ConnectionResolver` when
present, and falls back to MicroProfile / SmallRye Config (`StripeConfigConnectionResolver`) when running
in standard Quarkus or TPF Cloud Hosted runtimes where secrets hydrate from `/tpf/app-secrets/...`:

| Property (named connection `<conn>`) | Single-connection fallback | Secret? | Default |
| :--- | :--- | :---: | :--- |
| `pipeline.stripe.<conn>.api-key` | `stripe.api-key`, `STRIPE_SECRET_KEY` | Yes | — |
| `pipeline.stripe.<conn>.webhook-signing-secret` | `stripe.webhook-signing-secret`, `STRIPE_WEBHOOK_SECRET` | Yes | — |
| `pipeline.stripe.<conn>.api-base` | `stripe.api-base` | No | `https://api.stripe.com` |
| `pipeline.stripe.<conn>.stripe-version` | `stripe.stripe-version` | No | Account default |
| `pipeline.stripe.<conn>.account-id` | `stripe.account-id` | No | — |
| `pipeline.stripe.request-timeout` | — | No | `15s` |

Credential wrappers (`StripeSecretValue`, `AuthenticatedStripeConnection`) redact secret material in
`toString()` (`[REDACTED]`), and `CommandRecoveryTarget` uses only non-secret destination metadata
(resolved own-account ID, key mode `test`/`live`, host, non-secret path digest when a base path prefix
is present, and connection reference). `accountId` identifies the merchant's own account for recovery
targeting; Stripe Connect (`Stripe-Account` proxying) is out of scope for v1.

## Webhook verification and `Await` bridge

`StripeWebhookVerifier` validates raw webhook payload bytes against the `Stripe-Signature` header using
constant-time HMAC-SHA256 (`MessageDigest.isEqual`), supporting multiple `v1=` signatures for
zero-downtime secret rotation and a configurable replay tolerance window (default `300s`).

`StripeWebhookDecoder` normalises verified events into the canonical `StripeWebhookEvent` record—safely
ignoring unknown Stripe JSON fields—for the seven core billing lifecycle events (`checkout.session.completed`,
`invoice.paid`, `invoice.payment_failed`, `customer.subscription.created`, `customer.subscription.updated`,
`customer.subscription.deleted`, `charge.refunded`), classifying other event types as `UNHANDLED`. It also
captures `clientReferenceId` and `attemptCount`. It populates `subtotalMinor` and `taxMinor` only for
`checkout.session.completed`, `invoice.paid`, and `invoice.payment_failed`; for other events both fields are
`0`, which must not be interpreted as zero tax.

`StripeWebhookAwaitBridge` pairs verification and decoding with deterministic Await completion projection:

- Produces `completionIdempotencyKey = "stripe-evt-" + event.eventId()`.
- Extracts non-secret correlation metadata (`tpf_execution_id`, `tpf_interaction_id`, `tpf_correlation_id`).
- Forbids `tpf_resume_token` in Stripe metadata so bearer resume tokens remain strictly host-side.

## Live Stripe Sandbox qualification

Standard CI builds use deterministic local HTTP stubs with zero external network calls. To run the opt-in
live wire qualification against your own Stripe Sandbox (`sk_test_...` only; fails closed on `sk_live_...`),
supply your Sandbox key via a local shell environment variable in `pipelineframework-connectors`:

```sh
STRIPE_SANDBOX_SECRET_KEY=sk_test_... \
./mvnw -pl framework/connectors/stripe test \
  -Dtest=StripeLiveSandboxQualificationTest \
  -Dmaven.repo.local="$PWD/.m2/repository"
```

Two additional environment variables are optional and require corresponding Sandbox configuration:

- `STRIPE_SANDBOX_TAX_ENABLED=true` — exercises `automatic_tax[enabled]=true` on Checkout and Invoices; requires a Stripe Tax origin address configured in the Sandbox first.
- `STRIPE_SANDBOX_METER_EVENT_NAME=<event_name>` — exercises `record.meter.event@1`; requires an active Billing Meter with the same `event_name` configured in the Sandbox first.

```sh
STRIPE_SANDBOX_SECRET_KEY=sk_test_... \
STRIPE_SANDBOX_TAX_ENABLED=true \
STRIPE_SANDBOX_METER_EVENT_NAME=tpf_finished_items \
./mvnw -pl framework/connectors/stripe test \
  -Dtest=StripeLiveSandboxQualificationTest \
  -Dmaven.repo.local="$PWD/.m2/repository"
```
