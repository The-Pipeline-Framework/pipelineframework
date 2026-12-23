---
title: Coordinator-brokered CommandEffectStore over signed worker authority
status: accepted
---

# ADR-0103: Coordinator-brokered CommandEffectStore over signed worker authority

## Context

In the separated regional Coordinator and pinned REST worker topology ([ADR-0089](./0089-typed-worker-operations-preserve-coordinator-authority.md), [ADR-0093](./0093-registered-sync-worker-command-authority.md)), customer worker Lambdas (`aws-durable-pinned-worker.yaml`) intentionally receive zero DynamoDB IAM permissions and provision no per-worker `CommandEffectTable`. Previously, `CommandEffectStoreConfig.Provider` offered only `MEMORY` (non-recoverable, rejected for admitted `SYNC` worker execution), `DYNAMO` (requiring direct worker DynamoDB SDK and IAM access), and `CUSTOM`.

As a result, hosted pinned REST workers could execute deferred Await interactions cleanly through the Coordinator's signed `await-authority-v1` boundary, but could not execute restart-safe `kind: command` steps without granting customer worker Lambdas direct DynamoDB IAM or forcing every Command-using application to provision a separate customer database.

At the same time, the shared Regional Coordinator remains app-free: its classpath does not contain customer application domain types, generated step classes, or connector implementations.

## Decision

Introduce a Coordinator-brokered `CommandEffectStore` boundary (`command-effects-authority-v1`) mirroring the signed worker-authority pattern established by `await-authority-v1`, while keeping customer domain serialization on the worker and immutable conditional-revision storage on the Coordinator:

1. **Shared runtime model and wire protocol (`pipelineframework-contracts`)**:
   - Move the pure Command effect lifecycle value types (`CommandEffectStatus`, `CommandAttemptPurpose`, `CommandAttemptAdmission`, `CommandOutcomeSnapshot`, and `CommandReconciliationReceipt`) from `pipelineframework-runtime-spi` to `pipelineframework-runtime-core` under their existing packages and contracts (extending [ADR-0055](./0055-await-lifecycle-values-are-shared-runtime-model.md)).
   - Add lossless recorded error metadata overloads on `CommandEffectRecord` and `CommandEffectAttemptRecord` so the app-free Coordinator preserves exact `errorClass` and `errorMessage` without loading customer exception classes.
   - Define `RestCommandEffectProtocol` (`command-effects-authority-v1`, `/pipeline/coordinator/command-effects/*`) and compact, validated request/response DTOs in `pipelineframework-runtime-protocol` covering the full recoverable `CommandEffectStore` contract (`find`, `createPending`, `createAttempt`, `claimPendingDispatch`, `reconcileSucceeded`, `markDispatching`, `markSucceeded`, and `markOutcome`).
   - Add `tpf:coordinator:command-effects` (`PipelineReleaseRuntimeCapabilities.COMMAND_EFFECT_COORDINATOR`) alongside `aws:dynamodb:command-effects` (`COMMAND_EFFECT_DYNAMODB`).

2. **App-free opaque Coordinator storage and endpoint (`pipelineframework-runtime`)**:
   - Extend `CommandEffectRecordCodec` with an app-free opaque mode (`CommandEffectRecordCodec.opaque()`) that validates `PersistedSnapshotV3` (and legacy v1/v2 records), preserves exact JSON token representations and SHA-256 recovery digests, and runs all `CommandEffectRecord` state-machine transitions without invoking `ClassLoader.loadClass` on customer domain types.
   - Expose `RestCommandEffectResource` on the Coordinator's lifecycle origin (`/pipeline/coordinator/command-effects/*`), gated by `AwsDurableRestEndpointFilter`, delegating to `DynamoCoordinatorCommandEffectBackend` (backed by `DynamoCommandEffectStore.opaque(...)` over the Coordinator-owned on-demand DynamoDB table `<install>-command-effects`).
   - Authenticate every worker call with the worker's retained HMAC secret (`TransitionWorkerSignature`), timestamp skew tolerance, and scoped `TransitionWorkerNonceReplayGuard`, plus AWS SigV4 at the Lambda Function URL boundary.
   - Derive `tenantId`, `pipelineId`, `contractVersion`, and `releaseVersion` strictly from the verified registered worker binding in `RegisteredRestWorkerTargets`—never from caller-supplied payload fields. Extending [ADR-0018](./0018-command-effects-use-immutable-durable-revisions.md)'s per-application `(tenantId, commandId)` key for a shared multi-pipeline regional table, partition the Coordinator-owned DynamoDB table by `(verifiedTenantId, verifiedPipelineId, commandId)` so workers for different pipelines within the same tenant cannot read, collide on store keys with, or mutate each other's Command effects, and enforce `recoveryBinding` release pinning (`403`) on mutations targeting an active bound attempt. Reject unsigned, expired, replayed, unknown, or ambiguous worker calls with HTTP `401` and scope mismatches with HTTP `403` before touching DynamoDB.
   - Enforce Lock 4 request payload bounds (`PIPELINE_ORCHESTRATOR_BUDGETS_MAX_TRANSITION_PAYLOAD_BYTES`, clamped by `DynamoCommandEffectStore.MAX_RECORD_BYTES`) on admission/read routes and bounded wire-escaping/metadata headroom (up to 2x Lock 4, still clamped by `DynamoCommandEffectStore.MAX_RECORD_BYTES` = 300 KiB) on terminal settlement routes (`markSucceeded`, `reconcileSucceeded`, `markOutcome`), returning HTTP `413` before touching DynamoDB; map conditional-put and illegal-transition conflicts to HTTP `409`, missing-record transitions to HTTP `404`, wire/recovery contract validation failures to HTTP `400`, and keep all error responses free of raw credentials or external-provider tokens. Because `CommandEffectTypedValue.jsonValue` carries an exact UTF-8 JSON string inside the wire envelope (preserving `runtime-protocol` independence from Jackson under [ADR-0055](./0055-await-lifecycle-values-are-shared-runtime-model.md)), operators sizing `MaxTransitionPayloadBytes` should account for JSON string escaping and recovery-binding overhead, and carry large business payloads via `PayloadReference`.

3. **Worker client, configuration, and Release verification (`pipelineframework-runtime`)**:
   - Add `CommandEffectStoreConfig.Provider.COORDINATOR`, backed by `RestCommandEffectStore` and `RestCommandEffectClient` in `pipelineframework` (`runtime`) with zero worker-side DynamoDB SDK or IAM dependencies (`supportsRecovery() == true`, `supportsRetryAttempts() == true`, `supportsAttempt(REISSUE) == true`, `supportsNativeOutcomeSnapshots() == true`).
   - Resolve worker authority coordinates from generalized `pipeline.orchestrator.worker.authority.*` with seamless fallback to `pipeline.orchestrator.worker.await-authority.*`, reusing the worker's existing `sharedSecretRef` and `AwsDurableRestRequestSigner` SigV4 signing.
   - Fail closed when `RestCommandEffectStore` is unconfigured (`supportsRemoteCommandAuthority() == false`), and advertise both `command-authority-v1` and `command-effects-authority-v1` when configured.
   - Contribute `tpf:coordinator:command-effects` from `PipelineFrameworkProcessor` into `META-INF/tpf/runtime-capabilities.properties` and accept either `tpf:coordinator:command-effects` (preferred for pinned REST workers) or `aws:dynamodb:command-effects` (retained for direct-DynamoDB transition compatibility) in `AwsDurableHostedProfile.requireRestWorkerRelease`.

4. **Regional Coordinator template (`aws-durable-coordination`)**:
   - Provision one internal on-demand DynamoDB table (`CommandEffectTable`, `<install>-command-effects`, PK `command_key: S`, SK `revision: N`, `PAY_PER_REQUEST`, SSE, PITR, deletion protection, `Retain`) in `aws-durable-shared-rest.yaml`, granted least-privilege `dynamodb:PutItem` and `dynamodb:Query` solely to `CoordinationRole` and wired to `LifecycleFunction` via `TPF_AWS_DURABLE_COMMAND_EFFECT_TABLE`.
   - Keep `aws-durable-pinned-worker.yaml` and customer worker roles completely free of DynamoDB IAM permissions.

```mermaid
sequenceDiagram
    participant W as "Pinned SYNC REST worker (zero DynamoDB IAM)"
    participant L as "Coordinator LifecycleFunction (app-free)"
    participant D as "<install>-command-effects (DynamoDB)"

    W->>W: Encode typed input via CommandEffectRecordCodec
    W->>L: POST /pipeline/coordinator/command-effects/* (HMAC + SigV4)
    L->>L: Verify worker registration, HMAC, skew, nonce, scope & Lock 4 cap
    L->>D: Strongly consistent Query + conditional PutItem (verifiedTenantId, revision+1)
    D-->>L: PersistedSnapshotV3 revision (or 409 conflict)
    L-->>W: 200 CommandEffectResponse (PersistedSnapshotV3 JSON)
    W->>W: Decode typed domain objects with worker ClassLoader
```

## Rationale

Brokering Command effects through the shared Regional Coordinator aligns Command durability with Await durability (`await-authority-v1`):

- Customer worker Lambdas retain a minimal least-privilege IAM boundary (no DynamoDB permissions) and lighter deployment packages (no DynamoDB SDK requirement).
- One regional on-demand (`PAY_PER_REQUEST`) table incurs no provisioned-capacity charge, though retained storage and PITR still incur usage-based charges; it preserves [ADR-0018](./0018-command-effects-use-immutable-durable-revisions.md)'s immutable conditional-revision semantics and full `PersistedSnapshotV3` wire compatibility.
- Server-derived `(tenantId, pipelineId)` partitioning prevents cross-tenant and cross-pipeline reads, claims, mutations, and Coordinator store-key collisions even when different tenants or pipelines submit identical raw `commandId` values. Provider-side idempotency-key uniqueness per external provider account remains the command author's responsibility.
- Opaque JSON handling keeps the shared Coordinator strictly app-free ([ADR-0089](./0089-typed-worker-operations-preserve-coordinator-authority.md)) without downgrading typed recovery digest validation.

## Consequences

- Hosted pinned REST workers declaring `kind: command` steps select `pipeline.command.effect-store.provider=coordinator` and declare `tpf:coordinator:command-effects` in their Release descriptor.
- Self-hosted and direct-DynamoDB deployments retain `aws:dynamodb:command-effects` during transition without breaking existing immutable Releases.
- Regional Coordinator stacks must be updated to provision `CommandEffectTable` and pass `TPF_AWS_DURABLE_COMMAND_EFFECT_TABLE` to `LifecycleFunction` before activating workers configured with `provider=coordinator`.
- Within a given `(tenantId, pipelineId)`, all `CommandEffectStore` operations—including optimistic concurrency (`409` → `CommandEffectConflictException`), ambiguous-dispatch recovery (`reconcileSucceeded`), retry/reissue attempts, and deferred Command/Await settlement—retain behavioural parity across direct DynamoDB and Coordinator-brokered stores. Because the shared Coordinator store uses a distinct table and `(tenantId, pipelineId, commandId)` partition key (amending [ADR-0018](./0018-command-effects-use-immutable-durable-revisions.md) for the multi-pipeline broker), switching an existing pipeline between `provider=dynamo` and `provider=coordinator` does not automatically migrate prior effect history; complete or drain in-flight executions on their pinned attachment before cutting over.

## Related decisions

- [ADR-0018: Durable Command effects use immutable conditional revisions](./0018-command-effects-use-immutable-durable-revisions.md)
- [ADR-0044: Durable effect and Await stores are portable runtime SPI](./0044-durable-effect-and-await-stores-are-portable-runtime-spi.md)
- [ADR-0050: Remote worker protocols are shared runtime contracts](./0050-remote-worker-protocols-are-shared-runtime-contracts.md)
- [ADR-0055: Protocol-carried lifecycle values are shared runtime model](./0055-await-lifecycle-values-are-shared-runtime-model.md)
- [ADR-0089: Typed worker operations preserve Coordinator authority](./0089-typed-worker-operations-preserve-coordinator-authority.md)
- [ADR-0093: Registered SYNC transition workers execute admitted Commands under verified scope and recoverable store authority](./0093-registered-sync-worker-command-authority.md)
