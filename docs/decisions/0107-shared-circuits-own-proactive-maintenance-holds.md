---
title: Shared circuits own proactive maintenance holds
status: accepted
---

# ADR-0107: Shared circuits own proactive maintenance holds

## Context

TPF's durable execution runtime already buffers work across unplanned dependency outages through `SharedCircuitBreaker`, `SharedCircuitStateStore`, and `ExecutionFailureHandler`, parking rejected transitions into `ExecutionStatus.WAIT_RETRY` without consuming step retry counts (`attempt`). That protection is strictly reactive:

- It triggers only after live invocations begin failing against an unhealthy dependency.
- Once reactive `OPEN` expires, it intentionally emits `HALF_OPEN` probes to discover whether the dependency has recovered.

During a **planned** maintenance operation—such as a 30–60 second PostgreSQL major-version cutover, logical-replication switchover, or credential rotation—the existing primary is still healthy right before cutover. Waiting for live failures cannot drain in-flight writes before switchover, and reactive `HALF_OPEN` probes could leak a write onto the old primary mid-cutover.

Meanwhile, `TenantAdmissionState.PAUSED` in `ControlPlaneAdmissionPolicy` is a non-retryable perimeter stop that rejects intake and terminates active work. Planned cutovers need the opposite behaviour: durable intake remains open (`202 Accepted` / `WAIT_RETRY`), in-flight transitions drain cleanly to `0`, zero half-open probes run during the hold, and parked work resumes safely once the cutover finishes.

Creating a second coordinator-only dispatch-hold store beside `SharedCircuitStateStore` would create two competing deferral authorities, two DynamoDB state surfaces, two staleness/caching models, and a race in which a reactive `HALF_OPEN` timer could still emit probes while a separate hold table was active.

## Decision

Under [ADR-0013](./0013-change-the-semantic-owner-boldly.md), **`SharedCircuitStateStore` and `SharedCircuitBreaker` are the single semantic owner of proactive maintenance holds (`SharedCircuitStatus.HELD`)**, composed with **`ExecutionStateStore` and `QueueAsyncCoordinator`** as the single semantic owner of durable `WAIT_RETRY` deferral and authoritative in-flight execution-lease drain observation.

### Explicit caller-driven trigger and fail-safe lease

- **Proactive `HELD` never activates automatically.** A caller must explicitly invoke hold, observe drain, and invoke release (`PLACE_MAINTENANCE_HOLD` -> `READ_MAINTENANCE_HOLD` until `drained == true` -> cutover -> `RELEASE_MAINTENANCE_HOLD`). Callers must keep the hold active across the entire cutover: choose an initial `ttl` covering drain plus cutover with safety margin, renew with the same `holdId` before expiry (within the cumulative ceiling) if cutover runs longer than expected, and abort or postpone cutover if renewal fails, `status` stops being `HELD`, or the hold expires before explicit release. Before starting cutover, callers must also verify `expiredLeaseExecutions == 0` (or confirm any expired-lease `RUNNING` workers have stopped) and confirm that every execution in `REMOTE_OUTCOME_UNKNOWN`—whether it entered that state before or during the hold—can no longer produce downstream effects rather than relying on `drained == true` alone.
- **Not a manual app-operator calendar maintenance window:** Either automated cutover/upgrade orchestration drives the three control-plane calls transparently around a switchover, or a self-hosted operator/runbook script invokes the same APIs. Durable execution intake stays open throughout.
- **Distinct from automatic reactive protection:** Unplanned outages continue to rely on automatic reactive transitions (`CLOSED` -> `OPEN` -> `HALF_OPEN`). Proactive `HELD` exists specifically for planned cutovers while the dependency is still healthy.
- **`ttl` / `expiresAt` is a fail-safe recovery lease, not a fixed downtime duration:** Callers normally release explicitly as soon as cutover completes, resuming deferred work within a few seconds (`maintenance-retry-delay`). The lease TTL exists solely so the runtime recovers automatically to `CLOSED` if the caller crashes before releasing.

### Component ownership

- **`pipelineframework-contracts` (`runtime-core` and `runtime-spi`):**
  - `SharedCircuitStatus.HELD` joins `CLOSED`, `OPEN`, and `HALF_OPEN` in the same versioned/epoched `SharedCircuitSnapshot`, carrying immutable `SharedCircuitHold(holdId, owner, reason, heldAt, expiresAt)`.
  - `CircuitOpen` carries `CircuitOpenReason` (`REACTIVE_OPEN`, `HALF_OPEN_SATURATED`, `MAINTENANCE_HOLD`), and `CircuitStateTransition` adds `CLOSED_TO_HELD`, `OPEN_TO_HELD`, `HALF_OPEN_TO_HELD`, and `HELD_TO_CLOSED`.
  - `SharedCircuitStateStore` owns policy-free `readState`, idempotent/renewable `placeMaintenanceHold`, and compare-and-release `releaseMaintenanceHold`, plus `InMemorySharedCircuitStateStore` for portable parity.
  - `SharedCircuitBreaker` strictly suppresses `HALF_OPEN` probe acquisition during `HELD`, returns a bounded jittered `notBefore = min(expiresAt, now + maintenanceRetryDelay + jitter)` (up to 25% jitter, strictly `<= expiresAt`) so early release resumes promptly without a single-millisecond wakeup herd, and **always re-reads authoritatively** when a cached `HELD` reaches `expiresAt` (protecting renewed holds and failing closed on store outages).
  - `CircuitIdentity.forExecutionScope(tenantId, pipelineId)` and `CircuitIdentity.parseExecutionScope(identity)` provide collision-free canonical logical circuit identities for tenant- and pipeline-scoped dispatch isolation on multi-tenant coordinators.
  - `ExecutionStateStore` exposes `observeInFlightExecutions(Optional<String> tenantId, Optional<String> pipelineId, long nowEpochMs)` returning immutable `InFlightExecutionObservation(activeLeasedExecutions, expiredLeaseExecutions)` and `findDueExecutionsExcludingCircuits(...)` so held backlogs cannot starve unrelated tenants during sweeps.
- **`pipelineframework-runtime` (`runtime`, `runtime-aws`, and `aws-durable-coordination`):**
  - `DynamoSharedCircuitStateStore` persists `HELD`, renewals, explicit release, and fail-safe expiry reconciliation (`HELD` -> `CLOSED`) via conditional `PutItem` on `PK = CIRCUIT#<id>, SK = STATE` (zero `UpdateItem`). Placing `HELD` increments `epoch` and `version`, atomically fencing concurrent `recordHealthFailures`, `acquireHalfOpenProbe`, and pre-hold `completeProbe` transactions. Renewals enforce the cumulative hold ceiling from the original `heldAt` timestamp (`<= min(max-maintenance-hold-ttl, max-circuit-deferral)`). Cold circuits held before reactive traffic carry an unbound policy fingerprint so subsequent reactive traffic binds cleanly without mismatch.
  - `QueueAsyncSegmentPipeline` checks active maintenance holds **before** calling `claimLease` (parking arriving `QUEUED` or `WAIT_RETRY` executions directly into `WAIT_RETRY` with `errorCode = "circuit_maintenance_hold"`, preserving `attempt = 0`, zero DLQ, and zero step executions without flickering `RUNNING`) **and** executes a second post-claim Dekker barrier right after `claimLease` succeeds before invoking the transition worker (reversing any unused `executedTransitions` charge), stopping new executions from writing after `drained == true` (already-running executions whose leases expire must still be checked via `expiredLeaseExecutions` before cutover). `QueueAsyncSweepFlow` excludes actively held `WAIT_RETRY` circuit identities before applying the sweep page limit so held backlogs never starve unrelated tenants.
  - `RegisteredRestWorkerTargets` / `RestPipelineTransitionWorker` scope per-target circuit checks by `CircuitIdentity.forExecutionScope(tenantId, pipelineId)` so holding one tenant/pipeline does not affect unrelated tenants.
  - `DynamoExecutionStateStore.observeInFlightExecutions(...)` uses strongly consistent `Query` on `PK = tenant_id` for tenant-scoped drain queries (preserving least-privilege IAM without requiring `dynamodb:Scan`), falling back to strongly consistent paginated `Scan` only for global unscoped observations.
  - `PipelineControlPlane` exposes `placeMaintenanceHold`, `releaseMaintenanceHold`, and `observeMaintenanceHold`, returning `MaintenanceHoldObservation` where `drained == (status == HELD && now < expiresAt && cacheFenceSatisfied && activeInFlightExecutions == 0)` (re-verifying the same active hold after the in-flight count query so concurrent release cannot report `drained == true`) and `cacheFenceExpiresAt = heldAt + maxStateStaleness + drainClockSkewMargin` (with `heldAt` anchored no earlier than the committed hold write). `placeMaintenanceHold` fails closed if `requestedTtl <= maxStateStaleness + drainClockSkewMargin` (which would otherwise expire before `cacheFenceSatisfied` could ever become `true`) or if `pipeline.orchestrator.max-circuit-deferral` is unset or not strictly greater than the requested TTL. Drain polling loops must abort rather than spin if `status != HELD`, and callers must also verify `expiredLeaseExecutions == 0` (or confirm any expired-lease `RUNNING` workers have stopped) before cutover because `drained` counts only unexpired `RUNNING` leases.
  - `AwsDurableOperation` adds `PLACE_MAINTENANCE_HOLD`, `RELEASE_MAINTENANCE_HOLD`, and `READ_MAINTENANCE_HOLD` routed through `AwsDurableControlPlaneActions` -> `PipelineControlPlane` with strict tenant-scope validation. `HostedMaintenanceHoldAdminResource` exposes the same control-plane actions over bearer-authenticated `/tpf/admin/tenants/{tenantId}/maintenance/holds`.
  - AWS Durable deployment templates (`aws-durable-queue-async.yaml` and `aws-durable-shared-rest.yaml`) add an optional `SharedCircuitTable` parameter mapped via `AwsDurableDeploymentConfigSourceFactory` to `pipeline.resilience.shared.dynamo-table`.

## Rationale

Consolidating reactive outage protection and proactive maintenance suspension into `SharedCircuitStateStore` guarantees one deferral mechanism, one `WAIT_RETRY` durability path, and atomic mutual exclusion against `HALF_OPEN` probes. Checking holds before `claimLease` prevents continuous intake from polluting `RUNNING` lease counts, while enforcing the `heldAt + maxStateStaleness + drainClockSkewMargin` propagation fence ensures drain observation remains mathematically honest despite bounded-staleness `CLOSED` caching.

## Consequences

- Zero compiler, `pipeline.tpl`, or `pipeline.yaml` changes are required; proactive maintenance holds remain an operational runtime capability.
- `HELD` expiry reconciles cleanly to `CLOSED` (Option A) so policy-free administrative reads remain consistent with policy-checked reads; if a dependency is still impaired after an operator crash, reactive `failureThreshold` re-opens the circuit normally.
- Executions in `REMOTE_OUTCOME_UNKNOWN` (whether they entered that state before or during a hold) are no longer `RUNNING` in `ExecutionStateStore`, and `RUNNING` executions whose leases have expired are tracked separately in `expiredLeaseExecutions`; callers must verify `expiredLeaseExecutions == 0` (or confirm expired-lease workers have stopped) and confirm that every unresolved remote worker can no longer produce downstream effects (for example, by waiting past worker timeout or confirming that the invocation has completed or been cancelled) before beginning cutover.
- Every contract, SPI, store, and wire operation stays strictly Cloud-agnostic with no hosted-platform or billing concepts in OSS repositories.
