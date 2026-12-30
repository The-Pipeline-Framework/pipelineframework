# Operate Circuit Protection

Circuit protection prevents a TPF-managed dependency invocation from starting when that dependency is unhealthy or explicitly held for planned maintenance. It is an operational runtime boundary, not a business-step API, and it does not wrap outbound calls hidden inside application code.

## Reactive Outage Protection vs Proactive Maintenance Holds

TPF uses one shared circuit authority (`SharedCircuitStateStore`) for both unplanned outages and planned cutovers, with distinct triggers and behaviour:

| Mode | Circuit states | How it triggers | Half-open probes | Typical use |
| --- | --- | --- | --- | --- |
| **Reactive protection** | `CLOSED` → `OPEN` → `HALF_OPEN` | **Automatic** after live health failures reach `failure-threshold`. | **Enabled** after `open-duration` to detect recovery. | Unplanned dependency outages or unexpected database failovers. |
| **Proactive maintenance hold** | `HELD` → `CLOSED` | **Explicit caller request** (`PLACE_MAINTENANCE_HOLD` / `RELEASE_MAINTENANCE_HOLD`). Never activates automatically. | **Strictly suppressed** until explicit release or fail-safe lease expiry. | Planned cutovers (30–60s PostgreSQL major-version upgrades, replication switchovers, credential rotations) while the current primary is still healthy. |

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN : Reactive health failures >= threshold
    OPEN --> HALF_OPEN : open-duration elapsed
    HALF_OPEN --> CLOSED : Probe succeeds
    HALF_OPEN --> OPEN : Probe fails
    CLOSED --> HELD : Explicit PLACE_MAINTENANCE_HOLD
    OPEN --> HELD : Explicit PLACE_MAINTENANCE_HOLD
    HALF_OPEN --> HELD : Explicit PLACE_MAINTENANCE_HOLD
    HELD --> CLOSED : Explicit RELEASE_MAINTENANCE_HOLD or fail-safe TTL expires
```

Proactive `HELD` **does not kick in automatically on its own**, and it **does not require a manual calendar maintenance window** managed by application operators:

- **Automated cutovers:** Upgrade, switchover, or credential-rotation automation calls `PLACE_MAINTENANCE_HOLD` with an initial `ttl` covering drain plus cutover (strictly above `max-state-staleness + drain-clock-skew-margin`) → polls `READ_MAINTENANCE_HOLD` until `drained == true` (aborting if `status != HELD`) → confirms `expiredLeaseExecutions == 0` (or that any expired-lease `RUNNING` workers have stopped) and that no execution in `REMOTE_OUTCOME_UNKNOWN` (whether entered before or during the hold) can still write → runs the cutover while renewing the same `holdId` if needed (aborting or postponing if renewal fails or the hold expires) → calls `RELEASE_MAINTENANCE_HOLD`. Execution intake stays open (`202 Accepted` / `WAIT_RETRY`) throughout.
- **Self-hosted runbooks:** An operator or migration script invokes the same three operations directly through `PipelineControlPlane`, `AwsDurableOperation`, or the bearer-authenticated admin endpoint (`/tpf/admin/tenants/{tenantId}/maintenance/holds`).

## Scope And Runtime Capability

`LOCAL_PROCESS` stores health in one runtime process. It is useful for isolated or cost-sensitive boundaries, but replicas can disagree about state and its `notBefore` hint is not a durable cross-replica deferral signal. Proactive maintenance holds require `SHARED_DEPENDENCY`.

`SHARED_DEPENDENCY` uses one configured DynamoDB table in one AWS Region. It coordinates reactive transitions, half-open probe leases, and proactive maintenance holds across participating replicas using conditional `PutItem` writes. `CLOSED` admission uses a fresh local cache, so shared protection is not linearisable fleet-wide admission: a replica can admit from a fresh `CLOSED` snapshot until `max-state-staleness` expires. It does not provide global-table or cross-region coherence.

The deployment selects `pipeline.resilience.default-circuit-scope`; advanced boundary overrides may choose a compatible different scope. Shared selection requires:

```properties
pipeline.resilience.default-circuit-scope=SHARED_DEPENDENCY
pipeline.resilience.shared.dynamo-table=tpf_shared_circuits
pipeline.resilience.shared.max-state-staleness=PT1S
pipeline.resilience.shared.backend-retry-delay=PT1S
pipeline.resilience.shared.maintenance-retry-delay=PT3S
pipeline.resilience.shared.max-maintenance-hold-ttl=PT5M
pipeline.resilience.shared.drain-clock-skew-margin=PT0.5S
```

If the shared authority is unavailable, a fresh `CLOSED` cache can be used only until it expires. Afterwards the circuit rejects as protection unavailable; it never silently degrades to local protection. Similarly, when a cached `HELD` snapshot reaches `expiresAt`, the breaker always re-reads authoritatively so a renewed hold can never leak a call, failing closed if the store is unreachable.

## Proactive Hold, Drain Barrier, And Safe Release

```mermaid
sequenceDiagram
    participant Caller as "Cutover Automation / Operator"
    participant CP as "PipelineControlPlane"
    participant Store as "SharedCircuitStateStore"
    participant Exec as "ExecutionStateStore"

    Caller->>CP: PLACE_MAINTENANCE_HOLD (holdId, ttl)
    CP->>Store: Conditional PutItem (status = HELD, heldAt, expiresAt)
    CP->>Exec: Observe in-flight RUNNING leases
    CP-->>Caller: drained = false (cache fence pending / in-flight > 0)

    loop Until drained == true (abort if status != HELD)
        Caller->>CP: READ_MAINTENANCE_HOLD
        CP->>Store: Authoritative readState
        CP->>Exec: Consistent Query (active RUNNING leases)
        CP-->>Caller: drained = (held && now >= heldAt + staleness + skew && active == 0)
    end

    Note over Caller: Confirm expiredLeaseExecutions == 0 and no REMOTE_OUTCOME_UNKNOWN worker can write, keep hold active (renew if needed), then run cutover
    Caller->>CP: RELEASE_MAINTENANCE_HOLD (expectedHoldId)
    CP->>Store: Conditional PutItem (HELD -> CLOSED)
    CP-->>Caller: status = CLOSED (parked WAIT_RETRY becomes eligible on release)
```

Key operational guarantees:

- **Fail-safe lease, not rigid downtime:** `ttl` / `expiresAt` bounds recovery if the caller crashes before releasing. Normal workflows keep the hold active across the cutover (renewing with the same `holdId` within the cumulative ceiling if needed, and aborting or postponing cutover if renewal fails or the hold expires) and release explicitly as soon as cutover finishes. Once released, deferred `WAIT_RETRY` executions become due according to `maintenance-retry-delay` (default `PT3S` with up to 25% bounded jitter, stepping up toward `15s` under prolonged holds) rather than waiting for `expiresAt`; actual resumption depends on delayed queue delivery or the next periodic due-work sweep, paced by `sweepLimit`, worker `max-in-flight`, and tenant concurrency quotas.
- **No `RUNNING` lease flicker or TOCTOU write leaks under live intake:** Durable intake stays open during a hold. New arrivals are parked directly into `WAIT_RETRY` (`errorCode = "circuit_maintenance_hold"`) before claiming a `RUNNING` lease—preserving `attempt = 0`, emitting zero DLQ entries, and recording zero step executions—and a second post-claim barrier right before worker execution stops new executions from writing after `drained == true` (without consuming a transition step). It does not cover an execution already running when its lease expires; check `expiredLeaseExecutions` separately before cutover.
- **Honest drain barrier:** `drained` becomes `true` only when the hold stays active with the same `holdId` across the in-flight check, the cross-replica cache propagation fence (`heldAt + max-state-staleness + drain-clock-skew-margin`, anchored no earlier than the committed hold write) has elapsed, and zero unexpired `RUNNING` execution leases remain for the held scope. `PLACE_MAINTENANCE_HOLD` rejects holds whose `ttl` is less than or equal to the cache propagation fence so every accepted hold can reach `drained == true`; drain polling loops should still abort if `status != HELD`. Because `drained` counts only unexpired `RUNNING` leases, also verify `expiredLeaseExecutions == 0` (or confirm expired-lease workers have stopped) and confirm that every execution in `REMOTE_OUTCOME_UNKNOWN`—whether it entered that state before or during the hold—can no longer produce downstream effects (for example, by waiting past worker timeout or confirming that the invocation has completed or been cancelled) before starting cutover rather than relying on `drained == true` alone.
- **Scoped multi-tenant isolation:** On shared multi-tenant coordinators (`registered-rest`), holding `(tenantId, pipelineId)` targets `execution:<tenantId>:<pipelineId>` and isolates maintenance to that pipeline without pausing unrelated tenants. Periodic sweeps exclude actively held circuit identities before applying the sweep limit so a held tenant's backlog never starves unrelated tenants.
- **Deferral-budget guardrail:** `PLACE_MAINTENANCE_HOLD` fails closed if `pipeline.orchestrator.max-circuit-deferral` is unset or not strictly greater than the requested hold `ttl`, and renewals enforce the cumulative duration ceiling from the original `heldAt` timestamp. While a proactive maintenance hold is active, maintenance deferrals (`circuit_maintenance_hold`) never trigger terminal `circuit_deferral_exhausted` DLQ failure—even for executions that were already deferred by an ordinary reactive open circuit before the hold began—while ordinary reactive circuit deferrals preserve their finite `max-circuit-deferral` guardrail.

## Rejections And Durable Work

`CIRCUIT_OPEN` means no remote call was attempted. For reactive `OPEN` and saturated `HALF_OPEN`, `notBefore` is a lower-bound scheduling hint, not a reservation. For proactive `HELD`, `notBefore` is capped at `min(expiresAt, now + maintenance-retry-delay + jitter)` (up to 25% bounded jitter, strictly `<= expiresAt`).

For shared queue-async transition-worker dispatch, TPF persists a circuit deferral without consuming the remote-attempt counter and without bulk-parking unrelated executions. Configure a finite lifetime comfortably larger than your maximum planned hold TTL:

```properties
pipeline.orchestrator.max-circuit-deferral=PT15M
```

When that lifetime is exhausted, TPF terminally fails the execution with `circuit_deferral_exhausted`. Maintenance holds (`circuit_maintenance_hold`) and protection-unavailable deferrals (`circuit_protection_unavailable`) retain their distinct error codes.

## Signals And Response

Use these metrics with dependency latency, timeout, and availability signals:

| Metric | Meaning |
| --- | --- |
| `tpf.circuit.admissions` | Permitted or rejected admission, tagged with circuit identity, scope, policy source, and `tpf.circuit.reason` (`reactive_open`, `half_open_saturated`, `maintenance_hold`). |
| `tpf.circuit.transitions` | Circuit state transitions by identity and scope (including `CLOSED_TO_HELD`, `OPEN_TO_HELD`, `HALF_OPEN_TO_HELD`, and `HELD_TO_CLOSED`). |
| `tpf.transport.boundary.circuit.rejections` | Transport-boundary calls rejected before supplier invocation. |

If a circuit remains open, first check whether an active `HELD` maintenance lease exists (`READ_MAINTENANCE_HOLD`) before treating it as an unplanned dependency outage. For reactive `OPEN` states, inspect dependency availability and recent timeout/unavailable/remote-server failures rather than lowering thresholds. Confirm that the configured scope matches the topology, that the shared DynamoDB table is reachable when required, and that half-open probe lease duration covers the invocation timeout.

Tune threshold and timing from observed dependency behaviour and recovery objectives; TPF provides guardrails, not named resilience strategies. See [Execution Safety](/architecture/execution-safety), [ADR-0107](/decisions/0107-shared-circuits-own-proactive-maintenance-holds), and [All Settings](/develop/configuration/all-settings#circuit-protection).
