# Operator Runbook

This runbook is for operating and debugging pipelines that execute operator methods.

## Terminology

- `lane` (alias: `command path`): a reproducible build/test/run sequence for one execution mode or scope.
- `parked item`: an item that exhausted configured retries or was classified as non-retryable and moved out of the hot path.
- `parking queue` (or parking area): the operational store/queue where parked items are retained for triage and replay.

## CI-Equivalent Execution Commands

Use the same command families used in validation lanes (command paths):

```bash
# Whole repository verification
./mvnw verify

# Framework-only verification
./mvnw -f framework/pom.xml verify
```

Optional reference-system commands below run from the standalone
[`pipelineframework-reference-implementations`](https://github.com/The-Pipeline-Framework/pipelineframework-reference-implementations)
repository root:

```bash
./mvnw -f search/pom.xml -pl orchestrator-svc -am \
  -Dtpf.build.platform=FUNCTION \
  -Dtpf.build.transport=REST \
  -Dtpf.build.rest.naming.strategy=RESOURCEFUL \
  -DskipTests compile
```

TPFGo reference command paths in that repository:

```bash
# Lineage determinism checks (runtime focus)
./mvnw -f framework/pom.xml -pl runtime -Dtest=FunctionTransportAdaptersTest test

# Parity checks (FUNCTION local/remote routing)
./mvnw -f framework/pom.xml -pl runtime -Dtest=FunctionTransportContextTest,InvocationModeRoutingParityTest test

# Checkout checkpoint-handoff flow
./mvnw -f checkout/pom.xml \
  -pl tpfgo-e2e-tests \
  -am \
  -Dtest=NoMatchingUnitTest \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dit.test=TpfgoCheckpointFlowIT \
  -Dfailsafe.failIfNoSpecifiedTests=false \
  verify

# Branching lane reliability checks
./mvnw -f search/common/pom.xml install -DskipTests
./mvnw -f search/index-document-svc/pom.xml -Dtest=ProcessIndexDocumentServiceReliabilityTest test
```

## Run Modes and Command Paths

### Compute/REST mode

- Build transport and platform defaults from `pipeline.tpl` or `pipeline.yaml` (the pipeline contract, typically at the repo root or a service `config/` directory; see [Configuration](/develop/configuration/)).
- Use module-local Quarkus run/test commands for step services and orchestrator.
- Expect generated REST handlers/resources for configured steps.

### Function/REST mode

- Build with:
  - `-Dtpf.build.platform=FUNCTION`
  - `-Dtpf.build.transport=REST`
  - `-Dtpf.build.rest.naming.strategy=RESOURCEFUL`
- Validate handler path with `LambdaMockEventServerSmokeTest`.

## Signals to Watch

### Health

- Quarkus health endpoints (`/q/health`) for service readiness/liveness.
- Generated handler/resource availability in startup logs.

### Metrics and logs

- Step latency trends around fan-out and fan-in boundaries.
- Error-rate spikes grouped by service/step.
- Retry exhaustion and parking events (for example, index reducer parking logs).
- Backpressure symptoms: sustained queue growth or long tail latency in streaming/reduction steps.

### Build artifact integrity

- Confirm `META-INF/pipeline/*` metadata exists in built artifacts.
- Validate generated handlers/adapters are present in expected module outputs.

## Recovery Playbook

### Queue-Async execution triage (`QUEUE_ASYNC`)

Use this flow when orchestrator async executions stall or fail:

1. Check execution status via transport-native status API (`/executions/{id}` or `GetExecutionStatus`).
2. Confirm whether status is `WAIT_RETRY`, `FAILED`, or `DLQ`.
3. Inspect latest retry attempt and error classification.
4. If execution is due but not progressing, verify sweeper activity and dispatcher health.
5. Re-drive only after validating idempotency at downstream operator boundaries.

Fast triage checklist:

1. Confirm provider wiring (`state-provider`, `dispatcher-provider`) and queue URL at runtime.
2. Confirm backlog behavior (queue age/depth) versus execution status progression.
3. Check whether failures are stale-commit races (expected/no-op) or true terminal failures.
4. Check lease expiration/takeover behavior before forcing manual replay.

### Retry exhaustion

1. Identify the failing step and failure type (transient vs non-retryable).
2. Confirm whether the failure is dependency/systemic or payload/data specific.
3. If systemic: stabilise dependency first, then replay.
4. If data-specific: isolate failing payloads and route to item reject sink for single-item/data-level failures, or to execution DLQ for job/task-level or systemic execution failures.

### Checkpoint Publication Backlog and Handoff Failures

1. Treat checkpoint publication backlog as pre-execution pressure: work has not yet been admitted into downstream orchestration.
2. Separate publication rejects and downstream admission failures from execution DLQ and item reject sink incidents.
3. For checkpoint publication incidents, check downstream async ingress health, duplicate-suppression counters, and handoff latency before replaying anything.
4. Use application- or broker-owned replay controls when re-driving published work; the framework does not provide a generic re-drive consumer.

### Execution DLQ Re-drive Guidance

1. Use `POST /tpf/admin/tenants/{tenantId}/executions/{executionId}/redrive` for single execution re-drive.
2. Treat the operation as at-least-once: downstream side effects must be protected by stable idempotency keys.
3. Use `expectedVersion` when operating from an observed status response so stale operator decisions fail closed.
4. Set `allowFailed=true` only when intentionally re-driving a terminal `FAILED` execution before the DLQ status.
5. DLQ messages are triage evidence; the durable execution record is the source of re-drive truth.
6. Re-drive in bounded execution batches and keep ordering by execution context when required by downstream side effects.

### Successful Command Reissue Guidance

1. Use `REISSUE_COMMAND` only when a second external effect is the intended business action, not as
   a repair shortcut for an ambiguous or in-flight provider result.
2. Confirm that both the durable execution and the exact target Command effect are `SUCCEEDED`.
3. Submit the observed `expectedVersion`, exact `targetCommandId`, a nonblank audit `reason`, and
   `allowFailed=false`; stale or competing decisions fail with a conflict.
4. Treat the returned `intent` and `targetCommandId` as the accepted authorization summary. Retain
   the reason with the incident or customer request that justified the second occurrence.
5. Do not use reissue for `FAILED`, `DLQ`, `AMBIGUOUS`, `USER_ACTION_REQUIRED`, `PENDING`, or
   `DISPATCHING` effects. Reconcile or resolve those states through their own operational path.
6. Monitor `tpf.command.effect.admission.total` by `tpf.command.admission`; `replay`, `retry`, and
   `reissue` are separate admissions.

### Item Reject Re-drive Guidance

1. Treat item reject entries as at-least-once replays of item-level processing failures.
2. Preserve the originating execution and step identity; attach transition identity when available.
3. Re-drive with smaller batch sizes than execution DLQ replays, because payload skew and poison records are more common at item level.
4. Validate item-level dedupe/idempotency controls before replay and monitor item reject throughput, duplicate suppression, and repeated-fingerprint rates.

Current boundary:

1. TPF does not provide a built-in generic re-drive consumer that reads item-reject SQS messages and re-submits directly to orchestrator async endpoints.
2. Default reject envelopes are metadata-only (`pipeline.item-reject.include-payload=false`), so queue entries are often insufficient to reconstruct full replay input.
3. Item reject re-drive is application-owned by design and should follow domain-specific replay procedures.
4. Checkpoint publication replay ownership is application- or broker-operated; the framework stops at orchestrator-owned handoff admission.

Example (CSV payments style):

1. Export rejected records from sink evidence and source systems.
2. Build an ad-hoc CSV containing corrected rows.
3. Place the file in the pipeline input folder.
4. Let the normal ingestion path process that file as a controlled re-drive batch.

Recommended transition identity:

1. `executionId:stepIndex:attempt`
2. Propagate it through transport headers/metadata when replaying manually.

### Parking growth

1. Alert on sustained growth in parked failures for the same step.
2. Correlate parked entries with a specific dependency, payload signature, or rollout.
3. Mitigate by rollback/config correction, then replay parked items in controlled batches.

### Timeout pressure

1. Identify whether timeout is upstream IO, operator logic, or downstream persistence.
2. Validate traffic and payload size changes at the same timestamp.
3. Reduce load and/or increase capacity first; only then tune retry/backoff/timeout controls.

## Material Environment and Config Inputs

Only include keys that change behaviour materially:

- `tpf.function.invocation.mode`: controls local vs remote function invoke routing behaviour; invalid values fail fast with an explicit error (no silent fallback).
  - Misconfigured values now fail at startup/validation time. Verify `tpf.function.invocation.mode` against supported modes (`LOCAL`, `REMOTE`) before deployment.
- `pipeline.platform`: selects platform generation mode (For example `FUNCTION`).
- `pipeline.transport`: selects transport generation mode (for example `REST`).
- `pipeline.rest.naming.strategy`: affects generated REST naming and route conventions.
- `quarkus.lambda.handler`: selects explicit lambda handler entrypoint when multiple handlers exist.

## Intentional Limitations (Current)

- Unary operator invocation is the primary supported execution path.
- gRPC delegated/operator paths require descriptors and mapper-compatible bindings.
- No implicit mapper conversion by default; fallback behaviour is configuration-driven.
- Operational controls are service-specific; there is no single global operator circuit-breaker switch.

## Related

- [Operator Troubleshooting Matrix](/operate/operators-troubleshooting)
- [Operator Build Troubleshooting](/develop/operators-build-troubleshooting)
- [Error Handling and Recovery](/operate/error-handling)
- [Observability](/operate/observability/)
