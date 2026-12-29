# AWS Lambda SnapStart (Operate)

This page covers operational guidance for running TPF applications on AWS Lambda with SnapStart.

## Quarkus SnapStart Support

With Quarkus Lambda applications, SnapStart support is included by the Quarkus Lambda stack and enabled by default.

Relevant keys:

- `quarkus.snapstart.enabled` (current)
- `quarkus.snapstart.enable` (deprecated alias)

Disable only when you explicitly need to:

```properties
quarkus.snapstart.enable=false
```

## JVM Startup Tuning

For SnapStart, Quarkus recommends tiered compilation configuration via environment variable:

```bash
JAVA_TOOL_OPTIONS="-XX:+TieredCompilation -XX:TieredStopAtLevel=1"
```

This setting can also be useful for regular (non-SnapStart) Lambda functions with cold-start sensitivity.

### Java 25 and `--add-opens`

Under `quarkus-bom 4.0.1`, `jboss-threads 3.9.2` accesses `java.base/java.lang` reflectively inside `ThreadLocalResettingRunnable`. On AWS Lambda's managed `java25` runtime, the pinned-worker and shared-rest CloudFormation templates set:

```bash
JAVA_TOOL_OPTIONS="--add-opens=java.base/java.lang=ALL-UNNAMED"
```

When combining the optional tiered-compilation tuning flags above with the Java 25 opening, put all required flags in a single `JAVA_TOOL_OPTIONS` value so neither overrides the other:

```bash
JAVA_TOOL_OPTIONS="-XX:+TieredCompilation -XX:TieredStopAtLevel=1 --add-opens=java.base/java.lang=ALL-UNNAMED"
```

Use the `=` form: the JVM rejects a space-separated `--add-opens` inside `JAVA_TOOL_OPTIONS`. This flag disables Java 25's built-in Project Leyden AOT cache, which logs a mismatch warning during init, but it is compatible with SnapStart because SnapStart restores the post-init JVM snapshot instead of booting from the AOT cache. Once upstream `jboss-threads` / Quarkus stops requiring the opening on Java 25, the flag can be removed.

## Pre-Snapshot Hygiene and Secret Handling

SnapStart takes a snapshot of the initialised JVM after published-version `INIT` and `CRaC` `beforeCheckpoint` hooks complete. Any open socket, background poller, or secret material held in memory at checkpoint time becomes stale or duplicated across restored microVMs.

```mermaid
flowchart LR
    INIT["INIT (publish version)"] --> PRIME["Prime Quarkus + TLS classes"]
    PRIME --> CLEAR1["Clear cached SSM query-signing key"]
    CLEAR1 --> SNAP["SnapStart snapshot"]
    SNAP --> RESTORE["Restore microVM (CRaC afterRestore)"]
    RESTORE --> CLEAR2["Ensure fresh post-restore credentials"]
    CLEAR2 --> REQ["First request loads query-signing key + opens lazy DB socket"]
```

- **Read-only query hosts (`pipeline.host.read-only=true`)**: `AwsDurableBoundedWorkerStreamHandler` primes `Quarkus.manualStart()` and Netty's `SslContext` classes during `INIT` / `beforeCheckpoint` (without opening network sockets) so framework bootstrap does not delay the first post-restore request. When `AWS_LAMBDA_INITIALIZATION_TYPE=snap-start`, `AwsDurablePinnedWorkerConfigSourceFactory` validates `TPF_AWS_QUERY_SIGNING_PARAMETER_ARN` and version without fetching the secret before checkpoint; `AwsReadQueryRequestGuardFilter` resolves the `SECURE_STRING` lazily on the first post-restore verified call with bounded timeouts (`15s` API call / `5s` attempt), and `beforeCheckpoint` / `afterRestore` zero cached bytes and close any lazy SSM client.
- **Pinned workers (`pipeline.host.read-only=false`)**: `aws-durable-pinned-worker.yaml` enables `SnapStart: ApplyOn: PublishedVersions` on `WorkerFunction` for `java21` and `java25` (keeping alias, Function URL, and async invoke config on published versions rather than `$LATEST`). Built-in SQS pollers skip startup when `PIPELINE_ORCHESTRATOR_PROCESS_LOOPS_DISABLED=true`.
- **Application `@Startup` hooks and DDL**: Keep custom `@Startup` / `StartupEvent` observers free of eager outbound sockets, credential fetches, and long-lived connections. Avoid enabling automatic schema creation (`persistence.schema.auto-create`) during snapshot publish on non-read-only workers; `SnapshotSchemaBootstrapper` skips automatically when `pipeline.host.read-only=true`. See [Persistence (Development)](/develop/persistence) for schema lifecycle guidance.

## Recommended Operational Checks

1. Verify Lambda runtime, memory, and timeout match your pipeline latency profile.
2. Track cold-start init, SnapStart restore duration, and first-request handler duration separately from warm request duration.
3. Confirm in CloudWatch that Quarkus startup and `io.netty.handler.ssl.SslContext` initialisation complete during `INIT` rather than after `START` on read-only hosts.
4. Validate tracing/metrics exporters under constrained Lambda memory sizes.
5. Keep native and JVM deployment lanes in CI for regression coverage.

## Tracing on Lambda

For AWS X-Ray integration on Quarkus Lambda:

- add `io.quarkus:quarkus-amazon-lambda-xray`

Then configure tracing/export settings according to your observability topology.

## Related Docs

- [Tracing](/operate/observability/tracing)
- [AWS Lambda Platform (Development)](/deploy/aws-lambda)
- [Configuration (Overview)](/develop/configuration/)
