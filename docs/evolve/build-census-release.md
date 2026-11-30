# Build census release checklist

Implementation ownership and privacy boundaries are fixed by
[ADR-0088](/decisions/0088-build-census-is-compiler-owned). The compiler, contracts
metadata, collector, and static dashboard implementation are merged, while public
reporting and statistics publication remain disabled by release gates: the compiler
defaults to `tpf.census.release=false` (local preview only), and the collector keeps
`INGESTION_ENABLED=false`, `PUBLIC_STATISTICS_ENABLED=false`, an empty
`PUBLIC_WEEKLY_FIRST_MONDAY`, `workers_dev=false`, no production route, and a
placeholder D1 binding. These are release gates, not user configuration switches.

Operational tracking lives in the umbrella issue
([`pipelineframework#992`](https://github.com/The-Pipeline-Framework/pipelineframework/issues/992)),
the collector rollout issue
([`pipelineframework-census#4`](https://github.com/The-Pipeline-Framework/pipelineframework-census/issues/4)),
and the documentation and first-snapshot issue
([`pipelineframework#1132`](https://github.com/The-Pipeline-Framework/pipelineframework/issues/1132)).
For static dashboard export, deployment, and withdrawal procedures, see
[Publishing ecosystem usage](/evolve/ecosystem-usage-publication).

## Before live reporting

1. Confirm the named collector operator, privacy-request owner, and site operator.
   (The separate public `pipelineframework-census` repository and v1 protocol are
   already published.)
2. Approve and record the lawful basis for default-on storage and reporting,
   terminal-storage/ePrivacy treatment, processors and transfers, retention,
   edge IP and provider security logging, access restrictions, and deletion/restore
   procedures.
3. Provision the dedicated Worker, D1 database, rate limiter, and exact production
   route (`/api/census/v1/observations`). Configure `IP_RATE_KEY` as a secret, and
   verify account ownership, route isolation, and provider logging controls
   (including rejected requests).
4. Apply reviewed migrations `0001`–`0004` and exercise ingestion, quotas, expiry,
   suppression, privacy deletion, restore cleanup, and rollback using synthetic
   events. Publish schema, selection rules, retention, and operator contact details.
5. Run an explicitly agreed pilot through the supported Maven 3.9 / JDK 21+
   (Linux/macOS) core extension path (`.mvn/extensions.xml`). Measure retained
   identity, receipt rate, host/platform scope, offline outbox behaviour, sender
   termination and recovery, and build overhead against representative applications.
6. Release default-on only after those approvals, coordinating collector activation
   with an approved immutable compiler release. Verify the actual packaged artefact's
   embedded public-release gate (`TPF_CENSUS_PUBLIC_RELEASE_APPROVED=true` during
   tagged release), current dependency versions, and release-time compatibility
   evidence. Keep opt-out and local preview documented.
7. **First-publication gate (owner decision, 30 November 2026):** Publish the first
   public snapshot on `/ecosystem/usage` after the **first complete eligible UTC
   week** covered by approved collection — Monday to Sunday UTC, closing Tuesday at
   00:00 UTC (`PUBLIC_WEEKLY_FIRST_MONDAY`), with at least 20 distinct contributing
   installations — following [Publishing ecosystem usage](/evolve/ecosystem-usage-publication).
   This replaces the earlier complete-calendar-month wait. Keep monthly marginals
   private while weekly snapshots are published unless overlapping granularities
   pass a separate disclosure review.

## Compatibility and follow-up

Keep v1 available when introducing another schema. Do not reinterpret fields or
remotely expand collection. Catalogue, provider, representation, and Block IDs
require a separately reviewed allowlist and schema version; private IDs collapse to
`other`. Execution hints and compiler-owned persistence/cache declarations may follow
when authoritative. Compensation and runtime-selected `QUEUE_ASYNC` remain excluded.
The website must consume only approved public aggregate exports.

The collector runbook owns retention (including provider recovery history), deletion
requests, restore reapplication, rate-key rotation, access review, and privacy
incident handling. The scheduled job runs daily at 03:17 UTC, expiring data older
than 90 days before aggregation, and enforces a 5,000-observation weekly processing
limit so oversized weeks stay missing for operator review. Record pilot measurements
and legal/operator approvals in the collector rollout issue and runbook before
removing release gates.

## Merged implementation and historical verification

The initial census and ecosystem-usage implementation merged across four repositories:

- Compiler outbox and Maven core extension:
  [`pipelineframework-compiler#54`](https://github.com/The-Pipeline-Framework/pipelineframework-compiler/pull/54)
  (`b463a56a2a629eb21bf252b342c3a3cfaef9d180`)
- Contracts packaged API version metadata:
  [`pipelineframework-contracts#58`](https://github.com/The-Pipeline-Framework/pipelineframework-contracts/pull/58)
  (`6d5e803d42bb549b3b612cf50ddf7f65f0b4155f`, squash-merged)
- Collector ingestion, privacy deletion, and weekly export:
  [`pipelineframework-census#1`](https://github.com/The-Pipeline-Framework/pipelineframework-census/pull/1)
  and [`pipelineframework-census#2`](https://github.com/The-Pipeline-Framework/pipelineframework-census/pull/2)
  (`be29b3d3047d450c4302100a2ced5900e687a814`)
- Site documentation and static usage dashboard:
  [`pipelineframework#1087`](https://github.com/The-Pipeline-Framework/pipelineframework/pull/1087)
  (`e7734fc4cde6892f6aaf3f69991f55e7a8d63e2e`) and
  [`pipelineframework#1088`](https://github.com/The-Pipeline-Framework/pipelineframework/pull/1088)
  (`f4b18cdb1fc3b371b79451ba7ace99bb40af4e28`)

The protocol copies in compiler and collector compare byte for byte, and the
collector accepts a Java-produced fixture.

| Obligation | Historical merge-time evidence and limit |
| --- | --- |
| Successful logical application only | `CensusCompilationTest` runs the production processor, distinguishes application, service, and invalid compilations, and inspects custom packaged output. Only the orchestrator-generating module emits a candidate; the CLI consumes releases and has no build observation path. |
| Coarse logical counts and excluded data | `CensusAcceptanceTest` parses V3, imports real Block packages, links reused and recursive definitions, tests canonical type and feature bands, and verifies invariance under layouts, generated role copies, and renamed private values. This is logical-model evidence, not a live deployment across every layout. |
| Retained identity, versions, and deduplication | State tests and separate compiler JVMs cover identity retention, competing first use, weekly UTC renewal, change detection, and daily attempt bounds. Version reads are constrained to the JAR supplying `PipelineStep`; the contracts verify check rejects missing or mismatched packaged metadata, and a packaged-JAR probe returned `26.11.2-dev` for the new API JAR and `unknown` for an older API JAR despite conflicting classpath entries. |
| Durable outbox, Maven extension, and failure isolation | `CensusForkedJavacTest` exercises the packaged Maven core extension against a literal loopback collector: paired forked builds (`TPF_CENSUS_ENABLED` unset vs. `false`), independent post-session sender delivery, explicit preview preservation across Maven argument forms, a six-module `-T 4` parallel reactor whose next build delivers all six observations without recompiling after sender termination, and disposable CI creating no state. Queue/outbox bounds (64 pending, 8 per drain), 125 ms local flush, locked/corrupt state, redirects, local TLS failure, timeouts, and non-`204` responses are covered with local fixtures. On Apple silicon with JDK 21 and Maven 3.9.11, ten paired forked builds all delivered after exit with 19 ms median added Maven wall time, 184 ms paired p95, and 3.68 ms javac final-round p95. These are single-machine loopback fixture timings, not a live pilot approval. |
| Strict ingestion, retention, weekly export, and privacy | Collector main CI ([run 42706716540](https://github.com/The-Pipeline-Framework/pipelineframework-census/actions/runs/42706716540)) passed 19 tests and a Worker dry run covering strict schema validation, immutable deduplication, quotas, weekly/monthly materialisation, 20-installation threshold and full-dimension suppression, expiry before aggregation, local D1 privacy-deletion SQL, and `public-usage-v1` offline export validation. No provider deployment, live restore, or edge-log claim follows from local tests. |
| Cross-repository compatibility and site checks | Merge-time local compiler verification reached 1,064 tests; contracts reactor verify passed; coordinated historical `tpf/system-tests` passed ([run 42684959370](https://github.com/The-Pipeline-Framework/pipelineframework/actions/runs/42684959370)); and docs implementation CI passed ([run 42706610183](https://github.com/The-Pipeline-Framework/pipelineframework/actions/runs/42706610183)). |

These merge-time runs are historical evidence for the merged implementation, not
proof for a later release artefact or future activation. Before activating public
reporting on any release, verify the immutable published compiler JAR's release
marker and run current compatibility and collector checks against the actual release
candidates.

This evidence does not establish real-world delivery coverage across all developer
and CI hosts, live DNS/TLS failure behaviour, Windows or non-Maven frontend parity,
or Cloudflare account and provider privacy controls. Confirm those production
conditions during provisioning and the gated pilot.
