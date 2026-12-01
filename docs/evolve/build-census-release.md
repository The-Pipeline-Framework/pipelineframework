# Build census release checklist

Ownership and privacy boundaries are fixed by
[ADR-0088](/decisions/0088-build-census-is-compiler-owned). Developer configuration
lives in [Generated Artifacts](/develop/pipeline-compilation/generated-artifacts#build-census);
dashboard export and withdrawal procedures live in
[Publishing ecosystem usage](/evolve/ecosystem-usage-publication). Live rollout status
is tracked in [`pipelineframework-census#4`](https://github.com/The-Pipeline-Framework/pipelineframework-census/issues/4)
and [`pipelineframework#1132`](https://github.com/The-Pipeline-Framework/pipelineframework/issues/1132).

```mermaid
flowchart LR
    A[Governance & privacy approval] --> B[Collector verification]
    B --> C[Maven extension pilot]
    C --> D[Coordinated release activation]
    D --> E[First eligible weekly snapshot]
```

## Release gates

1. **Governance and privacy:** Record the named operator, privacy-request owner, site
   operator, lawful basis and ePrivacy assessment, processor terms, logging controls,
   and deletion/restore procedures before enabling live collection.
2. **Collector verification:** Provision the dedicated EU-jurisdiction D1 database,
   Worker, rate-limit secret, and exact `/api/census/v1/observations` route, then
   exercise ingestion, quotas, expiry, suppression, deletion, restore cleanup, and
   rollback with synthetic events while keeping production data clean.
3. **Maven pilot:** Run an agreed pilot through the Maven 3.9 / JDK 21+ (Linux/macOS)
   core extension path (`.mvn/extensions.xml`) and confirm retained identity, receipt
   rate, offline/CI recovery, and build overhead on representative applications.
4. **Coordinated activation:** Enable collector ingestion alongside an approved
   immutable compiler release whose packaged `META-INF/tpf/census-release.properties`
   embeds `public_reporting=true`. Verify the published artefact rather than inferring
   its gate from a tag or source POM.
5. **First public snapshot:** Publish the first snapshot on `/ecosystem/usage` after
   the first complete eligible UTC week covered by approved collection (Monday–Sunday
   UTC, closing Tuesday at 00:00 UTC, configured via `PUBLIC_WEEKLY_FIRST_MONDAY`)
   reaches at least 20 distinct contributing installations. Monthly marginals remain
   private while weekly snapshots are published unless overlapping granularities pass a
   separate disclosure review.

## Schema and operational boundaries

Keep schema v1 available when introducing a new version; do not reinterpret existing
fields or remotely expand collection. Future catalogue, provider, representation, or
Block tokens require a separately reviewed allowlist and schema version, with private
IDs collapsing to `other`. The collector's daily 03:17 UTC cron expires raw data older
than 90 days before aggregation and caps weekly reads at 5,000 observations so
oversized weeks stay missing for operator review. The website consumes only reviewed
public aggregate exports.
