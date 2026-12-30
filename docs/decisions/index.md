# Architectural Decisions

These records capture the durable choices that shape TPF. Each ADR answers one
coherent ownership question. Detailed design and authoring pages explain how to use
the resulting model; current source, compiler behaviour, tests, and current docs remain
authoritative for exact syntax and release support.

Follow a record's status and successor links before using it as an authoring rule.
Partially superseded decisions identify the clauses that still apply. Historical
records retain their published URLs and rationale so source references remain useful.

## Catalogue

[ADR-0068](./0068-main-consumes-active-snapshots.md) defines development snapshot defaults, merge-triggered
publication and the distinction from immutable test and release inputs.

| ADR | Decision |
| --- | --- |
| [0001](./0001-functional-core-and-explicit-dataflow.md) | Keep business transformations in a functional core and carry known facts explicitly. |
| [0002](./0002-compiler-owned-v3-type-model.md) | Make the compiler own v3 type, routing, and generated-contract semantics. |
| [0003](./0003-topology-cardinality-and-authored-units.md) | Choose topology and cardinality before Java service/operator shape. |
| [0004](./0004-nested-composition-and-bounded-recursion.md) | Compose pipelines as typed steps and express looping through bounded recursion. |
| [0005](./0005-query-is-external-observation.md) | Use Query only for genuinely new external observation. |
| [0006](./0006-command-owns-logical-effects.md) | Give Command and CommandEffectStore authority over logical external effects. |
| [0007](./0007-await-owns-durable-suspension.md) | Give Await transport-independent durable suspension semantics. |
| [0008](./0008-separate-state-and-replay-authorities.md) | Keep persistence, cache, capture, effects, Await, and execution state distinct. |
| [0009](./0009-payload-references-and-representations.md) | Carry large content by reference and separate canonical/local/durable/wire representations. |
| [0010](./0010-generated-boundaries-and-connectors.md) | Prefer compiler-generated boundaries and typed connectors over application glue. |
| [0011](./0011-runtime-deployment-configuration-and-telemetry.md) | Separate runtime layout, build topology, transport, configuration lifetime, and telemetry policy. |
| [0012](./0012-failure-recovery-and-handoff.md) | Keep business outcomes, item rejection, runtime recovery, effects, and handoff ownership distinct. |
| [0013](./0013-change-the-semantic-owner-boldly.md) | Change the owning abstraction coherently; impact determines rigor, not semantic placement. |
| [0014](./0014-remote-transition-outcome-uncertainty.md) | Keep remote caller timeout ambiguity under durable coordinator authority. |
| [0016](./0016-field-presence-nullability-and-compatibility.md) | Keep field presence and value nullability independent and classify evolution per compatibility surface. |
| [0017](./0017-structural-connector-execution-and-binding-serialization.md) | Declare blocking and serialized connector execution structurally and enforce serialization per binding and operation. |
| [0018](./0018-command-effects-use-immutable-durable-revisions.md) | Persist Command effect authority as immutable conditional revisions with lossless typed replay. |
| [0019](./0019-finite-streaming-query-reuses-one-to-many.md) | Express finite streaming Query through the existing ONE_TO_MANY runtime and deterministic child lineage. |
| [0020](./0020-query-capture-uses-immutable-durable-observation-revisions.md) | Persist Query observation authority as immutable conditional revisions with terminal streaming commit. |
| [0021](./0021-host-owned-connector-authentication.md) | Expose connector invocation semantics while leaving external authentication and credential resolution with the host. |
| [0022](./0022-hibernate-find-many-provider-strategy.md) | Preserve finite row streaming and declared total order in both Hibernate `find.many` providers. |
| [0023](./0023-hosted-llm-query-defaults-to-reactive-client.md) | Default hosted LLM Query to non-blocking provider I/O while retaining an explicit blocking implementation. |
| [0025](./0025-command-reissue-uses-occurrence-identity.md) | Give intentional Command reissue a new provider occurrence identity without weakening replay safety. |
| [0026](./0026-llm-clarification-is-inert-protocol-data.md) | Treat an LLM request for human information as inert typed protocol data. |
| [0027](./0027-mcp-imports-pinned-connector-operations.md) | Import selected MCP tools as pinned Connector operations without making MCP an Agent authority or runtime. |
| [0028](./0028-block-connector-capabilities-are-application-bound.md) | Bind imported Block Query and Command requirements to application-owned connector authority at compilation. |
| [0029](./0029-graphql-operations-are-application-pinned.md) | Execute only application-pinned GraphQL operations through ordinary Query and Command authority. |
| [0030](./0030-optional-host-connection-lifecycle.md) | Reuse host-platform authorization and bridge durable connection lifetime behind the existing host resolver. |
| [0031](./0031-canonical-constraints-own-value-and-collection-semantics.md) | Make canonical v3 own allowed scalar sets and repeated-field cardinality constraints. |
| [0032](./0032-application-bound-callable-capabilities-in-packaged-blocks.md) | Link packaged callable catalogues, trusted projections, and dynamic Query/Command dispatch without transferring application authority. |
| [0033](./0033-graphql-agent-packages-semantics-not-authority.md) | Package a bounded GraphQL-aware agent loop while leaving persisted operations and Command authority with the application. |
| [0034](./0034-pinned-http-operations-execute-as-ordinary-connector-capabilities.md) | Execute immutable HTTP operation pins through ordinary Connector Query and Command support. |
| [0035](./0035-openapi-imports-release-pinned-capabilities-not-authority.md) | Import selected OpenAPI operations as release-pinned capabilities without importing external authority. |
| [0036](./0036-await-is-orthogonal-deferred-completion.md) | Model Await as deferred completion on an ordinary operation, not as an operation kind. |
| [0037](./0037-command-deferred-completion-joins-effect-and-callback.md) | Join ordinary Command dispatch with correlated completion before advancing the pipeline. |
| [0038](./0038-openapi-callbacks-are-pinned-connector-completion-contracts.md) | Import OpenAPI callbacks as pinned Command completion contracts with application-owned endpoint and authentication authority. |
| [0039](./0039-api-owns-authored-compiler-discovery-surfaces.md) | Keep authored compiler discovery surfaces in the framework-neutral API and normalize them through one compiler semantic model. |
| [0040](./0040-portable-connector-contracts.md) | Keep provider-neutral connector contracts on runtime-core and semantic-model, outside runtime and platform integrations. |
| [0041](./0041-customer-runtime-api-and-portable-blocks.md) | Keep customer-authored reactive APIs and portable Blocks outside runtime and platform integrations. |
| [0042](./0042-shared-canonical-pipeline-serialization.md) | Share one framework-neutral canonical pipeline serialization policy across build hosts, customer code, runtimes, and workers. |
| [0043](./0043-portable-runtime-provider-spi.md) | Keep reactive provider and authored boundary contracts outside runtime implementations and platform integrations. |
| [0044](./0044-durable-effect-and-await-stores-are-portable-runtime-spi.md) | Keep durable Command effect and Await store contracts outside runtime implementations and platform integrations. |
| [0045](./0045-query-capture-store-is-portable-runtime-spi.md) | Keep Query capture store contracts portable while the runtime codec owns durable event serialization. |
| [0046](./0046-execution-state-store-is-portable-runtime-spi.md) | Keep durable execution state contracts portable while runtime hosts own provider configuration and implementations. |
| [0047](./0047-transition-requests-are-shared-runtime-protocol.md) | Keep transition request and payload contracts shared while runtime hosts own transport and worker implementations. |
| [0048](./0048-quarkus-hosts-generated-grpc-adapters.md) | Publish portable protobuf schemas while Quarkus owns generation of its Java and Mutiny adapters. |
| [0049](./0049-transition-results-separate-wire-data-from-runtime-outcomes.md) | Share portable transition result data while keeping decoded outcomes and executable failures runtime-local. |
| [0050](./0050-remote-worker-protocols-are-shared-runtime-contracts.md) | Share remote-worker capabilities, wire identities, envelopes, and signature canonicalization without sharing runtime implementations. |
| [0051](./0051-release-identity-is-shared-runtime-model.md) | Share release, contract, artifact, and digest identity without sharing control-plane implementations. |
| [0052](./0052-dead-letter-publication-is-portable-runtime-spi.md) | Let dead-letter providers consume a portable failure-publication contract without runtime-host configuration leakage. |
| [0053](./0053-work-dispatch-is-portable-runtime-spi.md) | Let durable queue and scheduler providers consume portable work-dispatch identity and operations. |
| [0054](./0054-item-reject-publication-is-portable-runtime-spi.md) | Let item-reject destinations consume portable rejection facts and publication operations. |
| [0055](./0055-await-lifecycle-values-are-shared-runtime-model.md) | Keep protocol-carried lifecycle values in shared runtime model while provider operations remain SPI. |
| [0056](./0056-secret-resolution-is-portable-runtime-spi.md) | Let runtime hosts provide secret lookup without leaking provider policy or resolved values into shared contracts. |
| [0057](./0057-packaged-blocks-have-independent-release-ownership.md) | Give packaged Blocks independent release ownership over released framework and Connector contracts. |
| [0058](./0058-expansions-own-version-aligned-distributions.md) | Publish Expansions as independently released dependency distributions without creating new semantics or authority. |
| [0059](./0059-learning-examples-consume-released-artifacts.md) | Build learning examples and architectural proofs as clean consumers of released TPF artifacts. |
| [0060](./0060-reference-implementations-consume-released-artifacts.md) | Build long-lived reference systems as clean consumers of released TPF artifacts. |
| [0061](./0061-product-bom-pins-the-tested-component-set.md) | Publish the exact independently released TPF component versions verified together. |
| [0062](./0062-cross-repository-system-tests-use-immutable-overlays.md) | Validate independently released components through immutable candidate overlays and credential-separated test execution. |
| [0063](./0063-repository-ownership-follows-released-contracts.md) | Assign repositories where consumers can rely on released contracts instead of source-level atomicity. |
| [0064](./0064-release-descriptors-are-produced-after-packaging.md) | Produce a closed immutable Release from final artefact bytes and recoverable Compiled Truth. |
| [0065](./0065-paged-resumable-sources-preserve-live-demand.md) | Bound resumable source transitions by pages while preserving live item demand and existing recovery ownership. |
| [0066](./0066-build-produces-releases-and-cli-deploys-them.md) | Keep Release production in builds and deploy existing Releases through the build-tool-neutral TPF CLI. |
| [0067](./0067-framework-telemetry-shares-policy-and-host-lifecycle.md) | Give all managed runtime telemetry the same host policy and instrument lifecycle. |
| [0068](./0068-main-consumes-active-snapshots.md) | Make `main` consume active development snapshots while immutable compatibility inputs remain explicit. |
| [0069](./0069-aws-durable-hosts-mechanical-coordination.md) | Prefer AWS Durable for mechanical `QUEUE_ASYNC` coordination while TPF retains semantic authority. |
| [0070](./0070-generated-owned-payload-http-boundaries.md) | Generate authorised HTTP upload and download boundaries around canonical payload references. |
| [0071](./0071-diskless-owned-payload-delivery.md) | Stream COMPUTE payloads directly and delegate FUNCTION payload bytes to S3 under the same owned reference contract. |
| [0072](./0072-generated-application-proofs-consume-released-runtime-artifacts.md) | Keep generated Spring and AWS Durable application proofs in examples over released runtime artifacts. |
| [0073](./0073-await-unit-occurrences-bind-completion-release.md) | Bind completion admission and parent release to one retained Await unit occurrence. |
| [0075](./0075-application-owns-conversation-history.md) | Keep approved dialogue history with the application while Connectors supply context vocabulary and external adapters. |
| [0076](./0076-chat-agent-carries-bounded-conversation-state.md) | Carry authorised, bounded conversation state through ChatAgent and hydrate only at an application-chosen boundary. |
| [0077](./0077-provider-declared-application-projected-query-types.md) | Declare application-projected Query type contracts in provider metadata and keep one canonical template loader. |
| [0078](./0078-chat-agent-command-handoffs-stay-inert.md) | Return release-pinned Command proposals from ChatAgent without granting the Block effect authority. |
| [0079](./0079-command-completion-can-require-dispatch-acknowledgement.md) | Draft: retain a typed dispatch acknowledgement when Command completion must validate the provider-assigned identity. |
| [0089](./0089-typed-worker-operations-preserve-coordinator-authority.md) | Draft: preserve Coordinator authority across typed value operations and scoped Await dispatch admission. |
| [0081](./0081-one-authored-consumer-per-concrete-input.md) | Give each concrete canonical input one authored consumer per Pipeline definition, with definition-owned observer occurrences; the self-call clause is refined by [0086](./0086-explicit-self-invocation-and-nested-await.md). |
| [0082](./0082-definition-output-completes-typed-branches.md) | Complete typed branches at their definition output boundary without an authored identity merge. |
| [0084](./0084-runtime-owns-release-production-and-resolution.md) | Share release preparation and resolution across the CLI and Maven. |
| [0085](./0085-select-canonical-outcomes-for-await-and-observation.md) | Select canonical operation outcomes for Await and plugin observation while preserving typed routing. |
| [0086](./0086-explicit-self-invocation-and-nested-await.md) | Explicit self-invocation and durable return through nested Await. |
| [0090](./0090-release-packaging-facts-share-the-immutable-descriptor.md) | Draft: carry physical package associations in the immutable Release Descriptor, extending [ADR-0064](./0064-release-descriptors-are-produced-after-packaging.md). |
| [0091](./0091-placement-owns-nested-invocation-locality.md) | Make compiled placement own nested/self invocation locality and execution-segment boundaries without changing deployment transport/platform identity. |
| [0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md) | Execute polyglot TPF applications on one shared Java execution engine (distributed or via a standalone native `tpf` CLI) with thin foreign function hosts and a three-tier Connector architecture. |
| [0093](./0093-registered-sync-worker-command-authority.md) | Execute admitted Commands in registered SYNC transition workers under a verified leased scope, `command-authority-v1` capability gating, and an explicit recoverable `CommandEffectStore`. |
| [0094](./0094-non-quarkus-jvm-frameworks-use-foreign-function-host.md) | Integrate non-Quarkus JVM frameworks (starting with Spring Boot) as ADR-0092 foreign function and connector hosts rather than re-hosting TPF's execution engine per framework. |
| [0096](./0096-stateless-protocol-connectors-are-tier-1-in-native-cli.md) | Bundle stateless wire-protocol Connectors (`llm.query`, `embedding.query`, `graphql`, `google.gmail`, alongside `http.client`, `mcp.client`, and `object.ingest`) as Tier-1 native `tpf` CLI Connectors using JDK `HttpClient` + Jackson while keeping framework-bound JVM adapters in Tier 3. |
| [0096](./0096-the-pipeline-language-frontend.md) | Introduce The Pipeline Language (`.tpl`) as a zero-dependency JDK 21 indentation-based declarative frontend (`pipeline of <Type>: <name>`, `<verb> <Type>`, `using`/`via`/`and`, `*` streaming) lowering to the canonical v3 semantic model for both Java and polyglot applications. |
| [0097](./0097-total-pure-inline-expressions.md) | Add total, side-effect-free inline expressions (projections, `route`, `guard`, inline `await` projectors) compiled to Java steps or executed in-engine for polyglot apps. |
| [0098](./0098-structured-parallel-fork-join.md) | Add structured single-engine parallel fork-join (`parallel` / `join`) for independent pure and `Query` observations with isolated per-arm capture replay. |
| [0099](./0099-demand-driven-intra-execution-persistence-batching.md) | Separate pages, Await units, and persistence write batches; introduce demand-driven intra-execution batching, `ReactiveStreamSideEffectService`, and relaxed parallelism defaults (Hibernate drivers and JPA entity validation superseded by [ADR-0100](./0100-compile-time-sql-snapshot-persistence.md)). |
| [0100](./0100-compile-time-sql-snapshot-persistence.md) | Replace Hibernate/JPA in `persistence-plugin` with compile-time-generated SQL snapshot persistence (`SnapshotSqlAdapter`, `ReactiveSqlPersistenceProvider`, `JdbcSqlPersistenceProvider`) directly over canonical immutable Java `record`s. |
| [0101](./0101-asyncapi-imports-release-pinned-messaging-capabilities.md) | Import selected AsyncAPI 3.0 messaging operations as release-pinned `asyncapi.client` Command capabilities over a pluggable transport SPI without importing broker authority. |
| [0102](./0102-inbound-event-triggers-unify-asyncapi-and-openapi-webhooks.md) | Unify AsyncAPI 3.0 `action: receive` operations and OpenAPI 3.1 `webhooks` under one transport-neutral `input.event` (`from event`) inbound trigger boundary backed by `InboundEventAdmissionService`. |
| [0103](./0103-coordinator-brokered-command-effect-store.md) | Broker durable `CommandEffectStore` revisions through the shared app-free Regional Coordinator (`command-effects-authority-v1`, `tpf:coordinator:command-effects`) over signed worker authority with server-enforced tenant isolation and zero worker DynamoDB IAM. |
| [0104](./0104-mongodb-snapshot-persistence-and-query-connector.md) | Split database drivers out of core `persistence-plugin` into `persistence-sql-plugin` and `persistence-mongodb-plugin` with compile-time `SnapshotDocumentAdapter<T>`, and add the non-blocking `mongodb.query@1` Query connector. |
| [0105](./0105-dynamodb-snapshot-persistence-and-query-connector.md) | Add first-party AWS DynamoDB snapshot persistence (`persistence-dynamodb-plugin`) with single-table self-describing keys, `@SnapshotTtl` epoch-seconds support, and the non-blocking `dynamodb.query@1` Query connector. |
| [0106](./0106-java-21-minimum-java-25-lts-recommended.md) | Establish TPF's Java support policy: keep published framework libraries (including shared CLI deployment libraries) at Java 21 bytecode whilst recommending and defaulting to Java 25 LTS for applications, Jib images, Lambda deployments, CLI/Mandrel builds, and dual-JDK CI verification. |
| [0107](./0107-shared-circuits-own-proactive-maintenance-holds.md) | Make `SharedCircuitStateStore` and `SharedCircuitBreaker` the single semantic owner of explicit caller-initiated proactive maintenance holds (`HELD`), paired with pre-claim `WAIT_RETRY` deferral and authoritative `ExecutionStateStore` drain observation. |

| [0088](./0088-build-census-is-compiler-owned.md) | Observe compiled applications through a compiler-owned, minimal build census. |

## Superseded decisions

These records explain earlier designs. Use their successor for current semantics.
They remain at their original canonical locations, with `status: deprecated` and
explicit successor metadata for retrieval tools and agents.

| ADR | Earlier decision | Successor |
| --- | --- | --- |
| [0015](./0015-branch-routing-owns-await-projector-input.md) | Standalone Await-step routing. | [0036](./0036-await-is-orthogonal-deferred-completion.md) |
| [0024](./0024-packaged-blocks-are-static-composition-imports.md) | Functional-core-only packaged Blocks. | [0028](./0028-block-connector-capabilities-are-application-bound.md) |
| [0080](./0080-native-runtimes-consume-compiler-owned-execution-contracts.md) | Whole-bundle native LOCAL runtimes consuming compiler-owned execution contracts. | [0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md) |
| [0083](./0083-definition-owned-bounded-recurrence.md) | Definition-level `recur` declarations. | [0086](./0086-explicit-self-invocation-and-nested-await.md) |
| [0087](./0087-root-recurrence-preserves-durable-await.md) | Root-only durable recurrence. Formerly published under the root-recurrence ADR-0084 URL. | [0086](./0086-explicit-self-invocation-and-nested-await.md) |
| [0088](./0088-polyglot-contract-qualification-precedes-runtime-selection.md) | Bounded unary whole-bundle native qualification profile and `tpf-polyglot-failed-result/1` paired binding. | [0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md) |
| [0089](./0089-native-worker-payload-and-contract-binding.md) | Experimental `tpf-polyglot-int32-json/1` payload encoding and paired whole-bundle worker seam. | [0092](./0092-polyglot-java-execution-engine-and-foreign-function-host.md) |
| [0095](./0095-quarkus-data-stateless-persistence-driver.md) | Hibernate Reactive `Mutiny.StatelessSession` persistence plugin driver alongside `ReactivePanachePersistenceProvider`. | [0100](./0100-compile-time-sql-snapshot-persistence.md) |

## Maintenance

These files use the Nygard/MADR sections understood by GitNexus: `Context`,
`Decision`, `Rationale`, and `Consequences`, with an explicit status. Keep one semantic
choice per file and name the affected repository areas concretely.

- `accepted` means current doctrine; `draft` means proposed; `rejected` or
  `deprecated` means it must not guide new work.
- Clarify an accepted decision in place when its meaning is unchanged.
- When direction changes, add a successor ADR, deprecate the old record, and record the
  supersession in GitNexus rather than erasing the history.
- Update the relevant design/develop/deploy page and focused tests when exact behaviour
  changes. Do not put transient support matrices into these ADRs.
- Let the managed auto-sync refresh the owning repository and `tpf` group indexes after merge. Run focused graph
  change analysis against the owning repository before committing code that changes a recorded semantic owner.

GitNexus is a decision index, not architectural authority. Confirm extracted or
historical records against current repository reality before relying on them.

- [ADR-0074: Canonical field presence survives shared JSON boundaries](0074-canonical-presence-json.md)
