/*
 * Copyright (c) 2023-2025 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import {defineConfig} from 'vitepress'
import {markdownGlossaryPlugin} from 'vitepress-plugin-glossary'
import glossary from './glossary.json'
import tplGrammar from './tpl.tmLanguage.json'
import {emitPublicUsage} from '../scripts/public-usage.js'
import {isCoffeeMachinePage, stripAuthorOnlyFrontmatter} from './coffee-machine/visibility-policy.js'

const SITE_ORIGIN = 'https://pipelineframework.org'
const SITE_OG_IMAGE = `${SITE_ORIGIN}/og-image.png`
const ADDITIONAL_RESOURCES_LABEL = 'Additional Resources'
const TOP_NAV_EXCLUDED_SECTIONS = new Set([ADDITIONAL_RESOURCES_LABEL, 'Evolve'])

function mermaidFencePlugin(md) {
  const defaultFence = md.renderer.rules.fence?.bind(md.renderer.rules)
  md.renderer.rules.fence = (tokens, idx, options, env, self) => {
    const token = tokens[idx]
    const info = token.info.trim()
    if (info === 'mermaid' || info === 'mmd') {
      return `<ClientOnly><TpfMermaid graph="${encodeURIComponent(token.content)}" /></ClientOnly>`
    }
    return defaultFence ? defaultFence(tokens, idx, options, env, self) : self.renderToken(tokens, idx, options)
  }
}

const mainSidebar = [
    {
        text: 'Value',
        collapsed: true,
        items: [
            {text: 'Overview', link: '/value/'},
            {text: 'AI and Agentic Applications', link: '/value/ai-and-agentic-applications'},
            {text: 'SaaS Integration', link: '/value/saas-integration'},
            {text: 'Business Value', link: '/value/business-value'},
            {text: 'Developer Joy', link: '/value/developer-experience'},
            {text: 'Runtime Efficiency', link: '/value/runtime-efficiency'},
            {text: 'Deploy Without Rewriting the Core', link: '/value/integration-flexibility'},
            {text: 'State, Replay, and Queryable Data', link: '/value/state-replay-and-queryable-data'},
            {text: 'Start Together, Split Deliberately', link: '/value/deployment-evolution'},
            {text: 'Operational Confidence', link: '/value/operational-confidence'},
            {text: 'Reusable Capabilities', link: '/value/extensibility-and-platform'}
        ]
    },
    {
        text: 'Architecture',
        collapsed: true,
        items: [
            {text: 'Overview', link: '/architecture/'},
            {text: 'Architectural Decisions', link: '/decisions/'},
            {
                text: 'Coffee Machine',
                link: '/architecture/coffee-machine/',
                collapsed: true,
                items: [
                    {text: 'Coffee Machine', link: '/architecture/coffee-machine/'},
                    {text: 'Search', link: '/architecture/coffee-machine/search'},
                    {text: 'Quotes', link: '/architecture/coffee-machine/quotes'},
                    {text: 'Personas', link: '/architecture/coffee-machine/personas'}
                ]
            },
            {
                text: 'Data Architecture',
                link: '/architecture/data-architecture/',
                collapsed: true,
                items: [
                    {text: 'Immutable Dataflow', link: '/architecture/data-architecture/'},
                    {text: 'Data coupling', link: '/architecture/data-architecture/carry-data-computation'},
                    {text: 'Query and Command', link: '/architecture/data-architecture/query-command'},
                    {text: 'Effects and comparisons', link: '/architecture/data-architecture/workflow-effects'},
                    {text: 'Reads, writes, and contention', link: '/architecture/data-architecture/read-write-contention'}
                ]
            },
            {text: 'Functional Core, Imperative Shell', link: '/architecture/fcis'},
            {text: 'State Model', link: '/architecture/state-model'},
            {text: 'Application Structure', link: '/architecture/application-structure'},
            {text: 'Common Module Structure', link: '/architecture/common-module-structure'},
            {text: 'Components and Repositories', link: '/architecture/components-and-repositories'},
            {text: 'Operators', link: '/architecture/operators'},
            {text: 'Execution Safety', link: '/architecture/execution-safety'},
            {text: 'Await Boundaries', link: '/architecture/await-boundaries'},
            {text: 'Object Ingest', link: '/architecture/object-ingest'},
            {
                text: 'JPA Query Connector',
                link: '/architecture/jpa-query-connector/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/architecture/jpa-query-connector/'},
                    {text: 'Setup and YAML', link: '/architecture/jpa-query-connector/setup'},
                    {text: 'Predicates and Selection', link: '/architecture/jpa-query-connector/predicates'},
                    {text: 'Capture and Persistence', link: '/architecture/jpa-query-connector/capture-and-persistence'}
                ]
            },
            {
                text: 'Caching',
                link: '/architecture/caching/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/architecture/caching/'},
                    {text: 'Configuration', link: '/architecture/caching/configuration'},
                    {text: 'Policies', link: '/architecture/caching/policies'},
                    {text: 'Invalidation', link: '/architecture/caching/invalidation'},
                    {text: 'Replay Walkthrough', link: '/architecture/caching/replay-walkthrough'},
                    {text: 'Key Strategy', link: '/architecture/caching/key-strategy'},
                    {text: 'Cache vs Persistence', link: '/architecture/caching/cache-vs-persistence'}
                ]
            },
            {text: 'Persistence', link: '/architecture/persistence'},
            {text: 'Field Materialization', link: '/architecture/materialization'},
            {text: 'Fan-out and Reduction', link: '/architecture/cardinality-and-reduction'},
            {text: 'Operator Reuse Strategy', link: '/architecture/operator-reuse-strategy'},
            {text: 'Runtime Topology Strategy', link: '/architecture/runtime-topology-strategy'},
            {text: 'Architecture Best Practices', link: '/architecture/best-practices'}
        ]
    },
    {
        text: 'Develop',
        collapsed: true,
        items: [
            {text: 'Overview', link: '/develop/'},
            {
                text: 'The Pipeline Language (TPL)',
                link: '/develop/pipeline-language/',
                collapsed: false,
                items: [
                    {text: 'Overview & Quickstart', link: '/develop/pipeline-language/'},
                    {text: 'Complete Language Reference', link: '/develop/pipeline-language/reference'},
                    {text: 'Expressions & Parallel Fork-Join', link: '/develop/pipeline-language/expressions-and-parallel'},
                    {text: 'Blocks & Connectors in TPL', link: '/develop/pipeline-language/blocks-and-connectors'},
                    {text: 'Migrating from pipeline.yaml', link: '/develop/pipeline-language/migrating-from-yaml'}
                ]
            },
            {
                text: 'Polyglot (Node/TS, Python & PHP)',
                link: '/develop/polyglot/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/develop/polyglot/'},
                    {text: 'Node and TypeScript', link: '/develop/polyglot/typescript'},
                    {text: 'Python', link: '/develop/polyglot/python'},
                    {text: 'PHP', link: '/develop/polyglot/php'},
                    {text: 'Local Dev and Testing', link: '/develop/polyglot/testing-and-local-dev'}
                ]
            },
            {text: 'Spring Support Status', link: '/develop/spring-support'},
            {
                text: 'Examples',
                link: '/develop/examples/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/develop/examples/'},
                    {text: 'Catalogue', link: '/develop/examples/catalogue'}
                ]
            },
            {
                text: 'Pipeline Compilation',
                link: '/develop/pipeline-compilation/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/develop/pipeline-compilation/'},
                    {text: 'Generated Artifacts', link: '/develop/pipeline-compilation/generated-artifacts'},
                    {text: 'Module Ownership', link: '/develop/pipeline-compilation/module-ownership'},
                    {text: 'Build Integration', link: '/develop/pipeline-compilation/build-integration'},
                    {text: 'Verification and Troubleshooting', link: '/develop/pipeline-compilation/verification-and-troubleshooting'}
                ]
            },
            {
                text: 'Configuration',
                link: '/develop/configuration/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/develop/configuration/'},
                    {text: 'Build-Time Settings', link: '/develop/configuration/build-time'},
                    {text: 'Runtime Settings', link: '/develop/configuration/runtime'},
                    {text: 'Await and Checkpoint', link: '/develop/configuration/await-and-checkpoint'},
                    {text: 'Transport and Platform', link: '/develop/configuration/transport-and-platform'},
                    {text: 'Providers and Plugins', link: '/develop/configuration/providers-and-plugins'},
                    {text: 'All Settings', link: '/develop/configuration/all-settings'},
                    {text: 'Application Configuration', link: '/develop/configuration/application'},
                    {text: 'Replay Viewer Parameters', link: '/develop/configuration/replay-viewer-parameters'},
                    {text: 'Lambda-Focused Configuration', link: '/develop/configuration/lambda-focused'}
                ]
            },
            {
                text: 'Pipeline Template (YAML v3)',
                link: '/develop/pipeline-template/',
                collapsed: true,
                items: [
                    {text: 'Guide Overview', link: '/develop/pipeline-template/'},
                    {text: 'Model the Functional Core', link: '/develop/pipeline-template/functional-core'},
                    {text: 'Canonical Types', link: '/develop/pipeline-template/types'},
                    {text: 'Pipeline Composition', link: '/develop/pipeline-template/composition'},
                    {text: 'Boundaries', link: '/develop/pipeline-template/boundaries'},
                    {text: 'Complete DSL Reference', link: '/develop/pipeline-template/reference'}
                ]
            },
            {text: 'Public OpenAPI Contract', link: '/develop/openapi-contract'},
            {text: 'Upgrade to 26.9.4', link: '/develop/upgrade-26.9.4'},
            {
                text: 'Connectors',
                link: '/develop/connectors/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/develop/connectors/'},
                    {text: 'Author a Boundary', link: '/develop/connectors/authoring'},
                    {text: 'Catalogue', link: '/develop/connectors/catalogue'},
                    {text: 'Conversation Context', link: '/develop/connectors/conversation-context'},
                    {text: 'Import OpenAPI Operations', link: '/develop/connectors/openapi-import'},
                    {text: 'Import AsyncAPI Operations', link: '/develop/connectors/asyncapi-import'},
                    {text: 'MongoDB Query', link: '/develop/connectors/mongodb-query'},
                    {text: 'DynamoDB Query', link: '/develop/connectors/dynamodb-query'},
                    {text: 'Stripe', link: '/develop/connectors/stripe'}
                ]
            },
            {
                text: 'Blocks',
                link: '/develop/blocks/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/develop/blocks/'},
                    {text: 'Use a Block', link: '/develop/blocks/use'},
                    {text: 'ChatAgent', link: '/develop/blocks/chat-agent'},
                    {text: 'Publish a Block', link: '/develop/blocks/publish'}
                ]
            },
            {
                text: 'Expansions',
                link: '/develop/expansions/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/develop/expansions/'},
                    {text: 'Package an Expansion', link: '/develop/expansions/author'}
                ]
            },
            {
                text: 'Experimental OAuth Connections',
                link: '/develop/oauth-connections/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/develop/oauth-connections/'},
                    {text: 'Configure', link: '/develop/oauth-connections/configure'},
                    {text: 'Operate', link: '/develop/oauth-connections/operate'},
                    {text: 'Full Reference', link: '/develop/oauth-connections/reference'}
                ]
            },
            {text: '@PipelineStep Annotation', link: '/develop/pipeline-step'},
            {text: 'Code a Step', link: '/develop/code-a-step'},
            {text: 'Item Reject Sink', link: '/develop/item-reject-sink'},
            {text: 'Operators', link: '/develop/operators'},
            {text: 'Operator Build Troubleshooting', link: '/develop/operators-build-troubleshooting'},
            {
                text: 'Delegation and Extension',
                collapsed: true,
                items: [
                    {text: 'External Library Delegation', link: '/develop/external-library-delegation'},
                    {text: 'Use Existing Java Methods', link: '/develop/extension/use-existing-java-methods'},
                    {text: 'Operator Service Contracts', link: '/develop/extension/operator-service-contracts'},
                    {text: 'Legacy Delegation Migration', link: '/develop/extension/legacy-delegation-migration'},
                    {text: 'Operator Delegation Reference', link: '/develop/extension/operator-delegation-reference'},
                    {text: 'Operator Libraries', link: '/develop/extension/operator-libraries'},
                    {text: 'Client Steps', link: '/develop/extension/client-steps'},
                    {text: 'Orchestrator Runtime Extensions', link: '/develop/extension/orchestrator-runtime'},
                    {text: 'Command Connectors', link: '/develop/extension/command-connectors'},
                    {text: 'Pinned HTTP Connector', link: '/develop/extension/pinned-http-connector'},
                    {text: 'GraphQL Connector and Blocks', link: '/develop/extension/graphql-connector'},
                    {text: 'Embedding and Vector Connectors', link: '/develop/extension/embedding-and-vector-connectors'},
                    {text: 'One-turn LLM Query', link: '/develop/extension/llm-query'},
                    {text: 'Reactive Services', link: '/develop/extension/reactive-services'},
                    {text: 'REST Resources', link: '/develop/extension/rest-resources'}
                ]
            },
            {text: 'Mappers and DTOs', link: '/develop/mappers-and-dtos'},
            {text: 'Handling File Operations', link: '/develop/handling-file-operations'},
            {text: 'Testing with Testcontainers', link: '/develop/testing'},
            {text: 'Modularity', link: '/develop/modularity'},
            {text: 'Using Plugins', link: '/develop/using-plugins'},
            {text: 'Persistence', link: '/develop/persistence'},
            {text: 'Writing a Plugin', link: '/develop/writing-a-plugin'},
            {text: 'TPFGo Example', link: '/develop/tpfgo-example'},
            {text: 'Performance', link: '/develop/performance'},
            {text: 'Customization Points', link: '/develop/customization-points'}
        ]
    },
    {
        text: 'Deploy',
        collapsed: true,
        items: [
            {text: 'Overview', link: '/deploy/'},
            {text: 'Managed Hosting', link: '/deploy/managed-hosting'},
            {text: 'Pipeline Release Descriptors', link: '/deploy/release-descriptors'},
            {text: 'Install the TPF CLI', link: '/deploy/cli-installation'},
            {text: 'TPF Deployment CLI', link: '/deploy/deployment-cli'},
            {
                text: 'Runtime Layouts',
                link: '/deploy/runtime-layouts/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/deploy/runtime-layouts/'},
                    {text: 'Using Runtime Mapping', link: '/deploy/runtime-layouts/using-runtime-mapping'},
                    {text: 'Maven Migration Playbook', link: '/deploy/runtime-layouts/maven-migration'},
                    {text: 'POM vs Layout Matrix', link: '/deploy/runtime-layouts/pom-layout-matrix'},
                    {text: 'CSV Payments Pipeline-Runtime', link: '/deploy/runtime-layouts/csv-payments-pipeline-runtime'},
                    {text: 'CSV Payments Monolith', link: '/deploy/runtime-layouts/csv-payments-monolith'}
                ]
            },
            {
                text: 'Orchestrator Runtime',
                link: '/deploy/orchestrator-runtime/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/deploy/orchestrator-runtime/'},
                    {text: 'Queue-Async Runtime', link: '/deploy/orchestrator-runtime/queue-async'},
                    {text: 'AWS Durable Coordination', link: '/deploy/orchestrator-runtime/aws-durable'},
                    {text: 'Checkpoint Handoff', link: '/deploy/orchestrator-runtime/checkpoint-handoff'},
                    {text: 'Command Steps', link: '/deploy/orchestrator-runtime/command'},
                    {text: 'Await Runtime Setup', link: '/deploy/orchestrator-runtime/await'}
                ]
            },
            {
                text: 'Function Platforms',
                collapsed: true,
                items: [
                    {text: 'AWS Lambda Platform', link: '/deploy/aws-lambda'},
                    {text: 'Azure Functions Platform', link: '/deploy/azure-functions'},
                    {text: 'Google Cloud Run Functions Platform', link: '/deploy/google-cloud-run-functions'},
                    {text: 'Multi-Cloud Function Providers', link: '/deploy/function-providers'},
                    {text: 'Search Lambda Verification Lane', link: '/deploy/search-lambda'},
                    {text: 'Search Azure Verification Lane', link: '/deploy/search-azure-functions'},
                    {text: 'Azure Deployment Walkthrough', link: '/deploy/azure-functions-deployment-walkthrough'},
                    {text: 'Azure Troubleshooting', link: '/deploy/azure-functions-troubleshooting'},
                    {text: 'Search Azure Reference', link: '/deploy/search-azure-functions-reference'}
                ]
            },
            {text: 'Dependency Management', link: '/deploy/dependency-management'},
            {text: 'JVM Packaging and Project Leyden AOT', link: '/deploy/jvm-aot-packaging'},
            {text: 'Pipeline Parent POM Lifecycle', link: '/deploy/pipeline-parent-pom-lifecycle'},
            {text: 'CSV Payments POM Lifecycle', link: '/deploy/csv-payments-pom-lifecycle'},
            {text: 'Checkpoint Handoff', link: '/deploy/orchestrator-runtime/checkpoint-handoff'},
            {text: 'Polyglot Deployment', link: '/deploy/polyglot'},
            {text: 'Concurrency and Backpressure Sizing', link: '/deploy/concurrency-and-backpressure'}
        ]
    },
    {
        text: 'Operate',
        collapsed: true,
        items: [
            {text: 'Overview', link: '/operate/'},
            {text: 'Await Boundaries', link: '/operate/await-boundaries'},
            {text: 'Persistence', link: '/operate/persistence'},
            {text: 'Circuit Protection', link: '/operate/circuit-breakers'},
            {text: 'Error Handling & DLQ', link: '/operate/error-handling'},
            {text: 'In-flight Probe', link: '/operate/in-flight-probe'},
            {text: 'AWS Lambda SnapStart', link: '/operate/aws-lambda-snapstart'},
            {
                text: 'Operators',
                collapsed: true,
                items: [
                    {text: 'Runtime Operations', link: '/operate/operators'},
                    {text: 'Operator Playbook', link: '/operate/operators-playbook'},
                    {text: 'Operator Troubleshooting', link: '/operate/operators-troubleshooting'}
                ]
            },
            {
                text: 'Observability',
                link: '/operate/observability/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/operate/observability/'},
                    {text: 'Metrics', link: '/operate/observability/metrics'},
                    {text: 'Tracing', link: '/operate/observability/tracing'},
                    {text: 'Replay & Live Topology', link: '/operate/observability/replay'},
                    {text: 'Replay Viewer', link: '/replay-viewer/'},
                    {text: 'Logging', link: '/operate/observability/logging'},
                    {text: 'Health Checks', link: '/operate/observability/health-checks'},
                    {text: 'Alerting', link: '/operate/observability/alerting'},
                    {text: 'Scalability', link: '/operate/observability/scalability'},
                    {text: 'Best Practices', link: '/operate/observability/best-practices'},
                    {text: 'NewRelic OTel', link: '/operate/observability/newrelic'},
                    {text: 'Using Quarkus LGTM', link: '/operate/observability/lgtm'},
                    {text: 'Security Notes', link: '/operate/observability/security'}
                ]
            },
            {text: 'Best Practices Index', link: '/operate/best-practices'}
        ]
    },
    {
        text: 'Evolve',
        collapsed: true,
        items: [
            {text: 'Overview', link: '/evolve/'},
            {text: 'Quarkus 4.0 Migration', link: '/evolve/quarkus-4.0-migration'},
            {text: 'Quarkus 3.39 Migration', link: '/evolve/quarkus-3.39-migration'},
            {text: 'Architecture', link: '/evolve/architecture'},
            {text: 'NoSQL Persistence and Query Roadmap', link: '/evolve/nosql-persistence-and-query-roadmap'},
            {text: 'Queue-Async Immutable Boundaries', link: '/evolve/queue-async-immutable-boundaries'},
            {text: 'Architecture Reference', link: '/evolve/architecture-reference'},
            {text: 'I/O Shell Absorption', link: '/evolve/io-shell-absorption'},
            {
                text: 'Operators',
                link: '/evolve/operators/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/evolve/operators/'},
                    {text: 'Architecture', link: '/evolve/operators/architecture'},
                    {text: 'Invocation Internals', link: '/evolve/operators/internals'}
                ]
            },
            {
                text: 'Runtime Mapping',
                link: '/evolve/runtime-mapping/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/evolve/runtime-mapping/'},
                    {text: 'Schema', link: '/evolve/runtime-mapping/schema'},
                    {text: 'Cheat Sheet', link: '/evolve/runtime-mapping/cheat-sheet'},
                    {text: 'Build Topologies', link: '/evolve/runtime-mapping/build-topologies'},
                    {text: 'Annotation Processing', link: '/evolve/runtime-mapping/annotation-processing'},
                    {text: 'Synthetics', link: '/evolve/runtime-mapping/synthetics'},
                    {text: 'Implementation Plan', link: '/evolve/runtime-mapping/implementation-plan'},
                    {text: 'TDD Plan', link: '/evolve/runtime-mapping/tdd-plan'},
                    {text: 'Validation & Migration Examples', link: '/evolve/runtime-mapping/validation-migration-examples'}
                ]
            },
            {
                text: 'TPFGo',
                link: '/evolve/tpfgo/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/evolve/tpfgo/'},
                    {text: 'Design Spectrum', link: '/evolve/tpfgo/architecture-spectrum'},
                    {text: 'DDD Alignment', link: '/evolve/tpfgo/ddd-alignment'},
                    {text: 'Observer and Tap Contract', link: '/evolve/tpfgo/observer-tap-contract'},
                    {text: 'Roadmap', link: '/evolve/tpfgo/roadmap'},
                    {text: 'Roadmap Archive', link: '/evolve/tpfgo/roadmap-archive'}
                ]
            },
            {
                text: 'Durable Coordinator',
                link: '/evolve/durable-coordinator/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/evolve/durable-coordinator/'},
                    {text: 'Coordinator And Worker Topology', link: '/evolve/durable-coordinator/coordinator-worker-topology'},
                    {text: 'Worker Protocols', link: '/evolve/durable-coordinator/worker-protocols'},
                    {text: 'Step-Aware Invocation Runtime', link: '/evolve/durable-coordinator/boundary-invocation-model'},
                    {text: 'Bundle Contract', link: '/evolve/durable-coordinator/bundle-contract'},
                    {text: 'Pipeline Contract And Release Model', link: '/evolve/durable-coordinator/pipeline-contract-release-model'},
                    {text: 'Runtime Boundaries And Performance', link: '/evolve/durable-coordinator/runtime-boundaries-performance'},
                    {text: 'All-Serverless Coordinator', link: '/evolve/durable-coordinator/all-serverless-coordinator'},
                    {text: 'Durable Workflow Adapter Spike', link: '/evolve/durable-coordinator/durable-workflow-adapter-spike'},
                    {text: 'AWS Durable Coordination Host', link: '/evolve/durable-coordinator/aws-durable-coordination-host'},
                    {text: 'AWS Engagement Brief', link: '/evolve/durable-coordinator/aws-engagement-brief'},
                    {text: 'Local APIs', link: '/evolve/durable-coordinator/local-apis'},
                    {text: 'Self-Hosted Deployment', link: '/evolve/durable-coordinator/self-hosted-deployment'},
                    {text: 'Self-Hosted HA Roadmap', link: '/evolve/durable-coordinator/self-hosted-ha-roadmap'},
                    {text: 'Self-Hosted Milestone', link: '/evolve/durable-coordinator/self-hosted-milestone'}
                ]
            },
            {
                text: 'Brokered Boundaries',
                link: '/evolve/brokered-boundaries/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/evolve/brokered-boundaries/'},
                    {text: 'Boundary Taxonomy', link: '/evolve/brokered-boundaries/boundary-taxonomy'},
                    {text: 'Dispatch Substrates', link: '/evolve/brokered-boundaries/dispatch-substrates'},
                    {text: 'Envelope And Data Policy', link: '/evolve/brokered-boundaries/envelope-and-data-policy'},
                    {text: 'Adoption And Slices', link: '/evolve/brokered-boundaries/adoption-and-slices'}
                ]
            },
            {
                text: 'Framework Portability Assessment',
                link: '/evolve/framework-portability-assessment/',
                collapsed: true,
                items: [
                    {text: 'Guide Overview', link: '/evolve/framework-portability-assessment/'},
                    {text: 'Full Assessment Snapshot', link: '/evolve/framework-portability-assessment'},
                    {text: 'Coupling Inventory', link: '/evolve/framework-portability-assessment/coupling-inventory'},
                    {text: 'Quarkus Coupling', link: '/evolve/framework-portability-assessment/quarkus-coupling'},
                    {text: 'Vert.x Coupling', link: '/evolve/framework-portability-assessment/vertx-coupling'},
                    {text: 'Runtime Split', link: '/evolve/framework-portability-assessment/runtime-split'},
                    {text: 'Reactive Portability', link: '/evolve/framework-portability-assessment/reactive-portability'},
                    {text: 'Persistence Portability', link: '/evolve/framework-portability-assessment/persistence'},
                    {text: 'Annotation Removal', link: '/evolve/framework-portability-assessment/annotation-removal'},
                    {text: 'Code Generation Portability', link: '/evolve/framework-portability-assessment/code-generation'},
                    {text: 'Maven And Scaffolding', link: '/evolve/framework-portability-assessment/maven-and-scaffolding'},
                    {text: 'Roadmap And Guardrails', link: '/evolve/framework-portability-assessment/roadmap-and-guardrails'}
                ]
            },
            {
                text: 'Annotation Processor Guide',
                link: '/evolve/annotation-processor/',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/evolve/annotation-processor/'},
                    {text: 'Phases and Flow', link: '/evolve/annotation-processor/phases-and-flow'},
                    {text: 'Models and Bindings', link: '/evolve/annotation-processor/models-and-bindings'},
                    {text: 'Generation and Rendering', link: '/evolve/annotation-processor/generation-and-rendering'},
                    {text: 'Current Architecture', link: '/evolve/annotation-processor/current-architecture'}
                ]
            },
            {text: 'Annotation Processor Architecture (Compat)', link: '/evolve/annotation-processor-architecture'},
            {text: 'Compiler Pipeline Architecture', link: '/evolve/compiler-pipeline-architecture'},
            {text: 'Runtime Core Decoupling', link: '/evolve/runtime-core-decoupling'},
            {text: 'I/O Shell Absorption', link: '/evolve/io-shell-absorption'},
          {text: 'Data Types', link: '/evolve/data-types'},
          {text: 'Canonical Domain Readiness', link: '/evolve/v3-canonical-domain-readiness'},
            {text: 'Typed Union Output Contracts', link: '/evolve/typed-union-output-contracts'},
            {text: 'Plugins Architecture', link: '/evolve/plugins-architecture'},
            {text: 'Reference Implementation', link: '/evolve/reference-implementation'},
            {text: 'Reference Implementation Archive', link: '/evolve/reference-implementation-archive'},
            {text: 'Template Generator', link: '/evolve/template-generator'},
            {
                text: 'Release And Publishing',
                link: '/evolve/publishing',
                collapsed: true,
                items: [
                    {text: 'Overview', link: '/evolve/publishing'},
                    {text: 'Framework Release Process', link: '/evolve/framework-release-process'},
                    {text: 'Docs Snapshot Process', link: '/evolve/docs-snapshot-process'},
                    {text: 'Ecosystem Usage', link: '/ecosystem/usage'},
                    {text: 'Publishing Reference', link: '/evolve/publishing-reference'}
                ]
            },
            {text: 'CI Guidelines', link: '/evolve/ci-guidelines'},
            {text: 'Testing Guidelines', link: '/evolve/testing-guidelines'},
            {text: 'Repository Split Migration', link: '/evolve/repository-split-migration'},
            {text: 'Cross-repository System Tests', link: '/evolve/cross-repository-system-tests'},
            {text: 'Gotchas & Pitfalls', link: '/evolve/gotchas-pitfalls'},
            {text: 'Proto Descriptor Integration', link: '/evolve/protobuf-integration-descriptor-res'},
            {text: 'Protobuf-over-HTTP Dispatch Design', link: '/evolve/protobuf-over-http-dispatch-design'},
            {
                text: 'Aspects',
                collapsed: true,
                items: [
                    {text: 'Aspect Semantics', link: '/evolve/aspects/semantics'},
                    {text: 'Aspect Ordering', link: '/evolve/aspects/ordering'},
                    {text: 'Aspect Warnings', link: '/evolve/aspects/warnings'}
                ]
            },
            {
                text: 'Await Unit Runtime',
                link: '/evolve/await-unit-runtime/',
                collapsed: true,
                items: [
                    {text: 'Model', link: '/evolve/await-unit-runtime/'},
                    {text: 'Immutable Boundaries', link: '/evolve/await-unit-runtime/immutable-boundaries'},
                    {text: 'Sequences', link: '/evolve/await-unit-runtime/sequences'},
                    {text: 'Patterns', link: '/evolve/await-unit-runtime/patterns'},
                    {text: 'Limitations And Debt', link: '/evolve/await-unit-runtime/operations-and-debt'}
                ]
            }
        ]
    },
    {
        text: ADDITIONAL_RESOURCES_LABEL,
        collapsed: true,
        items: [
            {text: 'Versions', link: '/versions/'}
        ]
    },
]

const withCollapsedGuideGroups = (items = []) =>
    items.map((item) => {
        if (!item.items?.length) {
            return item
        }
        return {
            ...item,
            collapsed: item.collapsed ?? true,
            items: withCollapsedGuideGroups(item.items),
        }
    })

const guideSidebar = withCollapsedGuideGroups(mainSidebar)

const isTopNavOverviewItem = (item) => item.text === 'Overview'

const flattenTopNavItems = (items = []) =>
    items.flatMap((item) => {
        if (isTopNavOverviewItem(item)) {
            return []
        }
        if (item.items?.length) {
            return {
                text: item.text,
                items: item.items.flatMap((child) => {
                    if (isTopNavOverviewItem(child)) {
                        return []
                    }
                    if (!child.items?.length) {
                        return {text: child.text, link: child.link}
                    }
                    const childOverview = child.link
                        ? [{text: child.text, link: child.link}]
                        : []
                    return [
                        ...childOverview,
                        ...child.items.map((grandchild) => ({
                            text: `${child.text}: ${grandchild.text}`,
                            link: grandchild.link,
                        }))
                    ]
                }).filter((child) => child.link && !isTopNavOverviewItem(child)),
            }
        }
        const navItem = {text: item.text}
        if (item.link) {
            navItem.link = item.link
        }
        return navItem
    })

const topNavSections = guideSidebar
    .filter((section) => !TOP_NAV_EXCLUDED_SECTIONS.has(section.text))
    .map((section) => ({
        text: section.text,
        items: flattenTopNavItems(section.items ?? []),
    }))

export default defineConfig({
    title: 'The Pipeline Framework',
    description: 'Open-source framework for typed AI and distributed applications. Author architecture once in The Pipeline Language (.tpl) and write pure business logic in Java, Spring Boot, TypeScript, Python, or PHP.',
    lang: 'en-GB',

    // Base URL for the site (can be changed for different deployments)
    base: '/',

    markdown: {
      languages: [tplGrammar],
      config: (md) => {
        mermaidFencePlugin(md)
        md.use(markdownGlossaryPlugin, {
          glossary,
          firstOccurrenceOnly: true
        })
      }
    },

    // Register custom theme
    themeConfig: {
        logo: {
            light: '/logo-mark-light.svg',
            dark: '/logo-mark-dark.svg',
            alt: 'The Pipeline Framework'
        },

        nav: [
            {text: 'Get Started', link: '/#start'},
            ...topNavSections,
            {text: 'Versions', link: '/versions/', activeMatch: '^/versions(?:/|$)'},
            {text: 'Hosting', link: 'https://runtpf.com'}
        ],

        sidebar: {
            '/versions/': [
                {
                    text: 'Versioned Docs',
                    items: [
                        {text: 'Versions', link: '/versions/'}
                    ]
                }
            ],
            '/': guideSidebar
        },

      // Add search functionality
      search: {
        provider: 'local'
      },
      
      socialLinks: [
        { icon: 'github', link: 'https://github.com/The-Pipeline-Framework/pipelineframework' }
      ],

      editLink: {
        pattern: 'https://github.com/The-Pipeline-Framework/pipelineframework/edit/main/docs/:path',
        text: 'Edit this page'
      }

    },

    transformPageData: (pageData, { siteConfig }) => {
        if (isCoffeeMachinePage(pageData.relativePath)) {
            stripAuthorOnlyFrontmatter(pageData.frontmatter)
        }

        // Initialize the `head` frontmatter if it doesn't exist.
        pageData.frontmatter.head ??= []

        const pageTitle = pageData.frontmatter.title || pageData.title || siteConfig.site.title
        const pageDescription =
            pageData.frontmatter.description || pageData.description || siteConfig.site.description
        const normalizedPath = pageData.relativePath
            .replace(/(?:^|\/)index\.md$/, '/')
            .replace(/\.md$/, '')
        const canonicalPath = normalizedPath === '/'
            ? '/'
            : `/${normalizedPath.replace(/^\/+/, '')}`
        const canonicalUrl = `${SITE_ORIGIN}${canonicalPath}`

        // Add social & SEO metadata to the frontmatter.
        pageData.frontmatter.head.push(
            ['link', { rel: 'canonical', href: canonicalUrl }],
            ['meta', { property: 'og:type', content: 'website' }],
            ['meta', { property: 'og:site_name', content: siteConfig.site.title }],
            ['meta', { property: 'og:url', content: canonicalUrl }],
            ['meta', { property: 'og:title', content: pageTitle }],
            ['meta', { property: 'og:description', content: pageDescription }],
            ['meta', { property: 'og:image', content: SITE_OG_IMAGE }],
            ['meta', { property: 'og:image:width', content: '1200' }],
            ['meta', { property: 'og:image:height', content: '630' }],
            ['meta', { property: 'og:image:alt', content: 'The Pipeline Framework — Build with AI. Run with guarantees.' }],
            ['meta', { name: 'twitter:card', content: 'summary_large_image' }],
            ['meta', { name: 'twitter:title', content: pageTitle }],
            ['meta', { name: 'twitter:description', content: pageDescription }],
            ['meta', { name: 'twitter:image', content: SITE_OG_IMAGE }],
        )
    },

    cleanUrls: true,
    buildEnd: ({outDir}) => emitPublicUsage(outDir),
    // Keep historical version snapshots immutable even if they contain stale links.
    // This suppresses dead-link failures for `/versions/**` pages and known
    // relative links that only appear within version snapshots.
    ignoreDeadLinks: [
      /^\/versions\//,
      /^(?:\.\/)?\.\.\/\.\.\/evolve\/annotation-processor-architecture(?:\.md)?$/
    ],

    vite: {
      optimizeDeps: {
        include: ['@braintree/sanitize-url', 'dayjs', 'debug', 'cytoscape-cose-bilkent', 'cytoscape']
      },
      resolve: {
        alias: {
          dayjs: 'dayjs/',
          'dayjs/plugin/advancedFormat.js': 'dayjs/esm/plugin/advancedFormat',
          'dayjs/plugin/customParseFormat.js': 'dayjs/esm/plugin/customParseFormat',
          'dayjs/plugin/isoWeek.js': 'dayjs/esm/plugin/isoWeek',
          'cytoscape/dist/cytoscape.umd.js': 'cytoscape/dist/cytoscape.esm.js',
        },
      },
      server: {
        fs: {
          allow: ['../..']
        }
      },
      build: {
        // The docs intentionally ship local search and Mermaid support. Keep
        // those large features isolated in named chunks, then set the warning
        // limit to the largest expected feature chunk so routine docs builds
        // stay quiet without hiding accidental growth in page bundles.
        chunkSizeWarningLimit: 1800,
        rollupOptions: {
          output: {
            manualChunks(id) {
              if (!id.includes('node_modules')) {
                return undefined
              }
              if (
                id.includes('/mermaid/') ||
                id.includes('/vitepress-plugin-mermaid/') ||
                id.includes('/@mermaid-js/')
              ) {
                return 'mermaid'
              }
              if (
                id.includes('/d3-') ||
                id.includes('/dagre-d3-es/') ||
                id.includes('/cytoscape/') ||
                id.includes('/cytoscape-cose-bilkent/')
              ) {
                return 'diagram-layout'
              }
              return undefined
            }
          }
        }
      }
    },

    sitemap: {
      hostname: 'https://pipelineframework.org',
      transformItems(items) {
        return items.filter((item) => {
          const pathname = new URL(item.url, 'https://pipelineframework.org').pathname
          // Exclude redirect stubs from route migrations; keep their canonical targets.
          return !pathname.startsWith('/guide/')
            && !pathname.startsWith('/architecture/runtime-layouts')
            && !pathname.startsWith('/architecture/pipeline-studio')
            && pathname !== '/architecture/await'
            && pathname !== '/develop/mcp-template-generation'
            && pathname !== '/evolve/bridge-release-coordination'
        })
      }
    },

    head: [
      ['meta', { name: 'color-scheme', content: 'light dark' }],
      // Preconnect and load Red Hat typography in a single stylesheet request
      ['link', { rel: 'preconnect', href: 'https://fonts.googleapis.com' }],
      ['link', { rel: 'preconnect', href: 'https://fonts.gstatic.com', crossorigin: '' }],
      [
        'link',
        {
          rel: 'stylesheet',
          href: 'https://fonts.googleapis.com/css2?family=Red+Hat+Display:wght@500;700;900&family=Red+Hat+Mono:wght@400;500;600&family=Red+Hat+Text:wght@400;500;600&display=swap'
        }
      ]
    ]
  })
