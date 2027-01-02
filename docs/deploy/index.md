# Deploy TPF

Deployment answers four separate questions: what is built, where each runtime role is placed, how
roles communicate, and which platform starts them.

```mermaid
flowchart TB
    B[Build topology] --> A[Deployable artefacts]
    L[Runtime layout] --> P[Role placement]
    T[Transport] --> C[Boundary calls]
    F[Platform] --> E[Execution environment]
    A --> D[Deployment]
    P --> D
    C --> D
    E --> D
```

Start with [Runtime Layouts](./runtime-layouts/) for monolith, pipeline-runtime, and modular placement.
Use [JVM Packaging and Project Leyden AOT](./jvm-aot-packaging) to choose between default `fast-jar`,
opt-in OpenJDK 25 `aot-jar` with Project Leyden caching, and native packaging.
Use [Pipeline Release Descriptors](./release-descriptors) to bind every deployable artefact to its exact bytes,
name one Compiled Truth carrier, and give an independent consumer one immutable deployment input.
Use the [TPF CLI](./deployment-cli) to verify that input and deploy it to a named local or remote environment without
rebuilding or rewriting the Release.
Use [Orchestrator Runtime](./orchestrator-runtime/) for durable `QUEUE_ASYNC`, transition workers,
checkpoint handoff, Command, and Await setup. For Node/TypeScript and Python foreign function and
Connector hosts, see [Deploying Polyglot Applications](./polyglot). Function-style entry points are deployment patterns
composed from a transport and platform; they are covered under [Function Platforms](./function-providers).

Runtime mapping does not rewrite Maven modules, and `FUNCTION` is not a transport mode. Current
`pipeline.transport` values are `LOCAL`, `REST`, and `GRPC`.

<Callout type="info" title="Self-hosting or managed hosting?">
  TPF is Apache-2.0 open source and portable across your own cloud accounts, containers, and
  function providers. If you would rather not provision orchestration queues, Await callbacks, and
  rollout consoles yourself, see <a href="/deploy/managed-hosting">Managed Hosting</a> or visit
  <a href="https://runtpf.com" target="_blank" rel="noopener noreferrer">runtpf.com ↗</a>—your
  <code>pipeline.tpl</code> code and compiled releases stay identical with zero lock-in.
</Callout>
