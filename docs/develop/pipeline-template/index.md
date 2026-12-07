# Pipeline Template Guide (YAML v3)

> [!TIP]
> **Authoring a new pipeline or Block?** Start with
> **[The Pipeline Language (`.tpl`)](../pipeline-language/)**—TPF’s austere, indentation-based
> authoring language. `.tpl` compiles directly into the canonical v3 model documented here, shares
> the same `pipeline.idl.json` lockfile, and adds pure inline expressions and structured
> `parallel` / `join`. See [Migrating from `pipeline.yaml`](../pipeline-language/migrating-from-yaml)
> to convert existing YAML templates.

The YAML v3 pipeline template remains fully supported as TPF’s canonical interchange format and
compatibility surface. It names the domain types and flow that form the application contract; small
typed functions make the business decisions; the compiler validates both and generates the
surrounding shell.

```mermaid
flowchart LR
    Y[pipeline.yaml<br/>types and flow] --> C[Functional core contract]
    J[Small typed Java functions] --> C
    C --> V[Compile-time validation]
    V --> S[Generated imperative shell]
    S --> R[Runtime and external reality]
```

## Start here

Follow the Guide according to the decision you are making:

1. [Model the Functional Core](./functional-core) — decide what belongs in the domain contract and what belongs in the shell.
2. [Declare Canonical Types](./types) — choose products, wrappers, aliases, unions, constraints, and representations.
3. [Compose the Pipeline](./composition) — connect typed steps, local definitions, Blocks, and bounded recursion.
4. [Declare Boundaries](./boundaries) — keep Query, Command, Await, object I/O, and transport concerns outside business functions.
5. [Complete DSL Reference](./reference) — use the exhaustive syntax and compatibility reference when implementing details.

## The smallest useful template

```yaml
version: 3
basePackage: com.example.orders

types:
  OrderRequest:
    fields: [[orderId, string], [amount, decimal]]
  OrderDecision:
    fields: [[accepted, boolean], [reason, string]]

contract:
  input: OrderRequest
  output: OrderDecision

steps:
  - name: Decide order
    service: com.example.orders.DecideOrder
    output: OrderDecision
```

Here `pipeline.yaml` owns the logical types and flow. `DecideOrder` owns the business decision. TPF
owns generated adapters, metadata, validation, and runtime integration.

Continue with [Model the Functional Core](./functional-core).
