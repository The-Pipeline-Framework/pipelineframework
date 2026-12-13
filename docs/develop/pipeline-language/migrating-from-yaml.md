# Migrating from `pipeline.yaml` (DSL v3) to `.tpl`

Because `.tpl` lowers directly into TPF’s canonical v3 model, migrating an existing v3 application
or Block is a **mechanical, zero-runtime-change** conversion. Your authored Java, Spring,
TypeScript, Python, or PHP code stays untouched, and your committed `pipeline.idl.json` lockfile
remains byte-compatible.

```mermaid
flowchart LR
    Y["Existing pipeline.yaml (v3)"] --> T["Translate to pipeline.tpl"]
    T --> L["TPL Frontend lowers to identical v3 model"]
    L --> IDL["Verify existing pipeline.idl.json passes unchanged"]
    IDL --> DEL["Delete pipeline.yaml & run tests"]
```

## Side-by-Side Cheatsheet

| Concept | DSL v3 (`pipeline.yaml`) | TPL (`pipeline.tpl`) |
| --- | --- | --- |
| App header | `version: 3`, `appName`, `basePackage`, `transport`, `platform` | `module <pkg>` + `app "<Name>" via <transport> on <platform>` |
| Record | `types: Order: { fields: [[id, uuid], { name: note, type: string, presence: OPTIONAL }] }` | `record Order` with indented `id: uuid`, `note?: string` |
| Repeated field | `{ name: items, repeated: LineItem, minItems: 1 }` | `items: list<LineItem>[1..]` |
| Wrapper / Alias | `wraps: string`, `alias: uuid` | `wrap Sku = string`, `alias OrderId = uuid` |
| Union | `variants: { ok: Accepted, err: Rejected }` | `union Result` with indented `ok: Accepted`, `err: Rejected` |
| Java class binding | `java: org.acme.Order` on type & step | `java org.acme` block, or `bind Order = java org.acme.Order` |
| Root pipeline | `contract: { input: A, output: B }` + `steps: [...]` | `pipeline of B: main` (first step declares input `A`) |
| HTTP payload boundary | `httpPayloads: { name: { direction: upload, object: ..., ... } }` | `payload name = upload <object> (field = Type.ref, ...)` |
| Representation config | `representations: { persistence: { dialect: postgresql } }` | `representation persistence (dialect = postgresql)` |
| Ordinary step | `- name: Validate Order`, `service: ...`, `cardinality: ONE_TO_ONE`, `input: A`, `output: B` | `validate A` (or `validate A using CustomService`) |
| Fan-out / Reduction | `cardinality: ONE_TO_MANY` / `MANY_TO_ONE` | `parse CsvFile` → `enrich Row*` → `summarize Row*` |
| Full-duplex stream | `cardinality: MANY_TO_MANY` | `window Row* (streaming = true)` |
| Query step | `kind: query`, `using: gh`, `operation: observe.pr`, `operationVersion: 1`, `capture: { keyFields: [id] }` | `query PrInput using gh.observe.pr@1 (capture = [id])` |
| Dotted capability | `using: graphql.read`, `operation: execute.query`, `operationVersion: 1` | `query GraphQlQueryRequest using graphql.read/execute.query@1` |
| Command step | `kind: command`, `using: gh`, `operation: merge`, `commandIdGenerator: ...`, `duplicatePolicy: RETURN_RECORDED` | `command MergeReq using gh.merge@1 (id = MergeIdGen, duplicates = return_recorded)` |
| Await modifier | `await: { operationOutput: { type: Pending }, timeout: PT30M, ... }` | Indented `await Pending (timeout = 30m, ...)` under the step |
| Union branch | `input: Decision`, `accepts: [Accepted]` | `match Decision` with `accepted:` / `declined:` arms (`bypass` / `terminal`) |
| Recursion | `pipeline: self` | `pipeline State using self` |
| Plugins / Aspects | `aspects: { persist: { position: AFTER_STEP, config: { targetSteps: [...] } } }` | `plugin persist = ...` + `validate Order and persist` |
| Block bindings | `blockBindings: { ns/block: { cap: { using: conn } } }` | `use block ns/block` with indented `bind cap to conn` |

## Step-by-Step Migration Checklist

1. **Create `pipeline.tpl` next to `pipeline.yaml`** (or in the same `src/main/resources/` or
   `config/` directory).
2. **Keep companion files as YAML or JSON**:
   - Use `runtime (layout = monolith)` or `runtime (layout = modular)` for a simple inline
     layout. Keep external runtime mapping YAML for deployment overrides and named runtime or
     module assignments.
   - `pipeline-composition.yaml`, `openapi.yaml`, `compose.yaml`, and `META-INF/pipeline/blocks.json`
     stay YAML/JSON.
   - `pipeline.idl.json` stays untouched—both `pipeline.yaml` and `pipeline.tpl` resolve to the
     exact same `pipeline.idl.json` lockfile.
3. **Update `blocks.json` (Blocks only)**: change `"resource": "META-INF/pipeline/<name>.yaml"` to
   `"resource": "META-INF/pipeline/<name>.tpl"`.
4. **Update explicit build flags (if set)**: if your `pom.xml` or CLI script passes
   `-Apipeline.config=.../pipeline.yaml`, update it to `pipeline.tpl`. If you rely on automatic
   discovery, no `pom.xml` change is required.
5. **Delete `pipeline.yaml`** (TPF rejects directories containing both `pipeline.tpl` and
   `pipeline.yaml`).
6. **Run your normal build and tests**:
   - Java / Quarkus / Spring: `./mvnw clean verify -Dmaven.repo.local="$PWD/.m2/repository"`
   - Polyglot: `tpf generate pipeline.tpl` followed by your language test suite and `tpf dev`.
   - If `pipeline.idl.json` reports zero diffs and your tests pass, the migration is byte-for-byte
     contract-compatible.
