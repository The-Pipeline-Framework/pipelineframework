# Object Ingest And Publish

Object ingest lets TPF admit files or object-store keys into a queue-async pipeline without making a business step list folders, poll S3, dedupe keys, or construct async execution ids.

Use it when an object arrival or object listing is the pipeline input. Business steps should receive a domain input such as `CsvPaymentsInputFile` or `RawDocument`; the object shell owns listing, filtering, payload references, identity, and async admission.

Object publish is the output-side counterpart. It lets terminal pipeline values become durable objects without making the final business step group records, name files, write to S3, retry duplicate writes, or report object-write lifecycle state.

```mermaid
flowchart LR
    O[File or object-store entry] --> I[Object Ingest Connector]
    I --> P[Typed Pipeline]
    P --> U[Object Publish Connector]
    U --> D[Durable object]
```

For the common connector authoring model and current catalogue, see the [Connectors Guide](/develop/connectors/).

## Ingest DSL

Declare the source at top level, then bind it to the pipeline input.

```tpl
bind CsvPaymentsInputFile = java org.pipelineframework.csv.common.domain.CsvPaymentsInputFile
bind CsvPaymentFileObjectMapper = java org.pipelineframework.csv.common.mapper.CsvPaymentFileObjectMapper

connector local-files = filesystem.objects@1

source csv-payment-files = object.filesystem (
  binding  = local-files,
  root     = "../input-csv-file-processing-svc/csv",
  prefix   = "",
  include  = ["*.csv"],
  poll     = (enabled = true, interval = 10s, batchSize = 50),
  identity = (fields = [provider, container, key, etag]),
  payload  = (mode = reference)
)

pipeline of PaymentRecord*: main
  from csv-payment-files via CsvPaymentFileObjectMapper
  process CsvPaymentsInputFile
```

The first pipeline step input defines the canonical type emitted by `from`.

### Grouped selection

Object Ingest normally admits each listed object separately. Add `selection.mode: together` when one
poll should admit the selected snapshots as one typed pipeline input. Explicit keys map canonical
record fields to source object keys:

```tpl
bind DocumentSet = java com.example.documents.DocumentSet

pipeline of DocumentManifest: main
  from documents (
    selection = (
      mode = together,
      keys = (
        invoice    = "invoice.pdf",
        attachment = "attachment.pdf"
      )
    )
  )
  describe DocumentSet
```

For a homogeneous selection, `into` names the repeated `payload_ref` field that receives the ordered
references. Source filtering still determines the candidate set, and the existing poll/admission
lifecycle determines whether an empty, singleton, or larger set is available. A singleton is not a
separate error condition. Without `selection`, the existing one-object-per-admission behavior is
unchanged.

#### Example: admit a named document bundle

Use `keys` when the objects have different roles. Field names belong to the canonical contract; source
keys remain boundary configuration:

```tpl
java com.example.documents
  record DocumentSet
    invoice:    payload_ref
    attachment: payload_ref
  record DocumentManifest
    invoiceKey:     string
    attachmentType: string
  bind DescribeDocumentSetService

pipeline of DocumentManifest: main
  from incoming-documents (
    selection = (
      mode = together,
      keys = (
        invoice    = "invoice.pdf",
        attachment = "terms.pdf"
      )
    )
  )
  describe DocumentSet using DescribeDocumentSetService as "Describe document bundle"
```

TPF generates the selection mapper. The service receives the typed bundle, not `ObjectSnapshot` or a
provider-specific filesystem/S3 location:

```java
@ApplicationScoped
@PipelineStep
public final class DescribeDocumentSetService
        implements ReactiveService<DocumentSet, DocumentManifest> {

    @Override
    public Uni<DocumentManifest> process(DocumentSet input) {
        return Uni.createFrom().item(new DocumentManifest(
            input.invoice().key(),
            input.attachment().contentType()));
    }
}
```

#### Example: admit a homogeneous batch

Use `into` when every selected object has the same role. Declare the repeated field with `list<payload_ref>`:

```tpl
java com.example.scans
  record DocumentBatch
    documents: list<payload_ref>
  record BatchIndex
    count: int32
    keys:  list<string>
  bind IndexScanBatchService

pipeline of BatchIndex: main
  from daily-scans (
    selection = (mode = together, into = documents)
  )
  index DocumentBatch using IndexScanBatchService as "Index scan batch"
```

```java
@ApplicationScoped
@PipelineStep
public final class IndexScanBatchService
        implements ReactiveService<DocumentBatch, BatchIndex> {

    @Override
    public Uni<BatchIndex> process(DocumentBatch input) {
        var keys = input.documents().stream().map(PayloadReference::key).toList();
        return Uni.createFrom().item(new BatchIndex(keys.size(), keys));
    }
}
```

Filtering and polling decide which snapshots are present. The service needs no special branch for a
one-element list.

### Standard input

`stdio` is an endpoint variant of the object connector, not a separate console integration. It reads one
EOF-delimited object from standard input and invokes the configured object mapper once. The mapper continues
to own deserialization and the typed input contract.

```tpl
source stdin-input = object.stdio (
  location = (endpoint = "stdin"),
  poll     = (enabled = true, batchSize = 1),
  payload  = (mode = text)
)
```

The stream is non-seekable and is consumed once. A JSON object is a typical input; a JSON collection is also
valid when the declared input contract and existing mapper represent that collection. NDJSON, CSV record framing,
and multiple admissions from one stream are not supported by this endpoint.

```tpl
bind CsvPaymentFileObjectMapper = java org.pipelineframework.csv.common.mapper.CsvPaymentFileObjectMapper
bind ProcessCsvPaymentsInputService = java org.pipelineframework.csv.service.ProcessCsvPaymentsInputService

pipeline of PaymentRecord*: main
  from stdin-input via CsvPaymentFileObjectMapper
  process CsvPaymentsInputFile using ProcessCsvPaymentsInputService as "Process Csv Payments Input"
```

## Projection Mapper

The mapper is explicit application code. TPF owns the object shell; the application owns how an object snapshot becomes a domain input.

```java
public final class CsvPaymentFileObjectMapper
    implements ObjectSnapshotMapper<CsvPaymentsInputFile> {

  @Override
  public CsvPaymentsInputFile map(ObjectSnapshot snapshot) {
    return new CsvPaymentsInputFile(new File(snapshot.localPath()));
  }
}
```

The `localPath` projection above is retained for existing filesystem applications, but it is not a
portable content contract. A neutral downstream connector consumes `snapshot.reference()` through
`PayloadMaterializer`; only the binding-owned object-source operation interprets `container`,
`key`, or other provider location metadata. The filesystem and S3 object sources support this bounded
materialization path. Standard input rejects reference materialization; an unsupported source fails
explicitly rather than leaking its location into application mapper code.

Filesystem materialization reopens the referenced file, enforces `maxBytes` before and during the
read, verifies its SHA-256 checksum, closes the input before completion, and returns immutable
bytes. It is repeatable while the referenced file and binding provenance remain unchanged. Standard
input remains single-consumption and cannot truthfully offer repeatable reference materialization
without first transferring ownership to durable storage.

`maxBytes` is a hard materialization bound, not a retry or buffering control. A filesystem object
that exceeds it fails with TPF's non-retryable failure classification: retrying the same immutable
payload cannot make it smaller. Other read failures retain their normal classification because their
cause may be transient. Object Publish has its own independently configured output bound; increasing
that bound does not change the admitted input limit.

S3 materialization uses the canonical bucket, key, optional version ID, size, and ETag captured in the
reference. It enforces `maxBytes` against the captured size, current object metadata, and returned bytes.
Ingested references use the S3 ETag as their immutable object fingerprint; Object Publish references use
TPF's SHA-256 content checksum. A mismatch fails instead of silently materializing a different object.
The bytes are staged into the same invocation-scoped local workspace as any other provider, so authored
file services remain storage neutral.

## Ordinary File Services

The `file` representation lets an ordinary business service work with `java.nio.file.Path` while the
canonical pipeline contract remains a `payload_ref`. Both boundary records opt into the same mapping;
no application `Mapper` or new step kind is involved:

```tpl
record SourceDocument
  content: payload_ref
  mapping file to java java.nio.file.Path (maxBytes = 52428800)

record RenderedDocument
  content: payload_ref
  mapping file to java java.nio.file.Path (
    target   = rendered-documents,
    maxBytes = 52428800
  )
```

The generated facade materializes bounded bytes into an invocation-scoped workspace, calls the
authored `Path -> Path` service, publishes its result through the named Object Publish target, and
returns the resulting `PayloadReference`. `ONE_TO_MANY` uses the same adapter with a `Path -> Multi<Path>`
service. Output paths must resolve to regular files inside that workspace; cleanup runs on completion,
failure, and cancellation.

The publish target must declare the Connector binding that owns the returned reference. The source
must likewise declare its binding when its reference will cross into another connector. The default
v1 publication key is the output filename; `options.key` overrides it when a stable application key
is required. Filename-derived keys are a default convention, not pipeline semantics.

### Materialize several named inputs for a typed service

A grouped record may map several `payload_ref` fields to one ordinary Java record of `Path` values.
This is an input-only representation: the authored service returns an ordinary typed pipeline value,
so no files are republished on its output boundary.

```tpl
bind PrepareInvoiceAnalysisService = java com.example.invoice.PrepareInvoiceAnalysisService

record InvoiceFiles
  documentId:       uuid
  originalFilename: string
  invoice:          payload_ref
  catalogue:        payload_ref
  mapping file to java com.example.invoice.MaterializedInvoiceFiles (
    fields   = [documentId, originalFilename, invoice, catalogue],
    // Optional when the record also carries a reference unchanged for downstream use.
    // materializeFields = [invoice, catalogue],
    maxBytes = 52428800
  )

record InvoiceAnalysisRequest
  documentId:  uuid
  invoiceText: string

pipeline of InvoiceAnalysisRequest: main
  prepare InvoiceFiles using PrepareInvoiceAnalysisService as "Prepare invoice analysis"
```

```java
public record MaterializedInvoiceFiles(
    UUID documentId,
    String originalFilename,
    Path invoice,
    Path catalogue
) {}

@ApplicationScoped
@PipelineStep
public final class PrepareInvoiceAnalysisService
        implements ReactiveService<MaterializedInvoiceFiles, InvoiceAnalysisRequest> {

    @Override
    public Uni<InvoiceAnalysisRequest> process(MaterializedInvoiceFiles files) {
        return Uni.createFrom().item(() -> prepare(files.invoice(), files.catalogue()));
    }
}
```

`options.fields` is ordered and must name every field in the canonical record in the representation
record's constructor order. By default every `payload_ref` field becomes a `Path`; `materializeFields`
may select a subset, leaving unselected `payload_ref` fields reference-typed in the representation
record. Ordinary scalar fields pass through unchanged. The generated facade materializes the selected
references into one invocation workspace, applies `maxBytes` to their combined materialized size, invokes the service, and removes the workspace
on completion, failure, or cancellation. The authored service receives no connector registry,
materializer, provider location, or storage-specific object.

### Example: normalize one file

The pipeline contract remains records containing `payload_ref`, while the authored step sees only
`Path`. The output target can be filesystem, S3, or another Object Publish provider:

```tpl
bind NormalizeDocumentService = java com.example.documents.NormalizeDocumentService

publish normalized-documents = object.filesystem (
  binding = local-files,
  root    = "./out/normalized"
)

record SourceDocument
  content: payload_ref
  mapping file to java java.nio.file.Path (maxBytes = 10485760)

record NormalizedDocument
  content: payload_ref
  mapping file to java java.nio.file.Path (
    target   = normalized-documents,
    maxBytes = 10485760
  )

pipeline of NormalizedDocument: main
  normalize SourceDocument using NormalizeDocumentService as "Normalize document"
```

```java
@ApplicationScoped
@PipelineStep
public final class NormalizeDocumentService implements ReactiveService<Path, Path> {

    @Override
    public Uni<Path> process(Path input) {
        return Uni.createFrom().item(() -> {
            Path output = input.resolveSibling("normalized-" + input.getFileName());
            Files.writeString(output, Files.readString(input).strip());
            return output;
        }).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }
}
```

`normalized-...` becomes the default publication key because it is the returned filename. For a
singleton destination such as `latest.txt`, set `options.key: latest.txt` on the output mapping.

Structured records may also carry ordinary context across a file transformation. Declare ordered
`fields` on both mappings, select the input references to stage with `materializeFields`, and select
the returned `Path` fields to publish with `publishFields`. The authored input/output records replace
only those selected fields with `Path`; scalar fields and unselected `payload_ref` fields pass through
unchanged. `carryFields` may name unchanged canonical fields to copy directly from input to output,
so the authored result need only contain newly produced values. This form is ONE_TO_ONE and keeps correlation data beside a conditionally produced file
without exposing connector or materializer APIs to the service.

### Example: expand one archive into many files

`ONE_TO_MANY` lets one materialized file produce several published objects. Each returned path is
published independently, so meaningful output filenames make useful default keys:

```tpl
bind ExtractArchiveService = java com.example.archive.ExtractArchiveService

publish extracted-documents = object.filesystem (
  binding = local-files,
  root    = "./out/extracted"
)

record UploadedArchive
  content: payload_ref
  mapping file to java java.nio.file.Path (maxBytes = 104857600)

record ExtractedDocument
  content: payload_ref
  mapping file to java java.nio.file.Path (
    target   = extracted-documents,
    maxBytes = 20971520
  )

pipeline of ExtractedDocument*: main
  extract UploadedArchive using ExtractArchiveService as "Extract archive"
```

```java
@ApplicationScoped
@PipelineStep
public final class ExtractArchiveService implements ReactiveStreamingService<Path, Path> {

    @Override
    public Multi<Path> process(Path archive) {
        return Multi.createFrom().deferred(() ->
            Multi.createFrom().iterable(extractIntoSiblingFiles(archive)))
            .runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }
}
```

The framework validates every returned path against the invocation workspace, publishes each bounded
file, and cleans the workspace on completion, failure, or cancellation. These examples explicitly
offload blocking file work; a reactive event-loop thread must not perform `Files` or archive I/O.

## Publish DSL

Declare the target at top level, then bind terminal pipeline output to it.

```tpl
bind PaymentOutput = java org.pipelineframework.csv.common.domain.PaymentOutput
bind CsvPaymentOutputPublishMapper = java org.pipelineframework.csv.common.mapper.CsvPaymentOutputPublishMapper

publish csv-payment-output-files = object.filesystem (
  binding     = local-files,
  root        = "../input-csv-file-processing-svc/csv",
  keyTemplate = "{groupKey}.out",
  contentType = "text/csv",
  grouping    = (maxOpenGroups = 1)
)

pipeline of PaymentOutput*: main
  finalize PaymentOutputBranch* terminal
  to csv-payment-output-files via CsvPaymentOutputPublishMapper
```

`to <target>` attaches Object Publish to terminal pipeline output. It is not a user-authored step, so the pipeline still ends at the last business transition.

### Standard output

Use the same object publish mapping with a `stdio` target to write mapper-rendered payload bytes to standard output:

```tpl
publish stdout-output = object.stdio (
  location = (endpoint = "stdout")
)
```

TPF flushes the output session at completion and never closes stdout. Standard output is non-atomic: emitted bytes
cannot be rolled back after a failure. Keep diagnostics and framework logs on stderr so a command such as
`echo '{"name":"Mariano"}' | ./run-demo | jq .` remains machine-readable.

The [Stdio Object Demo](https://github.com/The-Pipeline-Framework/pipelineframework-examples/tree/main/stdio-object-demo)
is the Unix endpoint reference. CSV
Payments remains the filesystem object ingest/publish reference, while Search includes the S3 object-ingest mapping.

```tpl
java org.pipelineframework.csv.service
  bind ProcessApprovedPaymentStatusService
  bind ProcessUnapprovedPaymentStatusService
  bind ProcessFinalizePaymentOutputService

bind PaymentOutputMapper = java org.pipelineframework.csv.common.mapper.PaymentOutputMapper

union PaymentStatus
  approved:   ApprovedPaymentStatus
  unapproved: UnapprovedPaymentStatus

union PaymentOutputBranch
  approved:   ApprovedPaymentOutput
  unapproved: UnapprovedPaymentOutput

pipeline of PaymentOutput*: main
  match PaymentStatus* to PaymentOutputBranch*
    approved of ApprovedPaymentOutput:
      process ApprovedPaymentStatus using ProcessApprovedPaymentStatusService as "ProcessApprovedPaymentStatus"
    unapproved of UnapprovedPaymentOutput:
      process UnapprovedPaymentStatus using ProcessUnapprovedPaymentStatusService as "ProcessUnapprovedPaymentStatus"
  // Required here: adapts the final local domain result to the object-output contract.
  // This is separate from 'to <target> via <Mapper>', which renders published object payloads.
  finalize PaymentOutputBranch* using ProcessFinalizePaymentOutputService (outboundMapper = PaymentOutputMapper) as "Finalize Payment Output" terminal
```

The output contract must match the last step output type. For an object output, the terminal step also declares
`outboundMapper` when its local domain result must be adapted to that contract. The top-level
`output.consumes.mapper` has a different job: it renders the already-adapted terminal values into object payloads.
Neither mapper is a `java` binding. Local service and operator Java input/output types are inferred from their
signatures and mapper resolution; use `java` only for an explicit Java assertion or a framework-owned/remote binding.

## CSV Payments Shape

CSV Payments uses both sides of the object shell in the default path.

| Concern | Legacy file-step path | Connector-first path |
| --- | --- | --- |
| Source discovery | `ProcessFolderService` listed folders as a business step. | Object Ingest lists and admits source objects, then submits deterministic queue-async executions. |
| CSV parsing | `ProcessCsvPaymentsInputService` parsed the selected file. | The paged OpenCSV source opens the pinned object at a provider-owned checkpoint and emits parser-valid logical records on demand. |
| Provider wait | `Await Payment Provider` dispatched one interaction per row. | `Process Csv Payments Input` emits each parsed row through deferred completion; TPF coordinates itemised completion through durable await units and a live session when the queue-async transition is active. |
| Output file | `ProcessCsvPaymentsOutputFileService` grouped and wrote final files. | Object Publish stages bounded page parts, then composes them in page order into one `{groupKey}.out` after exhaustion. |
| Reader pacing | `BlockingIteratorPacer` throttled the old path as a fallback. | Backpressure controls demand inside the open page; `paging.maxRecords` bounds transition ownership and replay between pages. |

The business pipeline therefore ends at the last domain transition, not at a file-writing step:

```text
Object Ingest
  -> Process Csv Payments Input [paged ONE_TO_MANY + deferred completion]
  -> Process Approved Payment Status / Process Unapproved Payment Status
  -> Finalize Payment Output [terminal branch join]
  -> Object Publish [page parts -> final object]
```

`Object Ingest` and `Object Publish` are framework-owned I/O shells around the pipeline. They are not replacement names for user-authored steps.

The parser pace in the connector-first path is reactive. The OpenCSV provider still owns CSV cursor interpretation, but it emits records only as the pipeline requests them. A page checkpoint becomes eligible only after normal publisher completion and resource release; failure or cancellation cannot advance it. Paging therefore bounds source progress without turning the page into a list or delaying an admitted item's downstream progress.

## Publish Mapper

Application code renders terminal values into object payload chunks. TPF owns grouping, key templating, provider selection, write idempotency, backpressure, telemetry, and lifecycle reporting.

The following generic mapper is separate from the CSV Payments YAML above. That application binds `CsvPaymentOutputPublishMapper`, which also supplies page rendering for its paged output.

```java
public final class ExampleStreamingPaymentOutputMapper
    implements StreamingObjectPublishMapper<PaymentOutput> {

  @Override
  public String groupKey(PaymentOutput item) {
    return item.getCsvPaymentsOutputFilename();
  }

  @Override
  public ObjectPublishGroupRenderer<PaymentOutput> openGroup(String groupKey, PaymentOutput firstItem) {
    return new ObjectPublishGroupRenderer<>() {
      private long count;

      @Override
      public String contentType() {
        return "text/csv";
      }

      @Override
      public ObjectPayloadChunk onItem(PaymentOutput item) {
        count++;
        return new ObjectPayloadChunk(renderCsvRow(item));
      }

      @Override
      public Map<String, String> finalMetadata() {
        return Map.of("recordCount", String.valueOf(count));
      }
    };
  }
}
```

For a paged source, the terminal mapper implements `PagedStreamingObjectPublishMapper<T>`.
`openPageGroup` renders only a page's body; `groupPrefix` and `groupSuffix` render once around
the composed object, and `combinePageMetadata` folds bounded metadata across pages. CSV
Payments puts its header in `groupPrefix` and omits the per-page writer header from each body,
so ten page parts still produce one CSV header and one final object.

## Connectors

Add the connector library where object ingest or publish runs:

```xml
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>object-ingest-connector</artifactId>
    <version>${pipelineframework.version}</version>
</dependency>
```

V1 object source and target connectors:

| Connector | Purpose |
| --- | --- |
| `filesystem` | Local folders, tests, CSV-style batch inputs and output files. |
| `s3` | AWS S3-compatible object listing, text/reference payload admission, and object publication. |

S3 `location` values select the bucket, prefix, and region; they cannot override the S3 endpoint. This prevents a pipeline mapping or runtime request from redirecting framework credentials. Applications that use an S3-compatible endpoint configure an `S3Client` at application bootstrap and register the corresponding source or target provider directly.

The YAML field remains `provider` in v1 because it selects the Java `ObjectSourceProvider`
or `ObjectTargetProvider` implementation behind the connector. `ObjectTargetProvider` uses JDK
`CompletionStage`, not Mutiny or Quarkus types. The user-facing category is connectors because these
libraries own I/O boundary behavior, not pipeline side-effect semantics.

S3 text ingest example:

```tpl
source search-documents = object.s3 (
  bucket  = "tpf-search-documents",
  prefix  = "raw/",
  include = ["**/*.txt", "**/*.md", "**/*.html"],
  payload = (mode = text, maxBytes = 1048576, charset = "UTF-8")
)
```

S3 publish example:

```tpl
publish search-results = object.s3 (
  location    = (bucket = "tpf-search-results", prefix = "rendered/", region = "us-east-1"),
  keyTemplate = "{groupKey}.json",
  contentType = "application/json"
)
```

## Runtime Requirements

Object ingest v1 requires `pipeline.orchestrator.mode=QUEUE_ASYNC`. TPF submits each mapped input with a deterministic idempotency key derived from object identity, so duplicate listing results resolve to existing async executions.

Object Publish also targets queue-async terminal output. Streaming terminal output must use `StreamingObjectPublishMapper<T>`; the batch `ObjectPublishMapper<T>` remains for unary/small compatibility only. For a paged source, Object Publish commits attempt-safe page-part manifests before the page advances and composes them with bounded memory after exhaustion. The final object is published before the queue-async execution is marked successful, so a successful execution does not silently miss its configured output object.

FUNCTION pipelines are rejected in v1. Quarkus currently hosts the bootstrap, but the ingest runner and provider SPI are plain Java so a Spring Boot host can wire the same semantics later.

## Observability Proof

Object I/O emits metrics for aggregate health and replay/span events for high-cardinality investigation.

Use metrics to answer SLO questions:

1. Are source objects being listed and admitted? Check `tpf.object_ingest.listed.objects.total`, `tpf.object_ingest.submitted.total`, `tpf.object_ingest.duplicate.total`, and `tpf.object_ingest.failed.total`.
2. Are terminal values being published? Check `tpf.object_publish.grouped.items.total`, `tpf.object_publish.published.total`, `tpf.object_publish.published.bytes.total`, `tpf.object_publish.failed.total`, and `tpf.object_publish.write.duration`.
3. Is the await boundary draining? Check `tpf.await.completion.admitted.total`, `tpf.await.completion.early_held.total`, `tpf.await.resume.released.total`, and `tpf.await.completion.dropped.total`.

Use replay to answer per-run questions:

1. Which source object was admitted?
2. Which deferred completion, if any, parked the execution in an Await unit?
3. Which completions were admitted, held, dropped, or released?
4. Which output object key was published?

The built-in CSV Payments replay is the reference connector-first proof. In the captured 1k run,
Object Ingest admitted one source object, the approved and unapproved status paths started before
parser emission finished, `Finalize Payment Output` carried both paths forward, and Object Publish
wrote the terminal output object before success. See [Replay And Live Topology](/operate/observability/replay#csv-payments-built-in-proof) for the measured timings.

See [Metrics](/operate/observability/metrics), [Await Boundary Operations](/operate/await-boundaries), and [Replay And Live Topology](/operate/observability/replay).

## Example Configs

- CSV Payments connector-owned input/output path:
  [`config/pipeline.yaml`](https://github.com/The-Pipeline-Framework/csv-kafka-payments/blob/main/config/pipeline.yaml)
- Search S3 text ingest: [`search/config/pipeline.s3-object-ingest.yaml`](https://github.com/The-Pipeline-Framework/pipelineframework-reference-implementations/blob/main/search/config/pipeline.s3-object-ingest.yaml)

See [Field Materialization](/architecture/materialization) for related claim-check payload representation.
