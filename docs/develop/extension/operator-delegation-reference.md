# Operator Delegation Reference

::: tip Reference Appendix
This is the long-form reference for operator delegation. Start with [External Library Delegation](/develop/external-library-delegation) unless you already know which implementation detail you need.
:::

::: tip Current Reading Path
Use this page for implementation details behind delegated steps. Start with [Operators](/architecture/operators) for the application design model, then return here when wiring an external library or operator boundary.
:::

## Overview

The Pipeline Framework (TPF) uses YAML-driven pipeline configuration, where step generation is driven by YAML configuration rather than by the presence of `@PipelineStep` annotations alone.

## Key Concepts

### YAML is Authoritative

In the new architecture:
- YAML configuration drives step generation
- @PipelineStep annotations only mark internal execution services
- External operator services require **zero user-written Java glue classes when using operator types directly (Option 1)**
- When using domain types (Option 2), you need to provide an `ExternalMapper` implementation

### Two Kinds of Steps

There are two kinds of steps that can be defined in YAML:

1. **Internal Steps**: Refer to services within the application annotated with @PipelineStep
2. **Delegated Steps**: Refer to operators that are NOT annotated with @PipelineStep

### Type Layers for Delegated Steps

When delegation is used, there are four conceptual layers:

```text
Application Domain Types
        ↓
Operator Mapper (App-provided)
        ↓
Operator Entity/DTO Types
        ↓
Operator Transport Mapper (DTO ↔ Proto)
        ↓
Transport Layer (grpc/http/etc.)
```

## YAML Configuration Format

### Internal Steps

To define an internal step that references a service annotated with `@PipelineStep`, declare the contract in `pipeline.tpl`:

```tpl
bind PaymentRecord = java com.app.domain.PaymentRecord
bind PaymentStatus = java com.app.domain.PaymentStatus
bind ProcessPaymentService = java com.app.payment.ProcessPaymentService
bind PaymentRecordMapper = java com.app.payment.PaymentRecordMapper
bind PaymentStatusMapper = java com.app.payment.PaymentStatusMapper

pipeline of PaymentStatus: main
  process PaymentRecord using ProcessPaymentService (
    inboundMapper  = PaymentRecordMapper,
    outboundMapper = PaymentStatusMapper
  ) as "process-payment"
```

### Delegated Steps

To define a delegated step that references an external operator service:

```tpl
pipeline of Vector: main
  embed TextChunk (
    operator       = "com.example.ai.sdk.service.EmbeddingService::embed",
    operatorMapper = "com.app.mapper.ChunkVectorMapper",
    java           = (input = com.app.domain.TextChunk, output = com.app.domain.Vector)
  ) as "embed"
```

### Full Example

Here is a complete `pipeline.tpl` example:

```tpl
module com.app.pipeline
app "My Pipeline App" via grpc

bind ProcessPaymentService = java com.app.payment.ProcessPaymentService
bind PaymentRecordMapper = java com.app.payment.PaymentRecordMapper
bind PaymentStatusMapper = java com.app.payment.PaymentStatusMapper

// Internal step referencing a service annotated with @PipelineStep
pipeline of PaymentStatus: process-payment
  process PaymentRecord using ProcessPaymentService (
    inboundMapper  = PaymentRecordMapper,
    outboundMapper = PaymentStatusMapper,
    java           = (input = com.app.domain.PaymentRecord, output = com.app.domain.PaymentStatus)
  ) as "process-payment"

// Delegated step referencing an external operator service
pipeline of Embedding: embed-text
  embed TextChunk (
    operator       = "com.example.ai.sdk.service.EmbeddingService::embed",
    operatorMapper = "com.app.mapper.TextEmbeddingMapper",
    java           = (input = com.app.domain.TextChunk, output = com.app.domain.Embedding)
  ) as "embed-text"

// Delegated step with mapper fallback (opt-in)
pipeline of ProfileResult: enrich-profile
  enrich ProfileInput (
    operator       = "com.example.profile.service.ProfileService",
    mapperFallback = JACKSON,
    java           = (input = com.app.domain.ProfileInput, output = com.app.domain.ProfileResult)
  ) as "enrich-profile"

// Delegated step without operator mapper (uses operator types directly)
pipeline of EmailResponse: send-email
  send EmailRequest (
    operator = "com.example.email.service.EmailService",
    java     = (input = com.example.email.dto.EmailRequest, output = com.example.email.dto.EmailResponse)
  ) as "send-email"
```

## Creating Internal Services

For internal steps, you still need to create services annotated with `@PipelineStep`:

```java
@PipelineStep
@ApplicationScoped
public class ProcessPaymentService implements ReactiveService<PaymentRecord, PaymentStatus> {
    @Override
    public Uni<PaymentStatus> process(PaymentRecord input) {
        // Implementation
    }
}
```

The annotation is the marker plus Java-local execution hints. Current internal-step contract metadata belongs in YAML.

## Using Operator Delegation

### Option 1 — Use Operator Types Directly

When you want to use the operator's types directly without transformation:

```tpl
pipeline of EmailResponse: send-email
  send EmailRequest (
    operator = "com.example.email.service.EmailService",
    java     = (input = com.example.email.dto.EmailRequest, output = com.example.email.dto.EmailResponse)
  ) as "send-email"
```

Requirements:
- Operator must provide inbound/outbound transport mappers
- Cardinality derived from ReactiveService subtype

### Option 2 — Use Domain Types

When delegating with separate domain types:

```tpl
pipeline of Embedding: embed-text
  embed TextChunk (
    operator       = "com.example.ai.sdk.service.EmbeddingService::embed",
    operatorMapper = "com.app.mapper.TextEmbeddingMapper",
    java           = (input = com.app.domain.TextChunk, output = com.app.domain.Embedding)
  ) as "embed-text"
```

Where the operator mapper is defined as:

```java
public class TextEmbeddingMapper implements ExternalMapper<
    TextChunk,           // Application input type
    EmbeddingRequest,    // Operator input type
    Embedding,           // Application output type
    EmbeddingResult      // Operator output type
> {
    @Override
    public EmbeddingRequest toOperatorInput(TextChunk applicationInput) {
        // Convert from application domain type to operator entity type
        return new EmbeddingRequest(applicationInput.text);
    }

    @Override
    public Embedding toApplicationOutput(EmbeddingResult operatorOutput) {
        // Convert from operator entity type to application domain type
        Embedding result = new Embedding();
        result.vector = operatorOutput.getEmbeddingVector();
        return result;
    }
}
```

## Creating Operator Services

### 1. Execution Service

A plain service implementing one of the reactive service interfaces:

```java
public class EmbeddingService implements ReactiveService<OperatorTextInput, OperatorEmbeddingOutput> {
    @Override
    public Uni<OperatorEmbeddingOutput> process(OperatorTextInput input) {
        // Implementation here
        return Uni.createFrom().item(calculateEmbedding(input));
    }

    private OperatorEmbeddingOutput calculateEmbedding(OperatorTextInput input) {
        // Actual embedding calculation
        return new OperatorEmbeddingOutput(new float[]{0.1f, 0.2f, 0.3f});
    }
}
```

**Important**: Operator services must NOT be annotated with @PipelineStep.

### 2. Entity / DTO / Proto Model

Operator must define:
- Entity (business-level contract)
- DTO
- Proto (or transport model)

### 3. Transport Mappers

Operator must ship:
- InboundMapper (Proto → DTO → Entity)
- OutboundMapper (Entity → DTO → Proto)

Exactly like current TPF-generated mappers.

These mappers are owned by the operator.

### 4. Operator Self-Containment

The operator must be fully transport-ready. It must not depend on:
- Application types
- Application mappers
- TPF annotation processing

It is a pure execution module.

## Validation Rules

At compile time, TPF validates:

| Scenario | Expected |
|----------|----------|
| YAML references internal service without annotation | Fail |
| YAML references annotated service | OK |
| YAML references operator not implementing ReactiveService | Fail |
| Operator without transport mappers | Fails in strict validation mode and may be a warning in relaxed mode, depending on processor settings and mapper discovery |
| Missing operatorMapper when types differ | Fail |
| Missing operatorMapper when types differ + `mapperFallback: JACKSON` + `-Apipeline.mapper.fallback.enabled=true` | OK (Jackson fallback is generated) |
| `mapperFallback: JACKSON` but global fallback option disabled | Fail |
| Annotated service not referenced in YAML | No generation (warning if `pipeline.warnUnreferencedSteps=true`) |

## Processing Options

The following annotation processor options control YAML-driven generation:

| Option | Default | Description |
|--------|---------|-------------|
| `pipeline.config` | (none) | Path to the pipeline YAML configuration file |
| `pipeline.warnUnreferencedSteps` | `true` | Whether to warn about @PipelineStep classes not referenced in YAML |
| `pipeline.mapper.fallback.enabled` | `false` | Global gate for delegated mapper fallback; per-step `mapperFallback: JACKSON` is effective only when this is true |

Example Maven configuration:

```xml
<plugin>
    <groupId>org.apache.maven.plugins</groupId>
    <artifactId>maven-compiler-plugin</artifactId>
    <configuration>
        <annotationProcessorPaths>
            <path>
                <groupId>org.pipelineframework</groupId>
                <artifactId>pipelineframework-deployment</artifactId>
                <version>${tpf.version}</version>
            </path>
        </annotationProcessorPaths>
        <compilerArgs>
            <arg>-Apipeline.config=${project.basedir}/src/main/resources/pipeline.yaml</arg>
            <arg>-Apipeline.warnUnreferencedSteps=true</arg>
            <arg>-Apipeline.mapper.fallback.enabled=true</arg>
        </compilerArgs>
    </configuration>
</plugin>
```

## ExternalMapper Interface

The `ExternalMapper` interface is located in:

```text
org.pipelineframework.mapper.ExternalMapper
```

When implementing an ExternalMapper:
- All four type parameters must be specified
- The `toOperatorInput` method must not return null
- The `toApplicationOutput` method must not return null
- The mapper class should be public and have a public no-arg constructor

## Migration Guide

### From Annotation-Driven to YAML-Driven

**Old approach** (legacy, not used by strict YAML-driven generation):
```java
@PipelineStep(
   inputType = PaymentRecord.class,
   outputType = PaymentStatus.class
)
public class ProcessPaymentService implements ReactiveService<PaymentRecord, PaymentStatus> {
    // Implementation
}
```

**New approach**:
1. Internal steps referenced through `using` in `pipeline.tpl` (or `service` in `pipeline.yaml`) must point to classes annotated with `@PipelineStep`.
2. Delegated steps referenced through `operator` (legacy: `delegate`) must point to operator classes that are **not** annotated with `@PipelineStep`.
3. Reference internal services via `using` and delegated operators via `operator`:

```tpl
bind PaymentRecord = java com.app.domain.PaymentRecord
bind PaymentStatus = java com.app.domain.PaymentStatus
bind ProcessPaymentService = java com.app.payment.ProcessPaymentService

pipeline of PaymentStatus: main
  process PaymentRecord using ProcessPaymentService
    as "process-payment"
```

## Example

Here is a complete example showing both internal and delegated steps:

**pipeline.tpl**:
```tpl
module com.app.payment
app "Payment Processing Pipeline" via grpc

bind ValidatePaymentService = java com.app.payment.ValidatePaymentService

pipeline of FraudCheckResult: main
  // Internal step
  validate PaymentRequest using ValidatePaymentService (
    java = (input = com.app.domain.PaymentRequest, output = com.app.domain.PaymentRequest)
  ) as "validate-payment"

  // Delegated step to external fraud detection service (using domain types with operator mapper)
  detect PaymentRequest (
    operator       = "com.fraud.detection.FraudDetectionService",
    operatorMapper = "com.app.mapper.PaymentFraudMapper",
    java           = (input = com.app.domain.PaymentRequest, output = com.app.domain.FraudCheckResult)
  ) as "detect-fraud"

// Delegated step to external notification service (using operator types directly)
pipeline of NotificationResponse: send-notification
  send NotificationRequest (
    operator = "com.notification.service.NotificationService",
    java     = (input = com.notification.dto.NotificationRequest, output = com.notification.dto.NotificationResponse)
  ) as "send-notification"
```

**ValidatePaymentService.java**:
```java
@PipelineStep
public class ValidatePaymentService implements ReactiveService<PaymentRequest, PaymentRequest> {
    @Override
    public Uni<PaymentRequest> process(PaymentRequest input) {
        // Validation logic
        return Uni.createFrom().item(input);
    }
}
```

## Summary

The YAML-driven architecture provides a more flexible and controlled approach to defining pipeline steps. It separates the concern of step definition from implementation, allows for easy integration of operator services, and maintains all the benefits of the previous annotation-driven approach while adding new capabilities for delegation.
