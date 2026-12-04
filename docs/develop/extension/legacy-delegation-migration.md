# Legacy Delegation Migration

Older TPF examples often describe delegation as annotation-driven Java wiring. Current authoring declares the pipeline contract first in `.tpl` (or canonical v3 YAML).

## Migration Steps

1. Keep `@PipelineStep` only for internal execution services that still need that marker.
2. Move step order, operator references, cardinality, and boundary declarations into `pipeline.tpl`.
3. Replace hidden adapter glue with explicit operators or mappers.
4. Run build-time validation before changing deployment topology.

## Before

```java
@PipelineStep
public Output run(Input input) {
    return legacyLibrary.call(input);
}
```

## After

```tpl
pipeline of Output: main
  call Input (operator = "com.example.LegacyLibrary::call")
    as "call-legacy-library"
```

For the full legacy reference, see [Operator Delegation Reference](/develop/extension/operator-delegation-reference#migration-guide).
