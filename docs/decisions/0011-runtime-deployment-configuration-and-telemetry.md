---
title: Runtime, deployment, configuration, and telemetry are separate dimensions
status: accepted
---

# ADR-0011: Runtime, deployment, configuration, and telemetry are separate dimensions

## Context

Runtime placement, physical packaging, invocation transport, deployment platform, wire
encoding, configuration lifetime, and observability are related but not interchangeable.

## Decision

Runtime layout is logical placement; build topology is physical JAR/module/container
arrangement; transport is `LOCAL`, `REST`, or `GRPC`; platform and wire/envelope protocol
are separate dimensions. Authors declare placement intent through the supported runtime
mapping model; the compiler validates and emits authoritative placement/call metadata.
Runtime mapping does not rewrite Maven topology or change canonical meaning.

The root `pipeline.tpl` may declare `runtime (layout = monolith)` or
`runtime (layout = modular)` as an application default. The compiler defaults a
standalone Java REST/FUNCTION application to monolith placement. An external
`pipeline.runtime.yaml` takes precedence and remains the source for explicit
runtime and module assignments. The TPL frontend admits the syntax and the compiler
resolves logical placement and writes the generated metadata.

Applications start with the simplest supported deployment unit and split only for a real
scale, security, failure-isolation, ownership, or platform need. Portable semantics belong
in `pipeline.yaml`; build-derived capability changes require regeneration; framework
policy/providers belong in runtime/deployment configuration; changing business facts are
typed input.

Telemetry boundary identity and available instrumentation are build-produced. Sampling,
enablement, exporters, backends, and operational thresholds are runtime/deployment policy.
Framework-owned Query observation metadata is the source for Query telemetry. Pure derivation
selects bounded values, while separate metric and tracing adapters emit them: live reported input
and output counts are usage metrics, and live or replayed historical metadata is trace context.
Replay never represents new token consumption.
Build census is a separate compiler-owned ecosystem observation governed by
[ADR-0088](./0088-build-census-is-compiler-owned.md). It never consumes runtime observations
or uses application exporters.

This decision governs `framework/deployment`, runtime mapping, runtime configuration,
telemetry in `framework/runtime*`, packaging, and `docs/deploy`.

## Rationale

Separating these dimensions lets deployment evolve without rewriting business semantics.

## Consequences

- A layout flag alone does not create or merge deployable artifacts.
- Prefer global defaults and exact generated-boundary overrides for real exceptions.
- Release identity and generated semantic contracts pin execution interpretation.
