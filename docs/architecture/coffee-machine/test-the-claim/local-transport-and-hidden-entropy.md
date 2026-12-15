---
title: "Why can a flow pass over gRPC in staging and fail under LOCAL transport or replay?"
faq:
  id: "local-transport-and-hidden-entropy"
  track: "testing"
  question: "Why do in-process aliasing and ambient state break transport parity and replay determinism?"
  added: "2026-12-13"
coffeeMachine:
  personas:
    - persona: "test-terry"
      text: "It passed over gRPC in staging, so LOCAL transport is basically the same thing."
    - persona: "mock-molly"
      text: "Mock the clock and UUID in unit tests; production can improvise its own entropy."
    - persona: "functional-fran"
      text: "There is no database client in this class, so the method is obviously pure."
social:
  poll:
    question: "Why did staging pass and LOCAL fail?"
    options:
      - "gRPC hides shared mutations"
      - "LOCAL lacks enterprise YAML"
      - "Cosmic rays in CI"
      - "Insufficient mocks"
    preferred: "gRPC hides shared mutations"
fortune:
  quote: "Remote serialisation can hide mutable aliasing for months; LOCAL transport exposes it before lunch."
related:
- "external-identity-vs-internal-facts"
- "deterministic-time"
- "test-ordering-and-cardinality"
tags:
- "testing"
- "local-transport"
- "determinism"
- "immutability"
---

# Why can a flow pass over gRPC in staging and fail under LOCAL transport or replay?

## Elevator answer

**Because `GRPC` and `REST` secretly give you a deep copy at every serialisation hop, hiding shared mutable state that `LOCAL` transport exposes before lunch. Add a hidden wall clock, a random ID, or an unordered hash iteration, and your pure step starts inventing a brand-new history on every retry.**

<CoffeeMisconceptions />

## The real explanation

A team can run a pipeline over `GRPC` or `REST` for months without realising that a step mutates a nested structure or shares a live reference across hops. Network serialisation quietly acts as an accidental firewall, constructing a fresh value on the far side of every boundary. Switch the exact same pipeline to `pipeline.transport=LOCAL` in a monolith or a fast integration suite, and that accidental copy vanishes: downstream steps, side effects, and retries now share the live in-process object, surfacing any hidden mutation immediately.

The exact discipline depends on the host language — Rust's borrow checker enforces ownership boundaries at compile time, whereas JVM languages rely on defensive copying in constructors and unmodifiable structures — yet the architectural contract stays identical: a step must never rely on transport serialisation to protect its inputs from aliasing.

```mermaid
flowchart LR
    STEP["Pipeline Step"] -->|"GRPC / REST"| WIRE["Serialisation Copy\n(accidentally masks aliasing)"]
    STEP -->|"pipeline.transport=LOCAL"| HEAP["In-Process Reference\n(exposes mutable aliasing)"]
    ENTROPY["Ambient Entropy\n(wall clock, random IDs,\nambient timezone, unordered iteration)"] -->|"leaks into step"| DRIFT["Drifting IDs, Cache Misses,\n& Non-Deterministic Replay"]
    CLEAN["Immutable Value Inputs +\nExplicit Time & Deterministic Keys"] -->|"same input -> same output"| DET["Transport Parity across\nLOCAL, REST, GRPC, and Replay"]
```

Even when values are deeply immutable, a step can still rot from inside through ambient state. Generating random IDs inside a transformation mints a new identity on every retry, turning an idempotent snapshot write into duplicate rows. Reading the host wall clock or system timezone changes cut-offs and date boundaries across pods and replays. Deriving hashes or `ONE_TO_MANY` fan-out ordering from unordered collections makes lineage and primary keys depend on runtime hash seeds rather than business inputs.

Treat `LOCAL` transport as a fast architectural parity probe rather than a weaker stand-in for staging. Derive snapshot and correlation identities deterministically from typed inputs, pass time and locale explicitly from the shell, preserve canonical ordering before hashing or fanning out, and prove determinism by running the flow twice on identical inputs and asserting identical outputs and keys.

## Trade-offs

Enforcing transport parity and explicit inputs removes the convenience of grabbing ambient clocks, random UUIDs, or shared caches anywhere in a step. In exchange, `LOCAL`, `REST`, and `GRPC` topologies execute with identical semantics, and crash recovery or replay reproduces the exact same outputs and snapshot keys.

## When TPF is not a good fit

If a workload is inherently non-reproducible by design, such as an exploratory Monte Carlo simulation, live telemetry sampling, or a stateless interactive preview where transport parity and replayable identity carry no value, enforcing deterministic step contracts adds discipline you do not need.
