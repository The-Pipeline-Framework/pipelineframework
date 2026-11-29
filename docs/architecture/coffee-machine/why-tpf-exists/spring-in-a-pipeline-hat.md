---
title: "Isn’t this just Spring wearing a pipeline hat?"
faq:
  id: "spring-in-a-pipeline-hat"
  track: "why-tpf-exists"
  question: "Doesn’t this just reinvent Spring?"
  added: "2026-08-22"
coffeeMachine:
  personas:
    - persona: "spring-sam"
      text: "Put `@Pipeline` on a `@Service`, add three starters, and the architectural debate has been successfully dependency-injected."
    - persona: "enterprise-edna"
      text: "Every framework is a framework, therefore every framework should report to the same architecture committee and share a base class."
    - persona: "platform-priya"
      text: "If both produce a JAR, the difference is clearly a YAML formatting preference."
social:
  poll:
    question: "What is TPF actually trying to own?"
    options:
      - "Spring annotations in YAML"
      - "The office workflow for hats"
      - "Typed business flow"
      - "A new reason to add a starter"
    preferred: "Typed business flow"
fortune:
  quote: "Spring assembles the house; TPF is interested in the load-bearing path through it."
related:
- "pipelines-not-service-layers"
- "not-everything-is-a-pipeline"
- "where-business-logic-lives"
tags:
- "why-tpf-exists"
- "spring"
- "in"
- "pipeline"
- "hat"
---

# Isn’t this just Spring wearing a pipeline hat?

## Elevator answer

**Spring can assemble the beans and host the app. TPF describes the order-to-payment journey and makes its mappings, retries, connectors, and generated adapters somebody's explicit problem.**

<CoffeeMisconceptions />

## The real explanation

Spring already creates objects, loads configuration, opens transactions, serves HTTP, and consumes Kafka quite competently. When somebody says “typed pipeline,” a Java engineer is entitled to ask whether `@Service` has been rediscovered in a hat.

TPF does not treat that experience as wasted. Spring answers, “How do I assemble an application and integrate it with the technologies it uses?” TPF answers a narrower but more persistent question: “How do I describe a typed business flow once, then make the recurring operational consequences of that flow explicit and consistent?” Those are adjacent responsibilities, not competing slogans.

Consider a payment decision. The business function may decide whether a payment is acceptable from a typed request and typed facts. Around that decision sit different concerns: receiving work from a transport, calling an external system, retrying a transient failure, capturing a replayable history, waiting for a correlated completion, publishing an outcome, and placing generated adapters in a runtime. Spring can help implement every one of those concerns. It does not, by itself, insist that they form one build-time checked contract with a shared pipeline model.

That insistence is the point of TPF. YAML-driven compilation owns the flow shape, step order, cardinality, transport and platform choices, connector declarations, and canonical contracts. Business functions remain focused on domain transformations. TPF’s single execution engine owns the noisy imperative shell: retries, backpressure, persistence, telemetry, await handling, reconciliation, and replay. Rather than re-hosting that shell inside Spring or maintaining a parallel Spring code generator, TPF lets ordinary Spring Boot beans join the flow through a thin foreign host starter—keeping Spring’s classpath clean of Quarkus and Mutiny while keeping the business flow out of incidental framework plumbing.

The practical difference appears when a change crosses boundaries. Suppose a pipeline starts locally, later runs distributed in production, or composes a Spring Boot billing step alongside a Python risk model and a Quarkus connector. A conventional Spring application can certainly wire HTTP clients, retry annotations, listeners, and correlation tables by hand, but the evidence is distributed across classes and configuration. TPF makes the change a contract question: are the types, cardinalities, bindings, and failure rules compatible before deployment? Failing earlier is not magic; it is a choice to give the contract and execution engine the responsibility people otherwise give code review and incident retrospectives.

This is also why “TPF replaces Spring” is the wrong migration frame. TPF is not asking a team to discard controllers, repositories, configuration, or the accumulated knowledge that keeps its application alive. It asks the team to decide which business paths benefit from a stronger execution contract, expose those Spring services as typed steps or connector handlers, and move the orchestration plumbing deliberately. Existing framework code remains a legitimate application host, and a pipeline does not turn every application concern into a new religion.

There is a cost. TPF makes more architecture visible up front. A small endpoint that only reads a record may not deserve a pipeline definition, canonical contract, and a host boundary. Spring’s directness is often the better tool there. But once a business path repeatedly accumulates retries, mapper glue, correlation, durable waits, persistence, and operational exceptions, “just another service” tends to become a polite name for a bundle of responsibilities that changes together but is tested separately.

The useful mental model is not “Spring versus TPF.” It is “application composition versus a typed execution contract.” They coexist naturally: Spring assembles the application and its beans, while TPF owns the load-bearing flow through them.

That framing also keeps adoption reversible. A team can begin with one path whose operational cost is already obvious, learn where the model earns its keep, and retain conventional application code around it. If that path never benefits from explicit contracts or durable execution, the team has learned something useful without having to pretend the experiment was a strategic transformation.

## Trade-offs

TPF gains a shared, build-time checked model for a flow and one execution engine across Spring Boot, Quarkus, TypeScript, and Python. It gives up some of the delightful informality of adding one injected dependency and calling it a day. Teams must learn the distinction between business logic, connectors, and runtime behaviour; they cannot use a familiar annotation as camouflage for an undeclared distributed contract.

## When TPF is not a good fit

Do not introduce TPF merely because an application already uses Java and Spring. A straightforward CRUD application, a small internal API, or a feature whose behaviour is wholly local may be clearer as ordinary framework code. It is also a poor fit when a team is unwilling to make flow shape and operational boundaries explicit; the framework’s value comes from that discipline, not from adding another library.
