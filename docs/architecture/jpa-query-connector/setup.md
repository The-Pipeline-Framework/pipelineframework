# JPA Query Connector Setup

Choose one provider where the generated query step runs.

For blocking Hibernate ORM/JPA:

```xml
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>query-jpa-connector</artifactId>
    <version>${pipelineframework.version}</version>
</dependency>
```

For Hibernate Reactive:

```xml
<dependency>
    <groupId>org.pipelineframework</groupId>
    <artifactId>query-hibernate-reactive-connector</artifactId>
    <version>${pipelineframework.version}</version>
</dependency>
```

The blocking connector uses the application's JDBC datasource, Hibernate ORM configuration, and JPA
entities. The reactive connector uses the application's reactive datasource and Hibernate Reactive
`Mutiny.SessionFactory`; it does not require Hibernate ORM/JDBC or Panache. Both remain separate from
the [Persistence Plugin](/architecture/persistence), even when they use the same database.

## YAML

Declare a database connector binding in `pipeline.tpl`, then invoke `find.one@1` or `find.many@1` from a `query` step.

For blocking Hibernate ORM/JPA (`jpa.query@1`):

```tpl
java com.example
  bind CustomerRiskLookup
  bind CustomerRiskFacts
  bind RiskDecision

bind AssessCustomerRiskService = java com.example.risk.AssessCustomerRiskService

connector database = jpa.query@1

pipeline of RiskDecision: main
  query CustomerRiskLookup using database.find.one@2 (
    capture = [customerId],
    config  = (
      entity     = "com.example.CustomerRiskEntity",
      where      = (
        customerId = (operator = eq, values = ["input.customerId"]),
        status     = (operator = eq, values = ["ACTIVE"]),
        score      = (operator = gte, values = ["input.minimumScore"]),
        deletedAt  = (operator = isNull, values = [true])
      ),
      orderBy    = (updatedAt = desc),
      limit      = 1,
      projection = (
        customerId    = "customerId",
        riskBand      = "riskBand",
        score         = "score",
        accountStatus = "account.status"
      ),
      result     = single
    )
  ) as "Load Customer Risk Facts"
  assess CustomerRiskFacts using AssessCustomerRiskService as "Assess Customer Risk"
```

The operation version (`@2` above) participates in captured query identity. Bump it when the read meaning changes, such as a predicate or projection change that should not reuse earlier captured facts.

The blocking `jpa.query` provider is offloaded through framework blocking facilities. (Existing `pipeline.yaml` deployments using the legacy top-level `queries:` form remain supported by `query-jpa-connector`.)

For native Hibernate Reactive execution, select the `hibernate.reactive.query@1` provider binding and use `find.one@1` for unary reads or `find.many@1` with a streaming output (`*`) for fan-out reads:

```tpl
connector database = hibernate.reactive.query@1 // use jpa.query@1 for blocking ORM/JPA

pipeline of CustomerRiskFacts: load-risk-facts
  query CustomerRiskLookup using database.find.one@1 (
    config = (
      entity     = "com.example.CustomerRiskEntity",
      where      = (
        customerId = (operator = eq, values = ["input.customerId"]),
        score      = (operator = gte, values = ["input.minimumScore"])
      ),
      projection = (
        customerId = "customerId",
        riskBand   = "riskBand",
        score      = "score"
      ),
      result     = single
    )
  ) as "Load Customer Risk Facts"

pipeline of CustomerRiskFacts*: load-risk-history
  query CustomerRiskLookup using database.find.many@1 (
    config = (
      entity     = "com.example.CustomerRiskEntity",
      where      = (
        customerId = (operator = eq, values = ["input.customerId"])
      ),
      projection = (
        customerId = "customerId",
        riskBand   = "riskBand",
        score      = "score"
      ),
      orderBy    = (observedAt = asc, id = asc),
      uniqueBy   = [id],
      limit      = 10000
    )
  ) as "Load Customer Risk History"
```

`jpa.query` and `hibernate.reactive.query` deliberately remain separate providers. There is no
runtime mode switch and the reactive provider does not implement the legacy automatic JPA path.
Both provider bindings support the same native `find.many` configuration. The blocking provider
uses a cursor on framework workers; the reactive provider uses private bounded demand windows and
does not require Panache. `limit` is an optional positive semantic cap on emitted rows, not a page
size or permission for a transport to collect the complete stream.

## Java records

Use small input and output records that make the read boundary obvious:

```java
package com.example;

public record CustomerRiskLookup(String customerId, int minimumScore) {
}
```

```java
package com.example;

public record CustomerRiskFacts(
    String customerId,
    String riskBand,
    int score,
    String accountStatus
) {
}
```

The output projection supports Java records. The projection keys are output record component names. The projection values are entity property paths.
