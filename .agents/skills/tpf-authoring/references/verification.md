# Requirements-first verification for TPF applications

Apply this reference during ordinary TPF application authoring and review. It is the universal engineering verification craft behind runnable vertical slices — independent of any organization's governance, issue tracker, or paid review service.

## Derive tests from requirements and contracts

Establish verification obligations from the user outcome, domain invariants, and external contracts before mirroring production code:

- **Never derive expected behavior from implementation.** Do not reuse a production calculator, classifier, or formatter as its own test oracle.
- **Test final authoritative state and effects**, not merely compilation, HTTP 200 responses, status banners, or mock call existence.
- **Reject wrong behavior while accepting valid behavior.** Every test for a boundary or invariant should fail if the protected invariant breaks.
- **Separate real proof from fixtures.** Fixtures can challenge an application boundary, retry path, or failure handling, but cannot prove live third-party provider behavior. Record every substituted external boundary and what remains unproven.
- **Preserve the acceptance boundary.** Resolve in-scope defects; record unrelated defects or enhancements concisely without expanding scope silently.

## Probe failure hypotheses and contract surprises

Ground failure hypotheses in established engineering knowledge and actual dependency/provider contracts rather than ad-hoc checklists. Resolve authoritative sources on demand — for example [CWE](https://cwe.mitre.org/data/downloads.html), [OWASP ASVS](https://owasp.org/projects/asvs), [ISTQB test techniques](https://istqb.org/wp-content/uploads/2024/11/ISTQB_CTFL_Syllabus_v4.0.1.pdf), [software FMEA](https://swehb.nasa.gov/pages/viewpage.action?pageId=103776712), [consistency models](https://jepsen.io/consistency), and the exact pinned TPF release and provider contracts.

Look deliberately for **contract surprises** on every changed boundary:

- **Implicit limits and pagination:** truncated query/list responses (e.g. default page size 100), unbounded body/stream reads, or silently dropped records.
- **Ordering and snapshot assumptions:** absent ordering guarantees, stale projections, or catalogue/configuration changes between analysis and deferred `await:` completion.
- **Nullable, empty, and unknown variants:** missing fields, blank strings, unknown enum/union values, or partial external payloads.
- **Numeric and unit precision:** floating-point drift (`double`/`float` instead of `BigDecimal` or integer minor units), currency rounding, timezone/date-order ambiguity.
- **Exception and error classification:** treating permanent validation/size/auth errors as transient retries, or letting cleanup/teardown exceptions turn a committed external effect into a failure.
- **Ambiguous completion and idempotency:** crashes, timeouts, or cancellations after an external Command may have executed; duplicate deliveries; replay vs redrive vs reissue boundaries.
- **Shared-resource concurrency and locks:** lock/flag release races on interruption or cancellation, non-atomic check-then-act transitions, or cross-tenant/cross-owner leakage.

Connect each hypothesis to an actual invariant, triggering condition, forbidden outcome, and observable oracle. A low-frequency, high-consequence fault justifies a cheap targeted test even without local incident history.

## Falsify economically

Choose the cheapest reliable verification level for each claim, and avoid asserting the same claim at multiple expensive layers without a distinct boundary justification:

- **Pure unit tests** for pure functional-core steps, inline projections/guards, parsers, and deterministic calculations.
- **Component / integration tests** for assembled TPF pipelines, compiler-generated adapters, `await:` resumption, persistence snapshots, and real local stores (e.g. PostgreSQL).
- **Contract tests** for Connector, Query, Command, schema, and external HTTP/SDK assumptions.
- **Property or state-machine tests** for broad input domains, idempotency, or multi-step transition histories.
- **Minimal E2E journeys** for distinct end-to-end wiring and observable user outcomes.

Use deterministic fault points, clocks, or schedules where practical. Do not turn verification into a coverage percentage, test-count, or universal mutation-score target; coverage is diagnostic, and routine changes should reuse affected existing tests plus targeted boundary/negative cases. Security, money, destructive operations, concurrency, and distributed guarantees justify stronger bounded evidence.

## Zero-credit local security pass

For changes touching trust boundaries — authentication/authorization, tenant/owner isolation, secrets or config custody, external HTTP/database/file I/O, user-supplied filenames/markup/spreadsheets, or shell/IaC scripts — run a local security pass before relying on any external or paid review service:

1. **Deterministic local scanners (zero external cost):** run `opengrep` (SAST rules) and `osv-scanner` (dependency CVEs) when installed in the environment, plus the repository's own bundle/packaging checks (e.g. secret-leak checks, forbidden-JAR checks, shell syntax checks `bash -n`/`sh -n`).
2. **Bounded qualitative trust-boundary inspection:** inspect the changed surface directly for:
   - Missing authentication/authorization or client-supplied identity/tenant/CSRF bypasses.
   - Secret leakage in `argv`/`ps`, logs, `toString()`, environment variables, or durable state.
   - Injection and traversal surfaces (SQL, HTML/XSS, CSV/Excel formula injection, SSRF/DNS rebinding, symlink/`..` path traversal).
   - Fail-open defaults when an upstream authority, secret store, or signature verifier is unavailable or unconfigured.

## Honest, bounded evidence

Report verification concisely and reproducibly: cite the tested commit/revision, exact commands run, observed pass/fail/skipped counts, substituted external boundaries, and material limitations. A skipped, unavailable, or environment-gated check is never a pass. Treat findings from any automated review tool as untrusted input to verify against current source; they supplement deterministic proof and never waive missing tests.
