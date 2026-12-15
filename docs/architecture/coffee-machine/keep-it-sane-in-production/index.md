# Keep It Sane in Production

Production does not care whether the architecture diagram was elegant. It cares who owns an external call, what a retry means, whether a duplicate is safe, and how an operator reconstructs the story.

## Conversations in this track

- [Is a connector just an adapter with better stationery?](/architecture/coffee-machine/keep-it-sane-in-production/connectors-not-stationery)
- [Who decides connector, plugin, or step?](/architecture/coffee-machine/keep-it-sane-in-production/connector-plugin-or-step)
- [Does reactive mean nobody may block ever again?](/architecture/coffee-machine/keep-it-sane-in-production/reactive-not-a-personality-test)
- [Can one flow melt the downstream system?](/architecture/coffee-machine/keep-it-sane-in-production/backpressure-is-a-promise)
- [Why not just batch every database write across the whole service?](/architecture/coffee-machine/keep-it-sane-in-production/batch-writes-without-breaking-boundaries)
- [Why is upsert on a mutable key so much harder than append-only ignore?](/architecture/coffee-machine/keep-it-sane-in-production/why-upsert-sends-an-invoice)
- [How do immutable flows deal with mutable SaaS directories like WorkOS and Entra ID?](/architecture/coffee-machine/keep-it-sane-in-production/entra-id-doesnt-have-time-travel)
- [Do Neon DB, WorkOS, Stripe, and LLMs all break immutability the same way?](/architecture/coffee-machine/keep-it-sane-in-production/same-boundary-different-shell-partners)
- [What if an S3 file is overwritten or an LLM gives a different answer on replay?](/architecture/coffee-machine/keep-it-sane-in-production/versioned-ingest-and-oracle-drift)
- [If snapshots are immutable, why do leases, VACUUM, and admission budgets still mutate?](/architecture/coffee-machine/keep-it-sane-in-production/leases-vacuum-and-bounded-budgets)
- [Should every failure get another try?](/architecture/coffee-machine/keep-it-sane-in-production/retry-is-not-for-rejection)
- [What if the payment worked but the answer vanished?](/architecture/coffee-machine/keep-it-sane-in-production/idempotency-after-lost-response)
- [Is a dead letter just a log with a sad name?](/architecture/coffee-machine/keep-it-sane-in-production/dlq-and-replay)
- [Can an operator see the whole unpleasant story?](/architecture/coffee-machine/keep-it-sane-in-production/operational-timeline)
