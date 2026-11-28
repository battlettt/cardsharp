# ADR 0005: Dedupe client retries in the scorer

**Status:** accepted. Found by the first chaos run.

## Context

The first local chaos run (SIGKILL the scorers six times and the broker once, under load) passed every exactly-once check in `cmd/audit` but turned up something else: 9 transactions were in the input topic twice.

The cause is the gateway timeout. When the broker went down, some requests waited longer than the gateway's 2-second budget, so the gateway answered 503 ("not stored, retry"). In a few cases the write had in fact landed just after the gateway gave up. The client retried, as it should, and the transaction was written a second time.

Kafka transactions make processing exactly-once from the topic onward. They cannot know that two different records describe the same purchase. Those duplicates would have been scored twice, and a doubled card-testing probe can tip velocity rules into a false alert.

## Decision

Make the scorer an idempotent consumer. Each card's state keeps the last 64 transaction ids applied to it. A transaction whose id is already there is skipped (counted as `outcome="duplicate"`) and changes nothing. Because the id list is part of the card state, it is written to the changelog in the same Kafka transaction and survives restarts.

`cmd/audit` now counts distinct transaction ids, reports how many retried duplicates the input held, and requires each card's `Seen` counter to match the distinct count.

## Consequences

- Retries are near-immediate, so 64 ids per card covers them. A retry of a transaction older than the card's last 64 would be scored again. An ingest-side idempotency key store would close that, at the cost of a lookup per request.
- The same chaos run also showed that the local Redpanda container, which runs in developer mode with fsync turned off, can lose writes it had already acknowledged when it is killed. That is a property of the dev-mode broker, not of cardsharp. The Kubernetes deployment in nightshift runs the broker with fsync on.
