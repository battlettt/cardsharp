# ADR 0002: Card state lives in a compacted changelog, not Redis or Postgres

**Status:** accepted

## Context

Every decision needs the card's profile: running average spend, hour-of-day habits, recent transactions, home location. Lookups happen on every transaction, so they have to be fast, and they have to stay consistent with the offsets (ADR 0001).

Options:

| Option | Lookup | Consistent with offsets | Extra system to run |
|---|---|---|---|
| Redis | network round trip | no: Redis writes cannot join a Kafka transaction | yes |
| Postgres | network round trip | only with an outbox and manual offset storage | yes |
| In-memory, rebuilt from a compacted Kafka topic | map lookup | yes, the changelog write is part of the transaction | no |

## Decision

Keep profiles in memory, partitioned exactly like the input. Transactions are keyed by card, so all of a card's transactions arrive on one partition and only one replica ever holds that card. Persist every update to `cardsharp.card-state`, a compacted topic, inside the same transaction. Kafka keeps the latest value per card and drops older ones, so restoring a partition reads roughly one record per card.

This is the same design as a Kafka Streams state store, written out by hand so every step is visible and testable.

## Consequences

- Scoring plus profile update takes about 1.7 µs per transaction in the benchmark. Writing the profile as JSON for the changelog takes about 9.6 µs, so serialization, not scoring, is the cost to optimize first (a binary encoding would be the next step).
- Restore time after a rebalance grows with the number of cards per partition. In the local chaos run, a replica restored about 1,000 cards in about 1.2 seconds.
- Profiles are capped (last 48 recent transactions, 32 card-present visits, 96 known merchants, 64 transaction ids) so a card's state stays a few kilobytes no matter how long it has existed. A unit test fails if a busy card's state goes over 4 KB.
