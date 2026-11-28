# ADR 0001: Exactly-once scoring with Kafka transactions

**Status:** accepted

## Context

A fraud scorer that crashes halfway through a batch has three ways to get things wrong:

1. **Lose a transaction.** It commits the consumer offset but dies before writing the card's new profile. The next replica never sees that purchase, so the card's history has a hole in it.
2. **Count a transaction twice.** It writes the new profile but dies before committing the offset. The next replica processes the same purchase again, and the velocity rule now sees five transactions where there were four.
3. **Alert twice.** Same as 2, but the duplicate is an alert, so an analyst works the same case twice or a customer gets two texts.

At-least-once delivery with "make the consumer idempotent" is the usual answer. Here the consumer's output is the input to its own next decision (the card profile), so idempotency would mean versioning every profile write against the offset that produced it. That is a hand-built transaction system.

## Decision

Each poll is one Kafka transaction (franz-go `GroupTransactSession`, KIP-447). Inside it the scorer writes:

- the alerts for that batch,
- the new state of every card it touched, to the compacted `cardsharp.card-state` changelog,
- the consumer-group offsets for the records it consumed.

All three commit together or abort together. Consumers of alerts and state read with `isolation.level=read_committed`, so aborted writes are invisible.

The in-memory profiles are only a cache of the changelog. When a replica is assigned a partition, it rebuilds that partition's cards from the changelog up to the last stable offset before scoring anything. When a batch aborts, Kafka rewinds the offsets, so the scorer also restores the in-memory profiles it touched from a snapshot taken at the start of the batch. Without that rollback the retried batch would be applied on top of its own aborted effects.

## Consequences

- A replica can be SIGKILLed at any instant. `cmd/audit` checks this after a chaos run by comparing every card's `Seen` counter in the changelog with the number of distinct transactions for that card in the input topic.
- Latency floor: an alert is only visible once its transaction commits, which costs one extra round trip to the transaction coordinator per batch. Batching (up to 1,000 records per poll) spreads that cost.
- The changelog and the input topic must have the same partition count, and the scorer writes changelog records to the same partition number it read from. `EnsureTopics` refuses to start if the counts differ.
- This does not cover duplicates that are already in the input topic (a client retry that landed twice). That is a different problem, solved in ADR 0005.
