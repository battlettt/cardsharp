# Chaos results (local, docker compose)

Produced by `make chaos` (`deploy/chaos.sh`) on a MacBook, Redpanda v24.3.6 in a Colima VM (4 CPU, 5 GB). The simulator sent 300 transactions a second through the gateway the whole time.

## What was done to it

- `SIGKILL` a scorer replica 6 times, alternating between the two, 18 seconds apart. No graceful shutdown: the process vanishes mid-batch, holding an open Kafka transaction.
- `SIGKILL` the broker once, under load.
- Then stop the traffic and run `cmd/audit`, which reads every topic from the beginning.

## Run 1: before the dedupe fix

The audit's exactly-once checks all passed, but reading the raw input showed 9 transactions present twice. When the broker died, some gateway requests ran past their 2 second budget and were answered `503 retry`, but the write had landed anyway. The simulator retried, correctly, and the same purchase was stored twice. Kafka transactions cannot know two records are the same purchase, so both would be scored. This led to [ADR 0005](adr/0005-idempotent-consumer-for-client-retries.md): the scorer now remembers each card's last 64 transaction ids and skips repeats, and the audit counts distinct ids.

Run 1 also showed that the dev-mode Redpanda container (fsync off) can lose writes it had already acknowledged when it is killed: at least 17 transactions the gateway had answered 202 for were not in the topic afterwards. That is a property of developer mode. The Kubernetes deployment in [nightshift](https://github.com/battlettt/nightshift) runs the broker with fsync on.

## Run 2: after the fix

```
[PASS] scorer group fully caught up (lag 0)
       read 54515 records: 54477 distinct transactions for 2000 cards, 8 retried duplicates, 30 malformed
[PASS] every card with transactions has committed state (0 missing)
[PASS] no transaction lost (0 unapplied)
[PASS] no transaction applied twice (0 extra applications)
[PASS] no duplicate alerts across 65 alerted transactions (0 duplicates)
[PASS] every alert refers to a real transaction (0 orphans)
[PASS] dead-letter topic holds every malformed record exactly once (30 of 30)
EXACTLY-ONCE HOLDS
```

In run 1, each replica that took over restored about 1,000 card profiles from the changelog in about 1.2 seconds before scoring anything.

## On Kubernetes: the bug the laptop never showed

The same experiment runs weekly on a Kubernetes cluster in [nightshift](https://github.com/battlettt/nightshift)'s proving ground, after a k6 ramp to 12,000 transactions a second, so the audit covers millions of transactions and a broker under real pressure.

Its second run failed the audit: 316 of 2,597,971 transactions were in the input topic but no card profile had applied them, and every example was a card exactly one update behind. The cause was in `RestoreState`. A scorer that takes over partitions rebuilds profiles from the changelog, and it treated one empty one-second poll as "caught up". On a loaded broker a slow fetch looks the same, so the restore sometimes stopped early and those cards resumed from their previous profile while the input offsets had already moved past their last update. The laptop runs never stalled a fetch for a full second, so they never hit it.

The fix (f3d1ef0) reads commit and abort markers so the restore knows when it has reached the last stable offset instead of guessing from silence, treats an empty poll as "wait", and stops the scorer rather than score on a partial restore. `TestRestoreWaitsForASlowBroker` delays the broker's first fetch by 1.5 seconds and fails on the old code with the same symptom.

The next run passed:

```
[PASS] scorer group fully caught up (lag 0)
       read 2573121 records: 2573120 distinct transactions for 200822 cards, 0 retried duplicates, 1 malformed
[PASS] every card with transactions has committed state (0 missing)
[PASS] no transaction lost (0 unapplied)
[PASS] no transaction applied twice (0 extra applications)
[PASS] no duplicate alerts across 992805 alerted transactions (0 duplicates)
[PASS] every alert refers to a real transaction (0 orphans)
[PASS] dead-letter topic holds every malformed record exactly once (1 of 1)
EXACTLY-ONCE HOLDS
```

Full results, including the autoscaling traces: [nightshift docs/results.md](https://github.com/battlettt/nightshift/blob/main/docs/results.md).
