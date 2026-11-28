# Architecture

```mermaid
flowchart LR
    sim[simulator<br/>2,000 cardholders, 4 attack patterns] -->|HTTP batches| gw[gateway]
    k6[k6 load test] -->|HTTP| gw
    gw -->|acks=all, keyed by card| T[(cardsharp.txns<br/>12 partitions)]
    sim -. buggy producer .->|malformed records| T
    T --> sc[scorer x N<br/>exactly-once]
    sc -->|same Kafka transaction| A[(cardsharp.alerts)]
    sc -->|same Kafka transaction| S[(cardsharp.card-state<br/>compacted)]
    sc -->|same Kafka transaction| D[(cardsharp.dlq)]
    S -->|restore on assignment| sc
    sim -->|delayed ground truth| C[(cardsharp.chargebacks)]
    T --> sl[sleuth<br/>common point of purchase]
    C --> sl
    sl --> R[(cardsharp.merchant-risk<br/>compacted)]
    R -->|global table| sc
    A --> con[console<br/>gRPC + live web]
    C --> con
    R --> con
```

## Services

| Service | Replicas | What it does | State |
|---|---|---|---|
| `gateway` | any | Validates transactions (any schema version), writes them to Kafka keyed by card, returns 202 only after `acks=all`. A batch is accepted whole or not at all. | none |
| `scorer` | up to the partition count | Scores each transaction against the card's profile and writes alerts, profile updates and offsets in one Kafka transaction. Skips retried duplicates. | per-card profiles, rebuilt from the changelog |
| `sleuth` | 1 | Finds compromised terminals from chargebacks and publishes verdicts. | rebuilt from topics on start |
| `console` | any | Materializes alerts, chargebacks and verdicts. Serves gRPC (with reflection) and a live web page over server-sent events. Exports consumer lag. | rebuilt from topics on start |
| `simulator` | 1 | Replays a generated card economy at a fixed rate, with 3% legacy v1 messages and a trickle of malformed ones. | none |
| `audit` | job | Proves exactly-once after the fact from the topics alone. | none |
| `eval` | job | Replays the world offline through the same scoring code and writes `docs/eval.md`. | none |

## Topics

| Topic | Partitions | Policy | Key |
|---|---|---|---|
| `cardsharp.txns` | 12 | delete, 90 days | card id |
| `cardsharp.card-state` | 12 (must equal txns) | compact | card id |
| `cardsharp.alerts` | 6 | delete, 90 days | card id |
| `cardsharp.chargebacks` | 3 | delete, 90 days | card id |
| `cardsharp.merchant-risk` | 1 | compact | merchant id |
| `cardsharp.dlq` | 1 | delete, 7 days | original key |

## The life of one transaction

1. A terminal POSTs a batch to the gateway. Each item is decoded (v1 is upgraded to v2 cents) and validated. One bad item rejects the batch with the item's index.
2. The gateway produces the batch with `acks=all` and a `cs-ingest-ms` header, and answers 202 only when the broker has acknowledged it. If the broker is slow it answers 503 with `Retry-After`.
3. A scorer replica owns the partition the card hashes to. It already holds the card's profile in memory, restored from the changelog when it was assigned the partition.
4. If the transaction id is one of the card's last 64, it is a client retry and is skipped. Otherwise each of the eight rules looks at the transaction against the profile and returns a probability and a reason. The noisy-OR of those is the score; 0.60 is review, 0.85 is block.
5. The profile is updated. Velocity counters see every transaction; the long-term habits only learn from transactions that raised no alert, so a fraudster cannot teach the profile that 3am gift cards are normal.
6. At the end of the poll the scorer commits one Kafka transaction holding the alerts, the new profiles and the offsets. If that fails, Kafka rewinds the offsets and the scorer rolls the in-memory profiles back to match.
7. The console sees the alert (read_committed), pushes it to every open browser and gRPC watcher, and later matches it with a chargeback to keep live precision and recall.
8. When enough chargebacks point at one terminal, sleuth flags it. Every scorer reads that verdict from a compacted topic, and cards that were dipped there start scoring higher.

## Observability

Every service exposes `/metrics`, `/healthz` and `/readyz` and logs JSON. The scorer is only ready once its partitions are restored. Traces propagate through Kafka headers (W3C `traceparent`, via franz-go's `kotel`), so one trace shows the HTTP request, the produce, and the scoring of that record in another pod. The metrics the SLOs in [nightshift](https://github.com/battlettt/nightshift) are built on:

| Metric | Type | Used for |
|---|---|---|
| `cardsharp_e2e_seconds` | histogram | freshness SLO: gateway receipt to scorer commit |
| `cardsharp_gateway_request_seconds` | histogram | ingest latency |
| `cardsharp_gateway_accepted_total`, `cardsharp_gateway_rejected_total{reason}` | counters | availability SLO |
| `cardsharp_scorer_records_total{outcome}` | counter | throughput, DLQ rate, duplicate rate |
| `cardsharp_alerts_total{severity}`, `cardsharp_rule_fired_total{rule}` | counters | alert mix, rule drift |
| `cardsharp_scorer_txn_aborts_total`, `cardsharp_scorer_txn_commit_seconds` | counter, histogram | transaction health |
| `cardsharp_consumer_lag{group}` | gauge | backlog, autoscaling sanity check |
| `cardsharp_console_duplicate_alerts_total` | counter | must stay 0 |
| `cardsharp_live_precision`, `cardsharp_live_recall` | gauges | model quality against chargebacks |
