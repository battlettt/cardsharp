# cardsharp

**Real-time card fraud detection on Kafka, built to be killed.**

cardsharp scores every card transaction against that cardholder's own habits as it streams through Kafka, explains every decision in plain words, and finds the skimmed gas station behind a wave of cloned cards. The scorer can be SIGKILLed mid-batch without losing a transaction, counting one twice, or sending the same alert twice, and there is a tool that proves it after the fact from the topics alone.

It runs on a laptop with one `docker compose up`, and in Kubernetes with SLOs, lag-based autoscaling and dashboards in the companion repo, [nightshift](https://github.com/battlettt/nightshift).

| | |
|---|---|
| **Catches** | 91.1% precision, 64.3% recall at the default threshold on 183,285 labelled transactions. A "flag anything over $500" rule gets 14.8% and 35.8%. ([eval](docs/eval.md)) |
| **Card testing** | 30 of 30 attacks caught, blocking $39,780 of the $39,857 attempted. |
| **Skimmers** | Both compromised terminals found from chargebacks alone, with no innocent merchant flagged. Feeding that back into scoring lifts skimmer-clone recall from 31% to 61% of transactions. |
| **Survives** | On Kubernetes, 5 scorer kills, a broker kill and a gateway kill after a 12,000 txn/s ramp: 2,573,120 transactions, 0 lost, 0 applied twice, 0 duplicate alerts. Locally, 6 scorer SIGKILLs and a broker kill at 300 txn/s: 54,477 transactions, same result. ([chaos](docs/chaos.md)) |
| **Cost per decision** | 1.7 µs to score and update a card profile (Go benchmark, M-series laptop). |

## The problem

Card fraud does not look like one thing. A stolen card number is checked with a few $0.99 charges before being cashed out. A dropped card gets tapped at six shops in an hour. A hijacked account buys gift cards at 3am. A skimmer on a gas pump quietly copies two hundred cards that get used in Montreal three weeks later. And meanwhile real people go on trips, buy laptops, and shop at odd hours, and every false decline is a customer who leaves.

So the detector has to be **personal** (compare a card to its own history, not to everyone), **explainable** (an analyst has to justify a decline), **fast** (a decision after the network has approved the purchase is worth much less), and **correct under failure** (a crashed scorer that double-counts a purchase can turn a normal afternoon into a "velocity" alert).

## How it works

```mermaid
flowchart LR
    term[terminals / simulator] -->|HTTP| gw[gateway]
    gw -->|keyed by card| T[(txns)]
    T --> sc[scorer x N]
    sc -->|one Kafka transaction| A[(alerts)] & S[(card-state<br/>compacted)]
    S -.restore.-> sc
    CB[(chargebacks)] --> sl[sleuth]
    T --> sl
    sl --> R[(merchant-risk)] -.-> sc
    A & CB & R --> con[console<br/>gRPC + live web]
```

1. **The gateway** accepts transactions over HTTP, validates them, and writes them to Kafka keyed by card number, so every transaction for a card lands on the same partition, in order. It answers 202 only after Kafka has acknowledged the write.
2. **The scorer** keeps a small profile per card in memory: typical spend, which hours it shops, where home is, what it bought in the last hour, which merchants it knows. Eight rules each look at one kind of evidence and return a probability with a reason. They are combined so two weak signals add up to a strong one, but nothing reaches certainty without strong evidence.
3. Each batch commits **one Kafka transaction** holding the alerts, the updated profiles, and the consumer offsets. All of it becomes visible or none of it does. Profiles are backed by a compacted changelog topic, so a replica that takes over a partition rebuilds them before scoring.
4. **Chargebacks** (disputes that arrive days later) are the ground truth. **Sleuth** uses them for common-point-of-purchase analysis: which merchant did the defrauded cards visit far more often than everyone else did? It explains away merchants that only look guilty because they share customers with a worse one, and publishes verdicts that every scorer reads.
5. **The console** shows alerts live, with every reason, and keeps precision and recall honest by matching alerts to chargebacks as they arrive.

The rules, and what each one is for:

| Rule | Catches | Fires on |
|---|---|---|
| `card_testing` | stolen numbers being checked | 3+ sub-$2 online charges in 45 min, or a big charge right after |
| `impossible_travel` | cloned cards | two card-present swipes further apart than a plane could cover |
| `amount_spike` | most attacks | far above this card's own usual ticket, measured in log space |
| `velocity` | lost cards | 4+ transactions in an hour |
| `new_merchant_burst` | lost cards | 3+ never-seen merchants in an hour |
| `odd_hour_risky` | account takeover | resellable goods at an hour this card is almost never used |
| `far_from_home` | cloned cards | card present 400+ km from home with no flight booked |
| `skimmer_exposure` | cloned cards | the card was used at a merchant sleuth has flagged |

Two decisions make the profiles hard to fool: they only **learn from transactions that raised no alert** (so a fraudster cannot teach the profile that 3am gift cards are normal), and **online purchases are judged in the cardholder's time zone**, not the merchant's (an online store's head office says nothing about where the cardholder is).

## Why it is built this way

Each of these has an ADR with the alternatives considered:

- [0001](docs/adr/0001-exactly-once-with-kafka-transactions.md) **Exactly-once with Kafka transactions**, including rolling back in-memory state when a batch aborts.
- [0002](docs/adr/0002-state-in-a-changelog-not-a-database.md) **Card state in a compacted changelog**, not Redis or Postgres, so state writes join the same transaction as the offsets.
- [0003](docs/adr/0003-versioned-json-not-registry.md) **Versioned JSON with upgrade-on-read**: v1 sent dollars as floats (so 0.1 + 0.2 arrived as 0.30000000000000004); v2 uses integer cents, and old terminals keep working.
- [0004](docs/adr/0004-explainable-rules-not-a-model.md) **Explainable rules and a noisy-OR**, not a black-box model, and every change checked against labelled data.
- [0005](docs/adr/0005-idempotent-consumer-for-client-retries.md) **Dedupe client retries in the scorer**: found by the first chaos run, which exactly-once alone did not cover.

## Proving it

**Is it any good?** `go run ./cmd/eval` builds a synthetic economy (2,000 cardholders in Waterloo Region and beyond, 60 days, real city coordinates, four attack patterns and two kinds of legitimate weirdness like trips and big purchases), replays it through the exact scoring code the services run, and writes [docs/eval.md](docs/eval.md): precision and recall, per-scenario catch rates, money blocked, a threshold sweep, which rules do the work, and what it misses. CI fails if the report is stale, and regression tests fail if quality drops.

**Is it correct under failure?** `make chaos` kills scorers and the broker under load, then `cmd/audit` reads every topic from the start and checks each card's applied-transaction counter against the distinct transactions in the input, that no alert repeats, and that every malformed record reached the dead-letter topic exactly once. See [docs/chaos.md](docs/chaos.md), including the two bugs it found: client retries applied twice (caught locally) and a state restore that stopped early under a slow broker (caught on Kubernetes by [nightshift](https://github.com/battlettt/nightshift)'s weekly proving ground).

**Tests:** unit tests for every rule and for the investigator's statistics, plus Kafka integration tests against an in-process broker (franz-go's `kfake`) covering exactly-once output, state restore across a replica handover (including a deliberately slow broker and an aborted transaction at the end of the changelog), client-retry dedupe, the dead-letter path, and the gateway's all-or-nothing batches. Run with the race detector in CI.

## Run it

```bash
make up        # Redpanda + gateway + 2 scorers + sleuth + console + simulator
open http://localhost:8083
```

Query the gRPC API (reflection is on, no .proto needed):

```bash
grpcurl -plaintext localhost:9090 cardsharp.v1.Console/GetStats
grpcurl -plaintext -d '{"card_id":"card-0042"}' localhost:9090 cardsharp.v1.Console/ListAlerts
```

Send your own transaction:

```bash
curl -s localhost:8080/v1/transactions -d '{"v":2,"id":"t-demo-1","card_id":"card-0042","merchant_id":"m0001","category":"coffee","amount_cents":650,"currency":"CAD","lat":43.46,"lon":-80.52,"channel":"card_present","event_time":"2026-09-20T13:00:00Z"}'
```

Other targets: `make test`, `make race`, `make eval`, `make bench`, `make chaos`, `make audit`.

## Layout

```
cmd/          gateway, scorer, sleuth, console, simulator, eval, audit
internal/
  txn/        event types and the versioned decoder
  score/      card profiles and the eight rules (no Kafka in here)
  cpp/        common-point-of-purchase investigation
  world/      the synthetic economy and its attack patterns
  eval/       offline replay and metrics
  stream/     Kafka: topics, gateway, exactly-once scorer, sleuth
  console/    materialized views, gRPC service, live web page
  obs/        metrics, tracing, health
proto/        the console's gRPC API
docs/         eval, chaos results, architecture, ADRs
```

## Stack

Go 1.26, Kafka protocol via [franz-go](https://github.com/twmb/franz-go) (Redpanda locally), gRPC and Protocol Buffers, Prometheus metrics, OpenTelemetry tracing propagated through Kafka headers, Docker (distroless, non-root), GitHub Actions publishing multi-arch images to GHCR.

## Limits, honestly

- The data is synthetic. It is built to be behaviourally honest (habits, trips, delayed chargebacks, skimmers that hit busy pumps), and the point is that every design choice was tested against labelled ground truth, but real fraud is messier.
- Account takeover is the weakest scenario: usually noticed on the first purchase, but almost always as `review`, not `block`. Device and login signals would fix that; this data has none.
- One broker locally means no replication; the gateway's `acks=all` is a promise that needs a real cluster to be worth much. The compose broker runs in dev mode (fsync off) and can lose acknowledged writes if killed, which the chaos run showed.
- Profile serialization (about 9.6 µs as JSON) costs more than scoring (about 1.7 µs). A binary encoding is the first optimization to make.

## License

MIT
