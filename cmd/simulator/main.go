// Command simulator replays a generated card economy into cardsharp:
// transactions through the gateway (like payment terminals would) and
// chargebacks straight to Kafka (like an issuer's dispute system would).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/battlettt/cardsharp/internal/obs"
	"github.com/battlettt/cardsharp/internal/stream"
	"github.com/battlettt/cardsharp/internal/txn"
	"github.com/battlettt/cardsharp/internal/world"
)

type options struct {
	gateway    string
	brokers    []string
	via        string
	rate       float64
	batch      int
	workers    int
	seed       uint64
	cards      int
	days       int
	loop       bool
	max        int64
	v1Share    float64
	poisonRate float64
}

func main() {
	var o options
	var brokers string
	flag.StringVar(&o.gateway, "gateway", obs.Env("CARDSHARP_GATEWAY", "http://localhost:8080"), "gateway base URL")
	flag.StringVar(&brokers, "brokers", obs.Env("CARDSHARP_BROKERS", "localhost:19092"), "Kafka brokers (for chargebacks, and transactions with -via kafka)")
	flag.StringVar(&o.via, "via", "gateway", "send transactions via 'gateway' (HTTP) or 'kafka' (direct, for raw throughput tests)")
	flag.Float64Var(&o.rate, "rate", 200, "transactions per second (0 = as fast as possible)")
	flag.IntVar(&o.batch, "batch", 50, "transactions per HTTP request")
	flag.IntVar(&o.workers, "workers", 4, "concurrent senders; each owns a slice of cards so per-card order holds")
	flag.Uint64Var(&o.seed, "seed", 42, "world seed")
	flag.IntVar(&o.cards, "cards", 2000, "cardholders")
	flag.IntVar(&o.days, "days", 60, "simulated days per pass")
	flag.BoolVar(&o.loop, "loop", false, "replay forever, shifting time forward each pass")
	flag.Int64Var(&o.max, "max", 0, "stop after this many transactions (0 = no limit)")
	flag.Float64Var(&o.v1Share, "v1-share", 0.03, "share of transactions sent in the legacy v1 format")
	flag.Float64Var(&o.poisonRate, "poison-rate", 0.0005, "share of malformed records written straight to Kafka to exercise the DLQ")
	flag.Parse()
	o.brokers = strings.Split(brokers, ",")

	log := obs.Logger("simulator")
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, o, log); err != nil {
		log.Error("simulator", "err", err)
		os.Exit(1)
	}
}

type counters struct{ sent, failed, chargebacks, poison atomic.Int64 }

func run(ctx context.Context, o options, log *slog.Logger) error {
	cfg := world.DefaultConfig()
	cfg.Seed, cfg.Cards, cfg.Days = o.seed, o.cards, o.days
	w := world.Generate(cfg)
	log.Info("world generated", "transactions", len(w.Events), "chargebacks", len(w.Chargebacks), "compromised_merchants", len(w.Compromised))

	cl, err := kgo.NewClient(kgo.SeedBrokers(o.brokers...), kgo.ProducerLinger(5*time.Millisecond))
	if err != nil {
		return err
	}
	defer cl.Close()

	var c counters
	r := rand.New(rand.NewPCG(o.seed, 7))
	queues := make([]chan []byte, o.workers)
	var wg sync.WaitGroup
	for i := range queues {
		queues[i] = make(chan []byte, o.batch*4)
		wg.Add(1)
		go func(q chan []byte) {
			defer wg.Done()
			sender(ctx, o, cl, q, &c, log)
		}(queues[i])
	}
	go report(ctx, &c, log)

	var interval time.Duration
	if o.rate > 0 {
		interval = time.Duration(float64(time.Second) / o.rate)
	}
	next := time.Now()
	shift := time.Duration(0)
	for pass := 0; ; pass++ {
		suffix := ""
		if pass > 0 {
			suffix = fmt.Sprintf("-p%d", pass)
		}
		for _, it := range w.Timeline() {
			if ctx.Err() != nil || (o.max > 0 && c.sent.Load()+c.failed.Load() >= o.max) {
				goto done
			}
			if it.Chargeback != nil {
				cb := *it.Chargeback
				cb.TxnID += suffix
				cb.TxnTime = cb.TxnTime.Add(shift)
				cb.ReportedAt = cb.ReportedAt.Add(shift)
				b, _ := json.Marshal(cb)
				cl.Produce(ctx, &kgo.Record{Topic: stream.TopicChargebacks, Key: []byte(cb.CardID), Value: b}, nil)
				c.chargebacks.Add(1)
				continue
			}
			t := it.Event.Txn
			t.ID += suffix
			t.EventTime = t.EventTime.Add(shift)
			if o.poisonRate > 0 && r.Float64() < o.poisonRate {
				poison(ctx, cl, r, t)
				c.poison.Add(1)
			}
			var raw []byte
			if r.Float64() < o.v1Share {
				raw = encodeV1(t)
			} else {
				raw = t.Encode()
			}
			queues[shard(t.CardID, o.workers)] <- raw
			if interval > 0 {
				next = next.Add(interval)
				if d := time.Until(next); d > 0 {
					time.Sleep(d)
				} else if d < -time.Second {
					next = time.Now() // fell behind; do not burst to catch up
				}
			}
		}
		if !o.loop {
			break
		}
		shift += time.Duration(o.days) * 24 * time.Hour
		log.Info("pass complete, looping", "pass", pass+1)
	}
done:
	for _, q := range queues {
		close(q)
	}
	wg.Wait()
	cl.Flush(context.Background())
	log.Info("finished", "sent", c.sent.Load(), "failed", c.failed.Load(), "chargebacks", c.chargebacks.Load(), "poison", c.poison.Load())
	return nil
}

// sender drains one queue in order, batching for the gateway.
func sender(ctx context.Context, o options, cl *kgo.Client, q chan []byte, c *counters, log *slog.Logger) {
	hc := &http.Client{Timeout: 10 * time.Second}
	buf := make([][]byte, 0, o.batch)
	flush := func() {
		if len(buf) == 0 {
			return
		}
		if o.via == "kafka" {
			recs := make([]*kgo.Record, len(buf))
			for i, raw := range buf {
				t, _ := txn.Decode(raw)
				recs[i] = &kgo.Record{Topic: stream.TopicTxns, Key: []byte(t.CardID), Value: raw,
					Headers: []kgo.RecordHeader{{Key: stream.HeaderIngestMs, Value: []byte(fmt.Sprint(time.Now().UnixMilli()))}}}
			}
			if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
				c.failed.Add(int64(len(buf)))
			} else {
				c.sent.Add(int64(len(buf)))
			}
			buf = buf[:0]
			return
		}
		body := append([]byte{'['}, bytes.Join(buf, []byte{','})...)
		body = append(body, ']')
		// Retry with backoff: a 503 from the gateway means "not stored",
		// so resending is safe and the batch keeps its place in line.
		for attempt := 0; attempt < 6; attempt++ {
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, o.gateway+"/v1/transactions", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			resp, err := hc.Do(req)
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode == http.StatusAccepted {
					c.sent.Add(int64(len(buf)))
					buf = buf[:0]
					return
				}
				if resp.StatusCode == http.StatusBadRequest {
					log.Warn("batch rejected", "status", resp.StatusCode)
					break
				}
			}
			if ctx.Err() != nil {
				break
			}
			time.Sleep(time.Duration(100<<attempt) * time.Millisecond)
		}
		c.failed.Add(int64(len(buf)))
		buf = buf[:0]
	}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case raw, ok := <-q:
			if !ok {
				flush()
				return
			}
			buf = append(buf, raw)
			if len(buf) >= o.batch {
				flush()
			}
		case <-tick.C:
			flush()
		}
	}
}

// encodeV1 writes the legacy float-dollars format that old terminals still
// send, so the decoder's upgrade path runs under real load.
func encodeV1(t txn.Transaction) []byte {
	b, _ := json.Marshal(map[string]any{
		"v": 1, "id": t.ID, "card": t.CardID, "merchant": t.MerchantID, "category": t.Category,
		"amount": float64(t.AmountCents) / 100, "lat": t.Lat, "lon": t.Lon,
		"card_present": t.Channel == txn.CardPresent, "ts": t.EventTime.UnixMilli(),
	})
	return b
}

// poison writes a record the scorer cannot decode, bypassing the gateway's
// validation the way a buggy internal producer would.
func poison(ctx context.Context, cl *kgo.Client, r *rand.Rand, t txn.Transaction) {
	bad := [][]byte{
		[]byte(`{"v":3,"id":"` + t.ID + `-x"}`),
		[]byte(`not json at all`),
		[]byte(`{"v":2,"id":"` + t.ID + `-x","card_id":"` + t.CardID + `","amount_cents":-5}`),
	}
	cl.Produce(ctx, &kgo.Record{Topic: stream.TopicTxns, Key: []byte(t.CardID), Value: bad[r.IntN(len(bad))]}, nil)
}

func shard(card string, n int) int {
	h := fnv.New32a()
	h.Write([]byte(card))
	return int(h.Sum32() % uint32(n))
}

func report(ctx context.Context, c *counters, log *slog.Logger) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	var last int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s := c.sent.Load()
			log.Info("progress", "sent", s, "per_sec", (s-last)/5, "failed", c.failed.Load(), "chargebacks", c.chargebacks.Load(), "poison", c.poison.Load())
			last = s
		}
	}
}
