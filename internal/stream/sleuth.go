package stream

import (
	"context"
	"encoding/json"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/battlettt/cardsharp/internal/cpp"
	"github.com/battlettt/cardsharp/internal/obs"
	"github.com/battlettt/cardsharp/internal/txn"
)

// RiskView is every scorer's local copy of the merchant-risk table. It reads
// the compacted topic from the beginning, so a fresh scorer knows every
// flagged merchant within seconds of starting, the way a Kafka Streams
// GlobalKTable would.
type RiskView struct {
	mu sync.RWMutex
	m  map[string]txn.MerchantRisk
}

// NewRiskView returns an empty view.
func NewRiskView() *RiskView { return &RiskView{m: map[string]txn.MerchantRisk{}} }

// FlaggedSince implements score.RiskTable.
func (v *RiskView) FlaggedSince(merchant string) (time.Time, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	r, ok := v.m[merchant]
	if !ok || !r.Flagged {
		return time.Time{}, false
	}
	return r.UpdatedAt, true
}

// Put applies one verdict.
func (v *RiskView) Put(r txn.MerchantRisk) {
	v.mu.Lock()
	v.m[r.MerchantID] = r
	v.mu.Unlock()
}

// Flagged lists flagged merchants, highest lift first.
func (v *RiskView) Flagged() []txn.MerchantRisk {
	v.mu.RLock()
	defer v.mu.RUnlock()
	var out []txn.MerchantRisk
	for _, r := range v.m {
		if r.Flagged {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Lift > out[j].Lift })
	return out
}

// Run tails the risk topic until ctx ends.
func (v *RiskView) Run(ctx context.Context, brokers []string, log *slog.Logger) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumeTopics(TopicRisk),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		log.Error("risk view client", "err", err)
		return
	}
	defer cl.Close()
	for {
		f := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		f.EachRecord(func(r *kgo.Record) {
			var mr txn.MerchantRisk
			if json.Unmarshal(r.Value, &mr) == nil {
				v.Put(mr)
			}
		})
		obs.FlaggedMerchants.Set(float64(len(v.Flagged())))
	}
}

// SleuthConfig configures the investigator.
type SleuthConfig struct {
	Brokers []string
	// Every is how often (wall clock) the analysis reruns when new
	// chargebacks have arrived.
	Every  time.Duration
	CPP    cpp.Config
	Log    *slog.Logger
	Health *obs.Health
}

// Sleuth runs common-point-of-purchase analysis continuously. It is a
// single replica by design: the analysis needs every card's history at once,
// and it rebuilds that history from the topics on start (Kafka is the
// database). Its output is small and compacted, so restarts are cheap for
// everyone downstream.
type Sleuth struct {
	cfg       SleuthConfig
	an        *cpp.Analyzer
	published map[string]bool // merchant -> last flagged value we wrote
	lastEvent time.Time
	dirty     bool
}

// NewSleuth builds an investigator.
func NewSleuth(cfg SleuthConfig) *Sleuth {
	if cfg.Every == 0 {
		cfg.Every = 10 * time.Second
	}
	if cfg.CPP.Lookback == 0 {
		cfg.CPP = cpp.DefaultConfig()
	}
	if cfg.Health == nil {
		cfg.Health = &obs.Health{}
	}
	return &Sleuth{cfg: cfg, an: cpp.New(cfg.CPP), published: map[string]bool{}}
}

// Run blocks until ctx ends.
func (s *Sleuth) Run(ctx context.Context) error {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(s.cfg.Brokers...),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumeTopics(TopicTxns, TopicChargebacks, TopicRisk),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return err
	}
	defer cl.Close()
	s.cfg.Health.SetReady(true)
	tick := time.NewTicker(s.cfg.Every)
	defer tick.Stop()
	polled := make(chan kgo.Fetches)
	go func() {
		for ctx.Err() == nil {
			polled <- cl.PollFetches(ctx)
		}
		close(polled)
	}()
	for {
		select {
		case <-ctx.Done():
			return nil
		case f, ok := <-polled:
			if !ok {
				return nil
			}
			f.EachRecord(s.observe)
		case <-tick.C:
			if s.dirty {
				s.publish(ctx, cl)
			}
		}
	}
}

func (s *Sleuth) observe(r *kgo.Record) {
	switch r.Topic {
	case TopicTxns:
		if t, err := txn.Decode(r.Value); err == nil {
			s.an.ObserveTxn(t)
			if t.EventTime.After(s.lastEvent) {
				s.lastEvent = t.EventTime
			}
		}
	case TopicChargebacks:
		var cb txn.Chargeback
		if json.Unmarshal(r.Value, &cb) == nil {
			s.an.ObserveChargeback(cb)
			s.dirty = true
		}
	case TopicRisk:
		// Our own previous output: remember what is already published so a
		// restart does not rewrite every verdict.
		var mr txn.MerchantRisk
		if json.Unmarshal(r.Value, &mr) == nil {
			s.published[mr.MerchantID] = mr.Flagged
		}
	}
}

func (s *Sleuth) publish(ctx context.Context, cl *kgo.Client) {
	s.dirty = false
	var recs []*kgo.Record
	flagged := 0
	for _, r := range s.an.Evaluate(s.lastEvent) {
		if r.Flagged {
			flagged++
		}
		prev, known := s.published[r.MerchantID]
		if known && prev == r.Flagged {
			continue
		}
		if !known && !r.Flagged {
			continue // only write merchants that are or were flagged
		}
		recs = append(recs, &kgo.Record{Topic: TopicRisk, Key: []byte(r.MerchantID), Value: mustJSON(r)})
		s.published[r.MerchantID] = r.Flagged
		if r.Flagged {
			s.cfg.Log.Warn("merchant flagged as compromised", "merchant", r.MerchantID, "fraud_cards", r.FraudCards, "visitors", r.TotalCards, "lift", r.Lift)
		} else {
			s.cfg.Log.Info("merchant unflagged", "merchant", r.MerchantID)
		}
	}
	if len(recs) == 0 {
		return
	}
	if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		s.cfg.Log.Error("publish verdicts", "err", err)
		for _, r := range recs { // retry next tick
			delete(s.published, string(r.Key))
		}
		s.dirty = true
	}
}

// LagWatcher exports consumer-group lag as a metric so Grafana and the SLO
// rules can see it (KEDA reads lag straight from Kafka for autoscaling).
func LagWatcher(ctx context.Context, adm *kadm.Client, groups []string, every time.Duration, log *slog.Logger) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		lags, err := adm.Lag(ctx, groups...)
		if err != nil {
			log.Debug("lag", "err", err)
			continue
		}
		for _, g := range groups {
			if l, ok := lags[g]; ok {
				obs.ConsumerLag.WithLabelValues(g).Set(float64(l.Lag.Total()))
			}
		}
	}
}

// LagWatcherFor watches the scorer and sleuth-facing groups every 5 seconds.
func LagWatcherFor(ctx context.Context, adm *kadm.Client, log *slog.Logger) {
	LagWatcher(ctx, adm, []string{"cardsharp-scorer"}, 5*time.Second, log)
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
