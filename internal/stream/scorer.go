package stream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kotel"

	"github.com/battlettt/cardsharp/internal/obs"
	"github.com/battlettt/cardsharp/internal/score"
	"github.com/battlettt/cardsharp/internal/txn"
)

// ScorerConfig configures one scorer instance.
type ScorerConfig struct {
	Brokers    []string
	Group      string // consumer group shared by every scorer replica
	InstanceID string // unique per replica; becomes the transactional id
	Thresholds score.Thresholds
	MaxPoll    int
	Log        *slog.Logger
	Kotel      *kotel.Tracer // optional
	Health     *obs.Health   // optional
}

// Scorer consumes transactions, scores them and writes alerts and card
// state. Every batch is one Kafka transaction covering three things at once:
// the alerts it produced, the new card states it wrote to the changelog, and
// the consumer offsets it advanced. Either all three become visible or none
// do. That is the exactly-once guarantee, and it is why a scorer can be
// killed at any moment without losing or duplicating an alert.
type Scorer struct {
	cfg  ScorerConfig
	risk *RiskView

	mu         sync.Mutex
	parts      map[int32]map[string]*score.CardState // partition -> card -> state
	ready      bool
	alertParts int32
	// fatal is set when state for an assigned partition could not be fully
	// rebuilt. Scoring on partial state silently corrupts profiles, so the
	// next batch returns this error instead and the process exits.
	fatal error
}

// NewScorer builds a scorer. Call Run to start it.
func NewScorer(cfg ScorerConfig) *Scorer {
	if cfg.MaxPoll == 0 {
		cfg.MaxPoll = 1000
	}
	if cfg.Group == "" {
		cfg.Group = "cardsharp-scorer"
	}
	if cfg.Health == nil {
		cfg.Health = &obs.Health{}
	}
	return &Scorer{cfg: cfg, parts: map[int32]map[string]*score.CardState{}, risk: NewRiskView()}
}

// Risk exposes the merchant-risk view (for tests).
func (s *Scorer) Risk() *RiskView { return s.risk }

// Run blocks until ctx is cancelled or the transactional session fails.
func (s *Scorer) Run(ctx context.Context) error {
	log := s.cfg.Log
	go s.risk.Run(ctx, s.cfg.Brokers, log)

	admCl, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Brokers...))
	if err != nil {
		return err
	}
	defer admCl.Close()
	if err := s.discoverAlertPartitions(ctx, kadm.NewClient(admCl)); err != nil {
		return err
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(s.cfg.Brokers...),
		kgo.TransactionalID(s.cfg.InstanceID),
		kgo.TransactionTimeout(30 * time.Second),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumerGroup(s.cfg.Group),
		kgo.ConsumeTopics(TopicTxns),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Wait for any in-flight transaction from a dead replica to resolve
		// before reading committed offsets, so state and offsets agree.
		kgo.RequireStableFetchOffsets(),
		kgo.FetchMaxWait(100 * time.Millisecond),
		// Output partitions are chosen explicitly (see process), not hashed,
		// so the changelog lines up with the input even if some other
		// producer used a different hash for the key.
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.OnPartitionsAssigned(s.assigned(admCl)),
		kgo.OnPartitionsRevoked(s.revoked),
		kgo.OnPartitionsLost(s.revoked),
	}
	if s.cfg.Kotel != nil {
		opts = append(opts, kgo.WithHooks(s.cfg.Kotel))
	}
	sess, err := kgo.NewGroupTransactSession(opts...)
	if err != nil {
		return err
	}
	defer sess.Close()

	for {
		fetches := sess.PollRecords(ctx, s.cfg.MaxPoll)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(t string, p int32, err error) {
			log.Warn("fetch error", "topic", t, "partition", p, "err", err)
		})
		if fetches.Empty() {
			continue
		}
		if err := s.batch(ctx, sess, fetches); err != nil {
			return err
		}
	}
}

// batchResult is accumulated during a batch and only reported to metrics
// once the transaction commits. Counting before commit would over-count every
// time a batch is aborted and replayed.
type batchResult struct {
	scored, dlq, dup int
	alerts           map[txn.Severity]int
	rules            map[string]int
	ingest           []time.Time
	undo             map[int32]map[string][]byte // original state of touched cards; nil value = card was new
}

func (s *Scorer) batch(ctx context.Context, sess *kgo.GroupTransactSession, fetches kgo.Fetches) error {
	s.mu.Lock()
	fatal := s.fatal
	s.mu.Unlock()
	if fatal != nil {
		return fatal
	}
	if err := sess.Begin(); err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	res := batchResult{alerts: map[txn.Severity]int{}, rules: map[string]int{}, undo: map[int32]map[string][]byte{}}
	var produceErr error
	var perrMu sync.Mutex
	promise := func(_ *kgo.Record, err error) {
		if err != nil {
			perrMu.Lock()
			produceErr = errors.Join(produceErr, err)
			perrMu.Unlock()
		}
	}

	s.mu.Lock()
	fetches.EachRecord(func(r *kgo.Record) { s.process(ctx, sess, r, &res, promise) })
	s.mu.Unlock()

	start := time.Now()
	try := kgo.TryCommit
	perrMu.Lock()
	if produceErr != nil {
		try = kgo.TryAbort
		s.cfg.Log.Warn("produce failed, aborting batch", "err", produceErr)
	}
	perrMu.Unlock()
	committed, err := sess.End(ctx, try)
	if !committed {
		obs.TxnAborts.Inc()
		s.rollback(res.undo)
		if err != nil {
			return fmt.Errorf("end transaction: %w", err)
		}
		return nil
	}
	now := time.Now()
	obs.TxnCommit.Observe(now.Sub(start).Seconds())
	obs.BatchSize.Observe(float64(res.scored + res.dlq + res.dup))
	obs.Scored.WithLabelValues("scored").Add(float64(res.scored))
	obs.Scored.WithLabelValues("dlq").Add(float64(res.dlq))
	obs.Scored.WithLabelValues("duplicate").Add(float64(res.dup))
	for sev, n := range res.alerts {
		obs.Alerts.WithLabelValues(string(sev)).Add(float64(n))
	}
	for rule, n := range res.rules {
		obs.RuleFired.WithLabelValues(rule).Add(float64(n))
	}
	for _, t := range res.ingest {
		obs.EndToEnd.Observe(now.Sub(t).Seconds())
	}
	s.mu.Lock()
	n := 0
	for _, cards := range s.parts {
		n += len(cards)
	}
	s.mu.Unlock()
	obs.CardsInState.Set(float64(n))
	return nil
}

// process handles one record. Caller holds s.mu.
func (s *Scorer) process(ctx context.Context, sess *kgo.GroupTransactSession, r *kgo.Record, res *batchResult, promise func(*kgo.Record, error)) {
	if s.cfg.Kotel != nil {
		pctx, sp := s.cfg.Kotel.WithProcessSpan(r)
		ctx = pctx
		defer sp.End()
	}
	t, err := txn.Decode(r.Value)
	if err != nil {
		// Poison message: park it with enough context to replay it later
		// and keep going. One bad producer must not stop fraud scoring.
		sess.Produce(ctx, &kgo.Record{
			Topic: TopicDLQ, Partition: 0, Key: r.Key, Value: r.Value,
			Headers: append(r.Headers,
				kgo.RecordHeader{Key: HeaderError, Value: []byte(err.Error())},
				kgo.RecordHeader{Key: HeaderSource, Value: []byte(fmt.Sprintf("%s/%d/%d", r.Topic, r.Partition, r.Offset))}),
		}, promise)
		res.dlq++
		return
	}
	cards := s.parts[r.Partition]
	if cards == nil { // assignment raced a poll; treat as owned
		cards = map[string]*score.CardState{}
		s.parts[r.Partition] = cards
	}
	st := cards[t.CardID]
	if res.undo[r.Partition] == nil {
		res.undo[r.Partition] = map[string][]byte{}
	}
	if _, seen := res.undo[r.Partition][t.CardID]; !seen {
		if st == nil {
			res.undo[r.Partition][t.CardID] = nil
		} else {
			res.undo[r.Partition][t.CardID] = st.Marshal()
		}
	}
	if st == nil {
		st = score.NewCardState()
		cards[t.CardID] = st
	}
	if st.Duplicate(t.ID) {
		res.dup++ // a client retry that had already landed: score it once
		return
	}

	result := score.Score(st, t, s.risk, s.cfg.Thresholds)
	score.Apply(st, t, result)

	sess.Produce(ctx, &kgo.Record{Topic: TopicState, Partition: r.Partition, Key: []byte(t.CardID), Value: st.Marshal()}, promise)
	if result.Severity != "" {
		a := txn.Alert{
			TxnID: t.ID, CardID: t.CardID, MerchantID: t.MerchantID, Category: t.Category,
			AmountCents: t.AmountCents, Score: result.Score, Severity: result.Severity,
			Reasons: result.Reasons, EventTime: t.EventTime, ScoredAt: time.Now().UTC(),
		}
		sess.Produce(ctx, &kgo.Record{Topic: TopicAlerts, Partition: r.Partition % s.alertParts, Key: []byte(t.CardID), Value: mustJSON(a)}, promise)
		res.alerts[result.Severity]++
		for _, rr := range result.Reasons {
			res.rules[rr.Rule]++
		}
	}
	if at, ok := IngestTime(r); ok {
		res.ingest = append(res.ingest, at)
	}
	res.scored++
}

// rollback restores card state touched by an aborted batch. Kafka rewinds
// our offsets to the last commit, so the same records will be processed
// again; without this they would be applied to the profile twice.
func (s *Scorer) rollback(undo map[int32]map[string][]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for p, cards := range undo {
		owned, ok := s.parts[p]
		if !ok {
			continue // partition moved away; its new owner restores from the changelog
		}
		for card, raw := range cards {
			if raw == nil {
				delete(owned, card)
				continue
			}
			if st, err := score.UnmarshalState(raw); err == nil {
				owned[card] = st
			}
		}
	}
}

// assigned rebuilds state for newly owned partitions from the compacted
// changelog before any of their records are scored.
func (s *Scorer) assigned(admCl *kgo.Client) func(context.Context, *kgo.Client, map[string][]int32) {
	return func(ctx context.Context, _ *kgo.Client, assigned map[string][]int32) {
		parts := assigned[TopicTxns]
		if len(parts) == 0 {
			return
		}
		start := time.Now()
		restored, err := RestoreState(ctx, s.cfg.Brokers, kadm.NewClient(admCl), parts)
		if err != nil {
			// Never score on a partial profile: its offsets have already moved
			// past records it has not seen, so the gap would be permanent.
			// Exiting releases the partitions and another attempt restores
			// them from scratch.
			s.cfg.Log.Error("restore failed; refusing to score on partial state", "err", err, "partitions", parts)
			s.mu.Lock()
			s.fatal = fmt.Errorf("restore partitions %v: %w", parts, err)
			s.mu.Unlock()
			return
		}
		s.mu.Lock()
		cards := 0
		for _, p := range parts {
			if restored[p] == nil {
				restored[p] = map[string]*score.CardState{}
			}
			s.parts[p] = restored[p]
			cards += len(restored[p])
		}
		obs.Partitions.Set(float64(len(s.parts)))
		s.ready = true
		s.mu.Unlock()
		obs.Restore.Observe(time.Since(start).Seconds())
		s.cfg.Health.SetReady(true)
		s.cfg.Log.Info("partitions assigned", "partitions", parts, "cards_restored", cards, "took", time.Since(start).String())
	}
}

func (s *Scorer) revoked(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range revoked[TopicTxns] {
		delete(s.parts, p)
	}
	obs.Partitions.Set(float64(len(s.parts)))
	s.cfg.Log.Info("partitions revoked", "partitions", revoked[TopicTxns])
}

func (s *Scorer) discoverAlertPartitions(ctx context.Context, adm *kadm.Client) error {
	for i := 0; i < 40; i++ {
		d, err := adm.ListTopics(ctx, TopicAlerts)
		if err == nil && len(d[TopicAlerts].Partitions) > 0 {
			s.alertParts = int32(len(d[TopicAlerts].Partitions))
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return fmt.Errorf("topic %s not found; run with topic creation enabled", TopicAlerts)
}

// RestoreState reads the changelog partitions up to their last stable offset
// and returns the latest state per card. Reading only to the stable offset
// matters: anything after it belongs to a transaction that has not committed
// (or never will, if its producer died), so it is not part of the truth.
//
// It finishes a partition only when it has read up to that offset, never
// because the broker went quiet. An earlier version treated one empty poll
// as "caught up"; under load a slow fetch looks exactly like that, the
// restore stopped early, and 316 cards resumed from a profile one update
// old (found by the second proving-ground run in nightshift).
func RestoreState(ctx context.Context, brokers []string, adm *kadm.Client, parts []int32) (map[int32]map[string]*score.CardState, error) {
	out := map[int32]map[string]*score.CardState{}
	ends, err := adm.ListCommittedOffsets(ctx, TopicState)
	if err != nil {
		return out, err
	}
	starts, err := adm.ListStartOffsets(ctx, TopicState)
	if err != nil {
		return out, err
	}
	want := map[int32]kgo.Offset{}
	remaining := map[int32]int64{}
	for _, p := range parts {
		out[p] = map[string]*score.CardState{}
		end, ok := ends.Lookup(TopicState, p)
		st, _ := starts.Lookup(TopicState, p)
		if !ok || end.Offset <= st.Offset {
			continue
		}
		want[p] = kgo.NewOffset().AtStart()
		remaining[p] = end.Offset
	}
	if len(want) == 0 {
		return out, nil
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		// Commit and abort markers are what make "read to the end" checkable:
		// every changelog write is transactional, so the record just before
		// the stable offset is always a marker, and aborted data is skipped.
		kgo.KeepControlRecords(),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{TopicState: want}),
	)
	if err != nil {
		return out, err
	}
	defer cl.Close()
	rctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for len(remaining) > 0 {
		f := cl.PollFetches(rctx)
		if rctx.Err() != nil {
			return out, fmt.Errorf("restore timed out with %d partitions not fully read", len(remaining))
		}
		f.EachRecord(func(r *kgo.Record) {
			if end, ok := remaining[r.Partition]; ok && r.Offset+1 >= end {
				delete(remaining, r.Partition)
			}
			if r.Attrs.IsControl() || r.Offset >= endOf(ends, r.Partition) {
				return
			}
			if r.Value == nil {
				delete(out[r.Partition], string(r.Key))
			} else if st, err := score.UnmarshalState(r.Value); err == nil {
				out[r.Partition][string(r.Key)] = st
			}
		})
	}
	return out, nil
}

// endOf is the stable end offset of a changelog partition at restore time.
// Records at or past it were written after the restore started (by nobody,
// in normal operation) and are ignored.
func endOf(ends kadm.ListedOffsets, p int32) int64 {
	if e, ok := ends.Lookup(TopicState, p); ok {
		return e.Offset
	}
	return 0
}
