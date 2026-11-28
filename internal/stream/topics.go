// Package stream is the Kafka side of cardsharp: topic layout, the ingest
// gateway, the exactly-once scorer, the merchant investigator and the
// console's materialized views.
package stream

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Topic names. Everything cardsharp writes lives under one prefix so ACLs and
// dashboards can match on it.
const (
	TopicTxns        = "cardsharp.txns"
	TopicAlerts      = "cardsharp.alerts"
	TopicState       = "cardsharp.card-state"
	TopicChargebacks = "cardsharp.chargebacks"
	TopicRisk        = "cardsharp.merchant-risk"
	TopicDLQ         = "cardsharp.dlq"
)

// Header keys.
const (
	HeaderIngestMs = "cs-ingest-ms" // wall clock when the gateway received the transaction
	HeaderError    = "cs-error"
	HeaderSource   = "cs-source" // topic/partition/offset of a dead-lettered record
)

// TopicSpec is one topic's layout.
type TopicSpec struct {
	Name       string
	Partitions int32
	Configs    map[string]*string
}

func ptr(s string) *string { return &s }

// Specs returns the topic layout for a given parallelism. The card-state
// changelog MUST have the same partition count as the transactions topic:
// partition N of the changelog holds exactly the cards whose transactions
// arrive on partition N, which is what makes restore-on-assignment local.
func Specs(partitions int32) []TopicSpec {
	week := strconv.FormatInt((7 * 24 * time.Hour).Milliseconds(), 10)
	month := strconv.FormatInt((90 * 24 * time.Hour).Milliseconds(), 10)
	return []TopicSpec{
		{TopicTxns, partitions, map[string]*string{"retention.ms": ptr(month)}},
		{TopicState, partitions, map[string]*string{"cleanup.policy": ptr("compact"), "min.cleanable.dirty.ratio": ptr("0.1"), "segment.ms": ptr("3600000")}},
		{TopicAlerts, max32(partitions/2, 1), map[string]*string{"retention.ms": ptr(month)}},
		{TopicChargebacks, 3, map[string]*string{"retention.ms": ptr(month)}},
		{TopicRisk, 1, map[string]*string{"cleanup.policy": ptr("compact")}},
		{TopicDLQ, 1, map[string]*string{"retention.ms": ptr(week)}},
	}
}

func max32(a, b int32) int32 {
	if a > b {
		return a
	}
	return b
}

// EnsureTopics creates missing topics and checks the co-partitioning
// invariant on existing ones. It is safe to run from every service on start.
func EnsureTopics(ctx context.Context, cl *kgo.Client, partitions int32, replication int16) error {
	adm := kadm.NewClient(cl)
	for _, s := range Specs(partitions) {
		_, err := adm.CreateTopic(ctx, s.Partitions, replication, s.Configs, s.Name)
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create %s: %w", s.Name, err)
		}
	}
	return CheckCoPartitioned(ctx, adm)
}

// CheckCoPartitioned fails fast if someone added partitions to one of the
// two co-partitioned topics but not the other.
func CheckCoPartitioned(ctx context.Context, adm *kadm.Client) error {
	var details kadm.TopicDetails
	var err error
	for i := 0; i < 20; i++ { // metadata can lag a fresh create
		details, err = adm.ListTopics(ctx, TopicTxns, TopicState)
		if err == nil && len(details[TopicTxns].Partitions) > 0 && len(details[TopicState].Partitions) > 0 {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if err != nil {
		return err
	}
	a, b := len(details[TopicTxns].Partitions), len(details[TopicState].Partitions)
	if a != b {
		return fmt.Errorf("%s has %d partitions but %s has %d: they must match", TopicTxns, a, TopicState, b)
	}
	return nil
}

// IngestTime reads the gateway's ack timestamp header.
func IngestTime(r *kgo.Record) (time.Time, bool) {
	for _, h := range r.Headers {
		if h.Key == HeaderIngestMs {
			ms, err := strconv.ParseInt(string(h.Value), 10, 64)
			if err != nil {
				return time.Time{}, false
			}
			return time.UnixMilli(ms), true
		}
	}
	return time.Time{}, false
}
