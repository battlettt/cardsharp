// Command audit proves (or disproves) exactly-once processing after the
// fact, using nothing but the topics.
//
// For every card it counts the distinct valid transactions in cardsharp.txns
// (a client retry that landed twice counts once) and
// compares that with the Seen counter in the card's latest committed state
// in cardsharp.card-state. It also checks that no transaction was alerted
// twice, that every alert points at a real transaction, that every
// malformed record reached the dead-letter topic exactly once, and that the
// scorer group has consumed everything. Run it after a chaos experiment,
// once traffic has stopped.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/battlettt/cardsharp/internal/obs"
	"github.com/battlettt/cardsharp/internal/score"
	"github.com/battlettt/cardsharp/internal/stream"
	"github.com/battlettt/cardsharp/internal/txn"
)

func main() {
	brokers := flag.String("brokers", obs.Env("CARDSHARP_BROKERS", "localhost:19092"), "Kafka brokers")
	wait := flag.Duration("wait", 2*time.Minute, "how long to wait for the scorer to drain before auditing")
	flag.Parse()
	ok, report, err := audit(context.Background(), strings.Split(*brokers, ","), *wait)
	fmt.Print(report)
	if err != nil {
		fmt.Fprintln(os.Stderr, "audit error:", err)
		os.Exit(2)
	}
	if !ok {
		os.Exit(1)
	}
}

func audit(ctx context.Context, brokers []string, wait time.Duration) (bool, string, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return false, "", err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	var b strings.Builder
	pass := true
	check := func(ok bool, format string, a ...any) {
		mark := "PASS"
		if !ok {
			mark, pass = "FAIL", false
		}
		fmt.Fprintf(&b, "[%s] %s\n", mark, fmt.Sprintf(format, a...))
	}

	// 1. The scorer has caught up.
	deadline := time.Now().Add(wait)
	var lag int64 = -1
	for time.Now().Before(deadline) {
		lags, err := adm.Lag(ctx, "cardsharp-scorer")
		if err == nil {
			if l, ok := lags["cardsharp-scorer"]; ok && l.Error() == nil {
				lag = l.Lag.Total()
				if lag == 0 {
					break
				}
			}
		}
		time.Sleep(2 * time.Second)
	}
	check(lag == 0, "scorer group fully caught up (lag %d)", lag)

	// 2. Count input per card, and malformed records.
	perCard := map[string]int{} // distinct transaction ids per card
	ids := map[string]bool{}
	invalid, dupInput := 0, 0
	n, err := readTopic(ctx, brokers, stream.TopicTxns, func(r *kgo.Record) {
		t, err := txn.Decode(r.Value)
		if err != nil {
			invalid++
			return
		}
		if ids[t.ID] {
			dupInput++ // a client retry that landed twice; must be scored once
			return
		}
		perCard[t.CardID]++
		ids[t.ID] = true
	})
	if err != nil {
		return false, b.String(), err
	}
	fmt.Fprintf(&b, "       read %d records: %d distinct transactions for %d cards, %d retried duplicates, %d malformed\n", n, len(ids), len(perCard), dupInput, invalid)

	// 3. Latest committed state per card.
	seen := map[string]int{}
	if _, err := readTopic(ctx, brokers, stream.TopicState, func(r *kgo.Record) {
		if st, err := score.UnmarshalState(r.Value); err == nil {
			seen[string(r.Key)] = st.Seen
		}
	}); err != nil {
		return false, b.String(), err
	}
	var lost, doubled, missing int
	var examples []string
	for card, want := range perCard {
		got, ok := seen[card]
		switch {
		case !ok:
			missing++
		case got < want:
			lost += want - got
		case got > want:
			doubled += got - want
		default:
			continue
		}
		if len(examples) < 5 {
			examples = append(examples, fmt.Sprintf("%s: %d in topic, state saw %d", card, want, got))
		}
	}
	check(missing == 0, "every card with transactions has committed state (%d missing)", missing)
	check(lost == 0, "no transaction lost (%d unapplied)", lost)
	check(doubled == 0, "no transaction applied twice (%d extra applications)", doubled)
	for _, e := range examples {
		fmt.Fprintf(&b, "       e.g. %s\n", e)
	}

	// 4. Alerts: unique, and each for a real transaction.
	alerted := map[string]int{}
	orphans := 0
	if _, err := readTopic(ctx, brokers, stream.TopicAlerts, func(r *kgo.Record) {
		var a txn.Alert
		if json.Unmarshal(r.Value, &a) == nil {
			alerted[a.TxnID]++
			if !ids[a.TxnID] {
				orphans++
			}
		}
	}); err != nil {
		return false, b.String(), err
	}
	dups := 0
	for _, c := range alerted {
		if c > 1 {
			dups += c - 1
		}
	}
	check(dups == 0, "no duplicate alerts across %d alerted transactions (%d duplicates)", len(alerted), dups)
	check(orphans == 0, "every alert refers to a real transaction (%d orphans)", orphans)

	// 5. Dead letters: one per malformed input.
	dlq, err := readTopic(ctx, brokers, stream.TopicDLQ, func(*kgo.Record) {})
	if err != nil {
		return false, b.String(), err
	}
	check(dlq == invalid, "dead-letter topic holds every malformed record exactly once (%d of %d)", dlq, invalid)

	if pass {
		b.WriteString("\nEXACTLY-ONCE HOLDS\n")
	} else {
		b.WriteString("\nEXACTLY-ONCE VIOLATED\n")
	}
	return pass, b.String(), nil
}

// readTopic reads a whole topic with read_committed, stopping after three
// short polls in a row come back empty.
func readTopic(ctx context.Context, brokers []string, topic string, fn func(*kgo.Record)) (int, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxBytes(64<<20))
	if err != nil {
		return 0, err
	}
	defer cl.Close()
	n := 0
	idle := 0
	for idle < 3 {
		pctx, cancel := context.WithTimeout(ctx, time.Second)
		f := cl.PollFetches(pctx)
		cancel()
		if f.NumRecords() == 0 {
			idle++
			continue
		}
		idle = 0
		f.EachRecord(func(r *kgo.Record) { n++; fn(r) })
	}
	return n, nil
}
