package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/battlettt/cardsharp/internal/score"
	"github.com/battlettt/cardsharp/internal/txn"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// cluster starts an in-process Kafka with cardsharp's topics.
func cluster(t *testing.T) []string {
	t.Helper()
	_, brokers := clusterC(t)
	return brokers
}

// clusterC is cluster, also returning the fake broker so a test can
// interfere with requests.
func clusterC(t *testing.T) (*kfake.Cluster, []string) {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	brokers := c.ListenAddrs()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := EnsureTopics(ctx, cl, 4, 1); err != nil {
		t.Fatal(err)
	}
	return c, brokers
}

func producer(t *testing.T, brokers []string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

var t0 = time.Date(2026, 9, 1, 15, 0, 0, 0, time.UTC)

func tx(id, card string, cents int64, ch txn.Channel, at time.Time) txn.Transaction {
	return txn.Transaction{V: 2, ID: id, CardID: card, MerchantID: "m-" + id, Category: "online_retail", AmountCents: cents,
		Currency: "CAD", Lat: 43.46, Lon: -80.52, Channel: ch, EventTime: at}
}

func send(t *testing.T, cl *kgo.Client, ts ...txn.Transaction) {
	t.Helper()
	var recs []*kgo.Record
	for _, x := range ts {
		recs = append(recs, &kgo.Record{Topic: TopicTxns, Key: []byte(x.CardID), Value: x.Encode(),
			Headers: []kgo.RecordHeader{{Key: HeaderIngestMs, Value: []byte(fmt.Sprint(time.Now().UnixMilli()))}}})
	}
	if err := cl.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// readAll consumes a topic with read_committed until want records arrive or
// the deadline passes, then waits briefly to catch any extras (duplicates).
func readAll(t *testing.T, brokers []string, topic string, want int, wait time.Duration) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var out []*kgo.Record
	deadline := time.Now().Add(wait)
	settle := time.Time{}
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		f := cl.PollFetches(ctx)
		cancel()
		f.EachRecord(func(r *kgo.Record) { out = append(out, r) })
		if len(out) >= want {
			if settle.IsZero() {
				settle = time.Now().Add(700 * time.Millisecond)
			} else if time.Now().After(settle) {
				break
			}
		}
	}
	return out
}

func startScorer(t *testing.T, brokers []string, id string) (*Scorer, context.CancelFunc, chan error) {
	t.Helper()
	s := NewScorer(ScorerConfig{Brokers: brokers, InstanceID: id, Thresholds: score.DefaultThresholds, Log: quiet})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	return s, cancel, done
}

func stop(t *testing.T, cancel context.CancelFunc, done chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("scorer: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("scorer did not stop")
	}
}

func alertsFor(recs []*kgo.Record) map[string]txn.Alert {
	out := map[string]txn.Alert{}
	for _, r := range recs {
		var a txn.Alert
		json.Unmarshal(r.Value, &a)
		out[a.TxnID] = a
	}
	return out
}

func TestScorerEndToEndExactlyOnce(t *testing.T) {
	brokers := cluster(t)
	cl := producer(t, brokers)

	// card-A is tested with three probes and cashed out. card-B is normal.
	var batch []txn.Transaction
	for i := 0; i < 3; i++ {
		batch = append(batch, tx(fmt.Sprintf("a%d", i), "card-A", 99, txn.CardNotPresent, t0.Add(time.Duration(i)*20*time.Second)))
	}
	batch = append(batch, tx("a-cash", "card-A", 89900, txn.CardNotPresent, t0.Add(5*time.Minute)))
	for i := 0; i < 5; i++ {
		batch = append(batch, tx(fmt.Sprintf("b%d", i), "card-B", 4500, txn.CardPresent, t0.Add(time.Duration(i)*24*time.Hour)))
	}
	send(t, cl, batch...)
	// One poison record from a "buggy producer".
	cl.ProduceSync(context.Background(), &kgo.Record{Topic: TopicTxns, Key: []byte("card-B"), Value: []byte(`{"v":9}`)})

	_, cancel, done := startScorer(t, brokers, "scorer-1")
	defer stop(t, cancel, done)

	alerts := readAll(t, brokers, TopicAlerts, 2, 20*time.Second)
	got := alertsFor(alerts)
	if len(alerts) != 2 || len(got) != 2 {
		t.Fatalf("want exactly 2 alerts (third probe and cash-out), got %d: %v", len(alerts), got)
	}
	if got["a2"].Severity != txn.Block || got["a-cash"].Severity != txn.Block {
		t.Fatalf("wrong alerts: %+v", got)
	}
	if got["a-cash"].Reasons[0].Rule != "card_testing" {
		t.Fatalf("cash-out reason: %+v", got["a-cash"].Reasons)
	}

	dlq := readAll(t, brokers, TopicDLQ, 1, 10*time.Second)
	if len(dlq) != 1 {
		t.Fatalf("dlq has %d records", len(dlq))
	}
	var hasErr, hasSrc bool
	for _, h := range dlq[0].Headers {
		hasErr = hasErr || (h.Key == HeaderError && strings.Contains(string(h.Value), "unknown schema version"))
		hasSrc = hasSrc || (h.Key == HeaderSource && strings.HasPrefix(string(h.Value), TopicTxns+"/"))
	}
	if !hasErr || !hasSrc {
		t.Fatalf("dlq headers missing: %+v", dlq[0].Headers)
	}

	// The changelog holds one latest state per card, on the same partition
	// as that card's transactions.
	state := readAll(t, brokers, TopicState, 9, 10*time.Second)
	parts := map[string]int32{}
	for _, r := range state {
		parts[string(r.Key)] = r.Partition
	}
	if len(state) != 9 || len(parts) != 2 {
		t.Fatalf("changelog: %d records for %d cards", len(state), len(parts))
	}
}

func TestStateSurvivesScorerRestart(t *testing.T) {
	brokers := cluster(t)
	cl := producer(t, brokers)

	// Two probes, then the scorer dies.
	send(t, cl, tx("p0", "card-C", 99, txn.CardNotPresent, t0), tx("p1", "card-C", 99, txn.CardNotPresent, t0.Add(30*time.Second)))
	_, cancel, done := startScorer(t, brokers, "scorer-old")
	if st := readAll(t, brokers, TopicState, 2, 15*time.Second); len(st) != 2 {
		t.Fatalf("first scorer committed %d states", len(st))
	}
	stop(t, cancel, done)

	// A different replica takes over and sees the third probe. Detecting it
	// requires knowing about the first two, which only the changelog has.
	send(t, cl, tx("p2", "card-C", 99, txn.CardNotPresent, t0.Add(60*time.Second)))
	_, cancel2, done2 := startScorer(t, brokers, "scorer-new")
	defer stop(t, cancel2, done2)

	alerts := alertsFor(readAll(t, brokers, TopicAlerts, 1, 20*time.Second))
	a, ok := alerts["p2"]
	if !ok || a.Reasons[0].Rule != "card_testing" {
		t.Fatalf("third probe after restart not caught as card testing: %+v", alerts)
	}
	if len(alerts) != 1 {
		t.Fatalf("records replayed after restart: %+v", alerts)
	}
}

func TestRestoreState(t *testing.T) {
	brokers := cluster(t)
	cl := producer(t, brokers)
	// Write two versions of one card and a tombstone for another, the way a
	// compacted changelog looks before compaction runs.
	s1, s2 := score.NewCardState(), score.NewCardState()
	s1.N, s2.N = 1, 2
	for _, r := range []*kgo.Record{
		{Topic: TopicState, Partition: 0, Key: []byte("x"), Value: s1.Marshal()},
		{Topic: TopicState, Partition: 0, Key: []byte("x"), Value: s2.Marshal()},
		{Topic: TopicState, Partition: 0, Key: []byte("gone"), Value: s1.Marshal()},
		{Topic: TopicState, Partition: 0, Key: []byte("gone"), Value: nil},
	} {
		// Manual partition so the test controls placement.
		mp, _ := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
		if err := mp.ProduceSync(context.Background(), r).FirstErr(); err != nil {
			t.Fatal(err)
		}
		mp.Close()
	}
	_ = cl
	adm := newAdm(t, brokers)
	got, err := RestoreState(context.Background(), brokers, adm, []int32{0, 1})
	if err != nil {
		t.Fatal(err)
	}
	if got[0]["x"] == nil || got[0]["x"].N != 2 {
		t.Fatalf("latest value not kept: %+v", got[0])
	}
	if _, ok := got[0]["gone"]; ok {
		t.Fatal("tombstone ignored")
	}
	if len(got[1]) != 0 {
		t.Fatal("empty partition restored data")
	}
}

// writeState commits (or aborts) one transaction of changelog writes, the
// way the scorer produces them.
func writeState(t *testing.T, brokers []string, commit bool, recs ...*kgo.Record) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.TransactionalID("test-writer"), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	if err := cl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := cl.EndTransaction(ctx, kgo.TransactionEndTry(commit)); err != nil {
		t.Fatal(err)
	}
}

func stateRec(card string, n int) *kgo.Record {
	st := score.NewCardState()
	st.N, st.Seen = n, n
	return &kgo.Record{Topic: TopicState, Partition: 0, Key: []byte(card), Value: st.Marshal()}
}

// A broker that is slow to answer must not look like the end of the
// changelog. The first restore implementation stopped at the first empty
// one-second poll; under load in CI that left 316 cards one update behind.
func TestRestoreWaitsForASlowBroker(t *testing.T) {
	c, brokers := clusterC(t)
	writeState(t, brokers, true, stateRec("a", 1), stateRec("b", 1))
	writeState(t, brokers, true, stateRec("a", 2))

	delayed := false
	c.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		if !delayed {
			delayed = true
			time.Sleep(1500 * time.Millisecond)
		}
		c.KeepControl()
		return nil, nil, false
	})
	got, err := RestoreState(context.Background(), brokers, newAdm(t, brokers), []int32{0})
	if err != nil {
		t.Fatal(err)
	}
	if !delayed {
		t.Fatal("the fetch was never delayed; the test did not test anything")
	}
	if got[0]["a"] == nil || got[0]["a"].N != 2 || got[0]["b"] == nil {
		t.Fatalf("restore stopped early: a=%+v b=%+v", got[0]["a"], got[0]["b"])
	}
}

// An aborted transaction at the end of the changelog (a scorer that died
// mid-batch) has to be skipped, and the restore still has to finish rather
// than wait for data that will never become visible.
func TestRestoreFinishesOnAnAbortedTail(t *testing.T) {
	brokers := cluster(t)
	writeState(t, brokers, true, stateRec("a", 1))
	writeState(t, brokers, false, stateRec("a", 99), stateRec("ghost", 1))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got, err := RestoreState(ctx, brokers, newAdm(t, brokers), []int32{0})
	if err != nil {
		t.Fatal(err)
	}
	if got[0]["a"] == nil || got[0]["a"].N != 1 {
		t.Fatalf("aborted write leaked into state: %+v", got[0]["a"])
	}
	if _, ok := got[0]["ghost"]; ok {
		t.Fatal("card from an aborted transaction was restored")
	}
}

func TestSleuthFlagsAndScorerSeesIt(t *testing.T) {
	brokers := cluster(t)
	cl := producer(t, brokers)

	// 300 cards shop at a grocer; 60 of them also used gas station G, and
	// 25 of those were later cloned.
	var recs []*kgo.Record
	add := func(card, merchant string, day int) {
		x := tx(fmt.Sprintf("%s-%s-%d", card, merchant, day), card, 5000, txn.CardPresent, t0.AddDate(0, 0, day))
		x.MerchantID = merchant
		recs = append(recs, &kgo.Record{Topic: TopicTxns, Key: []byte(card), Value: x.Encode()})
	}
	for i := 0; i < 300; i++ {
		c := fmt.Sprintf("card-%03d", i)
		add(c, "grocer", 1)
		if i < 60 {
			add(c, "G", 2)
		}
	}
	for i := 0; i < 25; i++ {
		cb := txn.Chargeback{TxnID: fmt.Sprintf("f%d", i), CardID: fmt.Sprintf("card-%03d", i), TxnTime: t0.AddDate(0, 0, 10), ReportedAt: t0.AddDate(0, 0, 14)}
		b, _ := json.Marshal(cb)
		recs = append(recs, &kgo.Record{Topic: TopicChargebacks, Key: []byte(cb.CardID), Value: b})
	}
	if err := cl.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go NewSleuth(SleuthConfig{Brokers: brokers, Every: 200 * time.Millisecond, Log: quiet}).Run(ctx)
	view := NewRiskView()
	go view.Run(ctx, brokers, quiet)

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := view.FlaggedSince("G"); ok {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if _, ok := view.FlaggedSince("G"); !ok {
		t.Fatal("scorer-side risk view never saw G flagged")
	}
	if _, ok := view.FlaggedSince("grocer"); ok {
		t.Fatal("grocer flagged")
	}
	fl := view.Flagged()
	if len(fl) != 1 || fl[0].FraudCards != 25 || fl[0].TotalCards != 60 {
		t.Fatalf("verdict: %+v", fl)
	}
}

func TestGateway(t *testing.T) {
	brokers := cluster(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	mux := http.NewServeMux()
	(&Gateway{Client: cl, Tracer: noop.NewTracerProvider().Tracer(""), Log: quiet, Timeout: 5 * time.Second}).Routes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	post := func(body string) (int, ingestResponse) {
		resp, err := http.Post(srv.URL+"/v1/transactions", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out ingestResponse
		json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}

	good := string(tx("g1", "card-G", 1234, txn.CardPresent, t0).Encode())
	legacy := `{"v":1,"id":"g2","card":"card-G","merchant":"m","category":"gas","amount":55.5,"lat":43,"lon":-80,"card_present":true,"ts":1788264000000}`
	bad := `{"v":2,"id":"g3","card_id":"card-G","amount_cents":-1}`

	if code, out := post(good); code != http.StatusAccepted || out.Accepted != 1 {
		t.Fatalf("single: %d %+v", code, out)
	}
	if code, out := post("[" + good + "," + legacy + "]"); code != http.StatusAccepted || out.Accepted != 2 {
		t.Fatalf("batch with legacy v1: %d %+v", code, out)
	}
	// One bad item rejects the whole batch, and says which item.
	code, out := post("[" + good + "," + bad + "]")
	if code != http.StatusBadRequest || len(out.Errors) != 1 || !strings.HasPrefix(out.Errors[0], "item 1:") {
		t.Fatalf("bad batch: %d %+v", code, out)
	}
	if code, _ := post("{nope"); code != http.StatusBadRequest {
		t.Fatalf("malformed json: %d", code)
	}
	if code, _ := post("[]"); code != http.StatusBadRequest {
		t.Fatalf("empty batch: %d", code)
	}
	big := "[" + strings.TrimSuffix(strings.Repeat(good+",", MaxBatch+1), ",") + "]"
	if code, _ := post(big); code != http.StatusBadRequest {
		t.Fatalf("oversized batch: %d", code)
	}

	// Exactly 3 accepted transactions in Kafka, v1 upgraded to cents, all
	// keyed by card and carrying the receive timestamp.
	recs := readAll(t, brokers, TopicTxns, 3, 10*time.Second)
	if len(recs) != 3 {
		t.Fatalf("kafka has %d records", len(recs))
	}
	for _, r := range recs {
		x, err := txn.Decode(r.Value)
		if err != nil || string(r.Key) != "card-G" {
			t.Fatalf("record %s: %v", r.Value, err)
		}
		if x.ID == "g2" && (x.AmountCents != 5550 || x.V != 2) {
			t.Fatalf("legacy not upgraded on the way in: %+v", x)
		}
		if _, ok := IngestTime(r); !ok {
			t.Fatal("missing ingest header")
		}
	}
}

func TestGatewayReturns503WhenKafkaIsDown(t *testing.T) {
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"), kgo.RecordRetries(1))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	mux := http.NewServeMux()
	(&Gateway{Client: cl, Tracer: noop.NewTracerProvider().Tracer(""), Log: quiet, Timeout: 300 * time.Millisecond}).Routes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/v1/transactions", "application/json", bytes.NewReader(tx("d", "c", 100, txn.CardPresent, t0).Encode()))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("got %d, retry-after %q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
}

func TestCoPartitionCheck(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(4, TopicTxns), kfake.SeedTopics(6, TopicState))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	err = CheckCoPartitioned(context.Background(), newAdm(t, c.ListenAddrs()))
	if err == nil || !strings.Contains(err.Error(), "must match") {
		t.Fatalf("mismatched partitions not caught: %v", err)
	}
}

func TestIngestTime(t *testing.T) {
	r := &kgo.Record{Headers: []kgo.RecordHeader{{Key: HeaderIngestMs, Value: []byte("1700000000000")}}}
	if at, ok := IngestTime(r); !ok || at.UnixMilli() != 1700000000000 {
		t.Fatal(at)
	}
	if _, ok := IngestTime(&kgo.Record{Headers: []kgo.RecordHeader{{Key: HeaderIngestMs, Value: []byte("x")}}}); ok {
		t.Fatal("garbage parsed")
	}
	if _, ok := IngestTime(&kgo.Record{}); ok {
		t.Fatal("missing header parsed")
	}
}

func newAdm(t *testing.T, brokers []string) *kadm.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return kadm.NewClient(cl)
}

func TestClientRetryDuplicatesScoredOnce(t *testing.T) {
	brokers := cluster(t)
	cl := producer(t, brokers)
	// The gateway timed out, the client retried, and both copies landed.
	p := []txn.Transaction{
		tx("r0", "card-R", 99, txn.CardNotPresent, t0),
		tx("r1", "card-R", 99, txn.CardNotPresent, t0.Add(20*time.Second)),
	}
	send(t, cl, p[0], p[1], p[0], p[1])
	_, cancel, done := startScorer(t, brokers, "scorer-dedupe")
	defer stop(t, cancel, done)
	state := readAll(t, brokers, TopicState, 2, 15*time.Second)
	if len(state) != 2 {
		t.Fatalf("duplicates wrote state: %d changelog records", len(state))
	}
	st, _ := score.UnmarshalState(state[len(state)-1].Value)
	if st.Seen != 2 {
		t.Fatalf("Seen = %d, want 2", st.Seen)
	}
	// Two real probes are not card testing; four counted ones would have been.
	if a := readAll(t, brokers, TopicAlerts, 0, 2*time.Second); len(a) != 0 {
		t.Fatalf("retries inflated velocity into %d alerts", len(a))
	}
}
