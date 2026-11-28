package score

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/battlettt/cardsharp/internal/txn"
)

var t0 = time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

// Waterloo coordinates.
const wLat, wLon = 43.4643, -80.5204

// habit builds a profile from 30 days of a normal cardholder: coffee and
// groceries in Waterloo between 08:00 and 20:00 local, about $5 to $80.
func habit(t *testing.T) *CardState {
	t.Helper()
	s := NewCardState()
	for d := 0; d < 30; d++ {
		for k := 0; k < 3; k++ {
			local := 8 + (d*3+k*4)%12
			tx := txn.Transaction{
				ID: "h", CardID: "c", MerchantID: []string{"m-coffee", "m-grocer", "m-gas"}[k], Category: []string{"coffee", "grocery", "gas"}[k],
				AmountCents: []int64{650, 6000, 5500}[k] + int64(d*7%300), Lat: wLat, Lon: wLon, Channel: txn.CardPresent,
				EventTime: t0.AddDate(0, 0, d).Add(time.Duration(local+5) * time.Hour),
			}
			res := Score(s, tx, nil, DefaultThresholds)
			if res.Severity != "" {
				t.Fatalf("normal habit day %d alerted: %+v", d, res)
			}
			Apply(s, tx, res)
		}
	}
	return s
}

func at(days int, localHour int, lon float64) time.Time {
	utc := localHour - int(math.Round(lon/15))
	return t0.AddDate(0, 0, days).Add(time.Duration(utc) * time.Hour)
}

func cp(id, merchant, cat string, cents int64, lat, lon float64, when time.Time) txn.Transaction {
	return txn.Transaction{ID: id, CardID: "c", MerchantID: merchant, Category: cat, AmountCents: cents, Lat: lat, Lon: lon, Channel: txn.CardPresent, EventTime: when}
}

func online(id, merchant, cat string, cents int64, when time.Time) txn.Transaction {
	// Online merchants report their head office, which is in Vancouver here,
	// three time zones from the cardholder. The time-of-day logic must not
	// be fooled by that.
	return txn.Transaction{ID: id, CardID: "c", MerchantID: merchant, Category: cat, AmountCents: cents, Lat: 49.28, Lon: -123.12, Channel: txn.CardNotPresent, EventTime: when}
}

func has(res Result, rule string) bool {
	for _, r := range res.Reasons {
		if r.Rule == rule {
			return true
		}
	}
	return false
}

func TestNormalPurchasePasses(t *testing.T) {
	s := habit(t)
	res := Score(s, cp("n", "m-coffee", "coffee", 700, wLat, wLon, at(31, 9, wLon)), nil, DefaultThresholds)
	if res.Severity != "" || len(res.Reasons) != 0 {
		t.Fatalf("coffee flagged: %+v", res)
	}
}

func TestCardTestingThenCashOut(t *testing.T) {
	s := habit(t)
	when := at(31, 14, wLon)
	var last Result
	for i := 0; i < 4; i++ {
		tx := online("p", "m-web", "online_retail", 99, when.Add(time.Duration(i)*30*time.Second))
		last = Score(s, tx, nil, DefaultThresholds)
		Apply(s, tx, last)
		if i < 2 && has(last, "card_testing") {
			t.Fatalf("probe %d already flagged as card testing", i+1)
		}
	}
	if !has(last, "card_testing") || last.Severity != txn.Block {
		t.Fatalf("third+ probe not blocked: %+v", last)
	}
	cash := Score(s, online("x", "m-web2", "electronics", 89900, when.Add(10*time.Minute)), nil, DefaultThresholds)
	if !has(cash, "card_testing") || cash.Severity != txn.Block {
		t.Fatalf("cash-out after probes not blocked: %+v", cash)
	}
	if !strings.Contains(cash.Reasons[0].Detail, "probe") {
		t.Fatalf("top reason should explain the probes: %+v", cash.Reasons[0])
	}
}

func TestImpossibleTravel(t *testing.T) {
	s := habit(t)
	last := s.LastCPTime
	// Vancouver 90 minutes after the last Waterloo swipe.
	res := Score(s, cp("v", "m-van", "electronics", 5000, 49.2827, -123.1207, last.Add(90*time.Minute)), nil, DefaultThresholds)
	if !has(res, "impossible_travel") || res.Severity != txn.Block {
		t.Fatalf("90 minute Waterloo to Vancouver not blocked: %+v", res)
	}
	// Same trip ten hours later is a plausible flight.
	res = Score(s, cp("v", "m-van", "electronics", 5000, 49.2827, -123.1207, last.Add(10*time.Hour)), nil, DefaultThresholds)
	if has(res, "impossible_travel") {
		t.Fatalf("ten hour gap flagged as impossible: %+v", res)
	}
	// Short hops never count, however fast.
	res = Score(s, cp("k", "m-kit", "coffee", 600, 43.4516, -80.4925, last.Add(5*time.Minute)), nil, DefaultThresholds)
	if has(res, "impossible_travel") {
		t.Fatal("Waterloo to Kitchener flagged")
	}
}

func TestFarFromHomeSwitchedOffByFlight(t *testing.T) {
	s := habit(t)
	far := cp("f", "m-cal", "clothing", 9000, 51.0447, -114.0719, s.LastCPTime.Add(48*time.Hour))
	if res := Score(s, far, nil, DefaultThresholds); !has(res, "far_from_home") {
		t.Fatalf("Calgary swipe with no flight not noted: %+v", res)
	}
	flight := online("air", "m-air", "airline", 42000, s.LastCPTime.Add(time.Hour))
	Apply(s, flight, Score(s, flight, nil, DefaultThresholds))
	if res := Score(s, far, nil, DefaultThresholds); has(res, "far_from_home") {
		t.Fatalf("traveller with a booked flight flagged: %+v", res)
	}
}

func TestAmountSpikeIsPersonal(t *testing.T) {
	s := habit(t)
	res := Score(s, cp("b", "m-grocer", "grocery", 90000, wLat, wLon, at(31, 12, wLon)), nil, DefaultThresholds)
	if !has(res, "amount_spike") {
		t.Fatalf("$900 grocery run not a spike for a $60 shopper: %+v", res)
	}
	// On its own a spike is a nudge, never a block: people buy laptops.
	if res.Severity == txn.Block {
		t.Fatalf("amount alone blocked: %+v", res)
	}
	// New cards have no baseline, so no spike opinion at all.
	if res := Score(NewCardState(), cp("b", "m", "grocery", 90000, wLat, wLon, t0), nil, DefaultThresholds); has(res, "amount_spike") {
		t.Fatal("spike on a brand new card")
	}
}

func TestOddHourUsesHomeTimeForOnline(t *testing.T) {
	s := habit(t)
	// 03:00 in Waterloo. The merchant is in Vancouver where it is midnight,
	// which is also odd, but the point is the rule must judge by home time.
	res := Score(s, online("o", "m-web", "gift_cards", 25000, at(31, 3, wLon)), nil, DefaultThresholds)
	if !has(res, "odd_hour_risky") {
		t.Fatalf("3am gift cards not odd: %+v", res)
	}
	// 13:00 home time is normal even though the merchant lon would say 10:00.
	res = Score(s, online("o", "m-web", "gift_cards", 2500, at(31, 13, wLon)), nil, DefaultThresholds)
	if has(res, "odd_hour_risky") {
		t.Fatalf("1pm purchase flagged as odd hour: %+v", res)
	}
}

func TestVelocityAndNewMerchantBurst(t *testing.T) {
	s := habit(t)
	when := at(31, 15, wLon)
	var res Result
	for i := 0; i < 6; i++ {
		tx := cp("l", "m-new-"+string(rune('a'+i)), "clothing", 9000, wLat+0.01, wLon, when.Add(time.Duration(i)*7*time.Minute))
		res = Score(s, tx, nil, DefaultThresholds)
		Apply(s, tx, res)
	}
	if !has(res, "velocity") || !has(res, "new_merchant_burst") || res.Severity == "" {
		t.Fatalf("six new shops in 35 minutes not flagged: %+v", res)
	}
}

type flagged map[string]bool

func (f flagged) FlaggedSince(m string) (time.Time, bool) { return t0, f[m] }

func TestSkimmerExposureNeedsCompany(t *testing.T) {
	s := habit(t)
	risk := flagged{"m-gas": true}
	home := cp("h", "m-coffee", "coffee", 650, wLat, wLon, at(31, 9, wLon))
	res := Score(s, home, risk, DefaultThresholds)
	if !has(res, "skimmer_exposure") {
		t.Fatalf("exposure not noted: %+v", res)
	}
	if res.Severity != "" {
		t.Fatalf("exposure alone should not alert on a normal coffee: %+v", res)
	}
	clone := cp("c", "m-mtl", "electronics", 40000, 45.5019, -73.5674, s.LastCPTime.Add(30*time.Hour))
	if res := Score(s, clone, risk, DefaultThresholds); res.Severity == "" {
		t.Fatalf("exposed card in Montreal buying electronics passed: %+v", res)
	}
	if res := Score(s, clone, nil, DefaultThresholds); has(res, "skimmer_exposure") {
		t.Fatal("exposure without a risk table")
	}
}

func TestNoisyOR(t *testing.T) {
	s := habit(t)
	res := Score(s, online("o", "m-web", "gift_cards", 90000, at(31, 3, wLon)), nil, DefaultThresholds)
	keep := 1.0
	for _, r := range res.Reasons {
		keep *= 1 - r.P
	}
	if math.Abs(res.Score-(1-keep)) > 0.002 {
		t.Fatalf("score %v is not the noisy-OR of %+v", res.Score, res.Reasons)
	}
	for i := 1; i < len(res.Reasons); i++ {
		if res.Reasons[i].P > res.Reasons[i-1].P {
			t.Fatal("reasons not sorted strongest first")
		}
	}
}

func TestAlertedTransactionsAreNotLearned(t *testing.T) {
	s := habit(t)
	before := s.N
	beforeMean := s.LogMean
	tx := online("x", "m-web", "gift_cards", 120000, at(31, 3, wLon))
	res := Score(s, tx, nil, DefaultThresholds)
	if res.Severity == "" {
		t.Fatalf("setup: expected an alert, got %+v", res)
	}
	Apply(s, tx, res)
	if s.N != before || s.LogMean != beforeMean || s.Categories["gift_cards"] != 0 {
		t.Fatal("alerted transaction changed the profile")
	}
	if len(s.Recent) == 0 || s.Recent[len(s.Recent)-1].Cents != 120000 {
		t.Fatal("alerted transaction not remembered for velocity")
	}
}

func TestHomeIgnoresTrips(t *testing.T) {
	s := habit(t)
	lat, lon := s.HomeLat, s.HomeLon
	for i := 0; i < 10; i++ {
		s.Learn(cp("t", "m-van", "restaurant", 4000, 49.28, -123.12, s.LastEvent.Add(time.Hour)))
	}
	if s.HomeLat != lat || s.HomeLon != lon {
		t.Fatalf("a trip moved home from %v,%v to %v,%v", lat, lon, s.HomeLat, s.HomeLon)
	}
}

func TestStateRoundTrip(t *testing.T) {
	s := habit(t)
	got, err := UnmarshalState(s.Marshal())
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Marshal()) != string(s.Marshal()) {
		t.Fatal("state changed across marshal")
	}
	// Scoring from the restored state must be identical: that is what makes
	// restore-from-changelog safe.
	tx := online("o", "m-web", "gift_cards", 25000, at(31, 3, wLon))
	if a, b := Score(s, tx, nil, DefaultThresholds), Score(got, tx, nil, DefaultThresholds); a.Score != b.Score {
		t.Fatalf("restored state scores %v, original %v", b.Score, a.Score)
	}
	if len(s.Marshal()) > 4096 {
		t.Fatalf("state is %d bytes; keep the changelog small", len(s.Marshal()))
	}
}

func TestRecentWindowIsBounded(t *testing.T) {
	s := NewCardState()
	for i := 0; i < 500; i++ {
		s.Remember(online("o", "m", "x", 100, t0.Add(time.Duration(i)*time.Second)), false)
	}
	if len(s.Recent) > maxRecent {
		t.Fatalf("recent grew to %d", len(s.Recent))
	}
	s.Remember(online("o", "m", "x", 100, t0.Add(3*time.Hour)), false)
	if len(s.Recent) != 1 {
		t.Fatalf("old entries not pruned: %d left", len(s.Recent))
	}
}

func TestRuleNames(t *testing.T) {
	if len(RuleNames()) != 8 {
		t.Fatalf("got %v", RuleNames())
	}
}

func BenchmarkScoreAndApply(b *testing.B) {
	s := NewCardState()
	tx := cp("b", "m", "grocery", 6000, wLat, wLon, t0)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		tx.EventTime = t0.Add(time.Duration(i) * time.Minute)
		tx.AmountCents = 4000 + int64(i%5000)
		Apply(s, tx, Score(s, tx, NoRisk{}, DefaultThresholds))
	}
}

func BenchmarkStateMarshal(b *testing.B) {
	s := NewCardState()
	for i := 0; i < 200; i++ {
		tx := cp("b", "m"+string(rune('a'+i%26)), "grocery", 6000, wLat, wLon, t0.Add(time.Duration(i)*time.Hour))
		Apply(s, tx, Score(s, tx, NoRisk{}, DefaultThresholds))
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = s.Marshal()
	}
}

func TestDuplicateIDs(t *testing.T) {
	s := NewCardState()
	tx := cp("dup-1", "m", "coffee", 500, wLat, wLon, t0)
	if s.Duplicate("dup-1") {
		t.Fatal("unseen id reported as duplicate")
	}
	Apply(s, tx, Score(s, tx, nil, DefaultThresholds))
	if !s.Duplicate("dup-1") || s.Seen != 1 {
		t.Fatal("applied id not remembered")
	}
	for i := 0; i < maxRecentIDs; i++ {
		x := cp("x", "m", "coffee", 500, wLat, wLon, t0.Add(time.Duration(i+1)*time.Minute))
		x.ID = fmt.Sprint("later-", i)
		Apply(s, x, Score(s, x, nil, DefaultThresholds))
	}
	if s.Duplicate("dup-1") {
		t.Fatal("id window is not bounded")
	}
}
