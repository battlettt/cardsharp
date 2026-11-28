package cpp

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/battlettt/cardsharp/internal/txn"
)

var t0 = time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

func shop(a *Analyzer, card, merchant string, day int) {
	a.ObserveTxn(txn.Transaction{CardID: card, MerchantID: merchant, Channel: txn.CardPresent, EventTime: t0.AddDate(0, 0, day)})
}

func fraud(a *Analyzer, card string, day int) {
	a.ObserveChargeback(txn.Chargeback{CardID: card, TxnTime: t0.AddDate(0, 0, day)})
}

// town builds 1000 cards. Everyone shops at the big grocer. Cards 0-199 also
// use gas station G1 (skimmed) and the coffee shop next door C1. Cards
// 200-399 use an unskimmed station G2.
func town() *Analyzer {
	a := New(DefaultConfig())
	for i := 0; i < 1000; i++ {
		c := fmt.Sprintf("card-%d", i)
		shop(a, c, "grocer", 1)
		switch {
		case i < 200:
			shop(a, c, "G1", 5)
			if i%2 == 0 {
				shop(a, c, "C1", 5)
			}
		case i < 400:
			shop(a, c, "G2", 5)
		}
	}
	return a
}

func flaggedSet(rs []txn.MerchantRisk) map[string]bool {
	out := map[string]bool{}
	for _, r := range rs {
		if r.Flagged {
			out[r.MerchantID] = true
		}
	}
	return out
}

func TestFindsSkimmerAndExplainsAwayNeighbour(t *testing.T) {
	a := town()
	// 60 of the 200 G1 customers get cloned. Half of them also had coffee at
	// C1, so C1's raw fraud rate is just as high as G1's.
	for i := 0; i < 60; i++ {
		fraud(a, fmt.Sprintf("card-%d", i), 15)
	}
	// Background fraud unrelated to any merchant.
	for i := 500; i < 520; i++ {
		fraud(a, fmt.Sprintf("card-%d", i), 15)
	}
	got := flaggedSet(a.Evaluate(t0.AddDate(0, 0, 20)))
	if !got["G1"] {
		t.Fatal("skimmed station not flagged")
	}
	for _, innocent := range []string{"C1", "G2", "grocer"} {
		if got[innocent] {
			t.Errorf("%s flagged", innocent)
		}
	}
	if _, ok := a.FlaggedSince("G1"); !ok {
		t.Fatal("FlaggedSince does not report G1")
	}
}

func TestPopularMerchantNeverFlaggedOnCounts(t *testing.T) {
	a := town()
	// 40 random frauds: every one of them shopped at the grocer, because
	// everyone does. 40 fraud cards is a big count but an ordinary rate.
	for i := 0; i < 1000; i += 25 {
		fraud(a, fmt.Sprintf("card-%d", i), 15)
	}
	if got := flaggedSet(a.Evaluate(t0.AddDate(0, 0, 20))); got["grocer"] || len(got) > 0 {
		t.Fatalf("flagged on raw counts: %v", got)
	}
}

func TestTwoIndependentSkimmers(t *testing.T) {
	a := town()
	for i := 0; i < 50; i++ {
		fraud(a, fmt.Sprintf("card-%d", i), 15) // G1 victims
	}
	for i := 200; i < 245; i++ {
		fraud(a, fmt.Sprintf("card-%d", i), 15) // G2 victims
	}
	got := flaggedSet(a.Evaluate(t0.AddDate(0, 0, 20)))
	if !got["G1"] || !got["G2"] || got["C1"] {
		t.Fatalf("want G1 and G2 only, got %v", got)
	}
}

func TestNeedsMinimumEvidence(t *testing.T) {
	a := town()
	for i := 0; i < DefaultConfig().MinFraudCards-1; i++ {
		fraud(a, fmt.Sprintf("card-%d", i), 15)
	}
	if got := flaggedSet(a.Evaluate(t0.AddDate(0, 0, 20))); len(got) > 0 {
		t.Fatalf("flagged on %d cards: %v", DefaultConfig().MinFraudCards-1, got)
	}
}

func TestVisitsAfterFraudDoNotCount(t *testing.T) {
	a := New(DefaultConfig())
	for i := 0; i < 300; i++ {
		c := fmt.Sprintf("card-%d", i)
		shop(a, c, "grocer", 1)
		if i < 30 {
			fraud(a, c, 10)
			shop(a, c, "pawnshop", 11) // where the fraudster spent it
		}
	}
	for i := 30; i < 60; i++ {
		shop(a, fmt.Sprintf("card-%d", i), "pawnshop", 11)
	}
	if got := flaggedSet(a.Evaluate(t0.AddDate(0, 0, 20))); got["pawnshop"] {
		t.Fatal("place the money was spent was treated as the point of compromise")
	}
}

func TestUnflagsWhenEvidenceFades(t *testing.T) {
	a := New(DefaultConfig())
	for i := 0; i < 400; i++ {
		c := fmt.Sprintf("card-%d", i)
		shop(a, c, "grocer", 1)
		if i < 40 {
			shop(a, c, "kiosk", 2)
		}
		if i < 12 {
			fraud(a, c, 10)
		}
	}
	if !flaggedSet(a.Evaluate(t0.AddDate(0, 0, 11)))["kiosk"] {
		t.Fatal("setup: kiosk should be flagged on 12 of 40")
	}
	// Then hundreds of clean customers turn up.
	for i := 400; i < 1400; i++ {
		shop(a, fmt.Sprintf("card-%d", i), "kiosk", 12)
	}
	if flaggedSet(a.Evaluate(t0.AddDate(0, 0, 13)))["kiosk"] {
		t.Fatal("kiosk still flagged after the rate fell to ordinary")
	}
	if _, ok := a.FlaggedSince("kiosk"); ok {
		t.Fatal("FlaggedSince still reports kiosk")
	}
}

func TestOnlineTransactionsAreNotVisits(t *testing.T) {
	a := New(DefaultConfig())
	a.ObserveTxn(txn.Transaction{CardID: "c", MerchantID: "web", Channel: txn.CardNotPresent, EventTime: t0})
	if len(a.visits["c"]) != 0 || !a.cards["c"] {
		t.Fatal("online purchase recorded as a visit, or card not counted")
	}
}

func TestEmpty(t *testing.T) {
	if New(DefaultConfig()).Evaluate(t0) != nil {
		t.Fatal("empty analyzer returned verdicts")
	}
}

func TestWilsonLower(t *testing.T) {
	cases := []struct {
		k, n int
		want float64
	}{
		{0, 10, 0},
		{5, 10, 0.2366},
		{30, 80, 0.2769},
		{40, 80, 0.3933},
		{2, 2, 0.3424},
	}
	for _, c := range cases {
		if got := WilsonLower(c.k, c.n, 1.96); math.Abs(got-c.want) > 0.001 {
			t.Errorf("Wilson(%d/%d) = %.4f, want %.4f", c.k, c.n, got, c.want)
		}
	}
	// The whole point: 2 of 2 must rank below 40 of 80.
	if WilsonLower(2, 2, 1.96) >= WilsonLower(40, 80, 1.96) {
		t.Fatal("small sample outranks large one")
	}
	if WilsonLower(0, 0, 1.96) != 0 {
		t.Fatal("n=0")
	}
}
