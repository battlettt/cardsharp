package world

import (
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/battlettt/cardsharp/internal/geo"
	"github.com/battlettt/cardsharp/internal/txn"
)

func small() Config {
	c := DefaultConfig()
	c.Cards, c.Days, c.Testers, c.TakeOvers, c.LostCards = 400, 40, 6, 6, 5
	return c
}

func fingerprint(w *World) string {
	h := sha256.New()
	for _, e := range w.Events {
		fmt.Fprintf(h, "%s|%s|%s|%d|%d|%v|%s\n", e.Txn.ID, e.Txn.CardID, e.Txn.MerchantID, e.Txn.AmountCents, e.Txn.EventTime.UnixNano(), e.Fraud, e.Scenario)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func TestDeterministic(t *testing.T) {
	a, b := Generate(small()), Generate(small())
	if fingerprint(a) != fingerprint(b) {
		t.Fatal("same seed produced different worlds")
	}
	c := small()
	c.Seed = 7
	if fingerprint(Generate(c)) == fingerprint(a) {
		t.Fatal("different seeds produced the same world")
	}
}

func TestEveryTransactionIsValidAndOrdered(t *testing.T) {
	w := Generate(small())
	seen := map[string]bool{}
	for i, e := range w.Events {
		if err := e.Txn.Validate(); err != nil {
			t.Fatalf("event %d: %v", i, err)
		}
		if seen[e.Txn.ID] {
			t.Fatalf("duplicate id %s", e.Txn.ID)
		}
		seen[e.Txn.ID] = true
		if i > 0 && e.Txn.EventTime.Before(w.Events[i-1].Txn.EventTime) {
			t.Fatalf("event %d out of order", i)
		}
	}
}

func TestAllScenariosPresent(t *testing.T) {
	w := Generate(small())
	count := map[string]int{}
	for _, e := range w.Events {
		count[e.Scenario]++
		isFraud := e.Scenario == CardTesting || e.Scenario == TakeOver || e.Scenario == LostCard || e.Scenario == SkimmerClone
		if e.Fraud != isFraud {
			t.Fatalf("label mismatch: %s fraud=%v", e.Scenario, e.Fraud)
		}
	}
	for _, s := range []string{Legit, CardTesting, TakeOver, LostCard, SkimmerClone, LegitTrip, LegitBigSpend} {
		if count[s] == 0 {
			t.Errorf("no %s events", s)
		}
	}
	if len(w.Compromised) != small().Skimmers {
		t.Errorf("compromised = %d", len(w.Compromised))
	}
}

func TestChargebacksMatchFraud(t *testing.T) {
	w := Generate(small())
	fraud := map[string]txn.Transaction{}
	for _, e := range w.Events {
		if e.Fraud {
			fraud[e.Txn.ID] = e.Txn
		}
	}
	if len(w.Chargebacks) != len(fraud) {
		t.Fatalf("%d chargebacks for %d fraud transactions", len(w.Chargebacks), len(fraud))
	}
	for i, cb := range w.Chargebacks {
		tx, ok := fraud[cb.TxnID]
		if !ok {
			t.Fatalf("chargeback for non-fraud %s", cb.TxnID)
		}
		if d := cb.ReportedAt.Sub(tx.EventTime); d < 24*time.Hour || d > 14*24*time.Hour {
			t.Fatalf("chargeback delay %v outside 1 to 14 days", d)
		}
		if i > 0 && cb.ReportedAt.Before(w.Chargebacks[i-1].ReportedAt) {
			t.Fatal("chargebacks not ordered")
		}
	}
}

func TestSkimmerVictimsVisitedTheSkimmer(t *testing.T) {
	w := Generate(small())
	visited := map[string]bool{}
	for _, e := range w.Events {
		for _, c := range w.Compromised {
			if e.Txn.MerchantID == c.MerchantID && !e.Txn.EventTime.Before(c.From) && !e.Txn.EventTime.After(c.To) {
				visited[e.Txn.CardID] = true
			}
		}
	}
	for _, e := range w.Events {
		if e.Scenario == SkimmerClone && !visited[e.Txn.CardID] {
			t.Fatalf("clone on %s, which never visited a skimmer", e.Txn.CardID)
		}
	}
}

func TestLegitTripsArePhysicallyPossible(t *testing.T) {
	// A legitimate traveller must never teleport. If the generator produced
	// that, the impossible-travel rule would be "wrong" through no fault of
	// its own.
	w := Generate(small())
	last := map[string]txn.Transaction{}
	for _, e := range w.Events {
		if e.Fraud || e.Txn.Channel != txn.CardPresent {
			continue
		}
		if p, ok := last[e.Txn.CardID]; ok {
			km := geo.HaversineKm(p.Lat, p.Lon, e.Txn.Lat, e.Txn.Lon)
			h := e.Txn.EventTime.Sub(p.EventTime).Hours()
			if km > 150 && h < km/900 {
				t.Fatalf("%s moved %.0f km in %.1f h", e.Txn.CardID, km, h)
			}
		}
		last[e.Txn.CardID] = e.Txn
	}
}

func TestTimelineMergesInOrder(t *testing.T) {
	w := Generate(small())
	tl := w.Timeline()
	if len(tl) != len(w.Events)+len(w.Chargebacks) {
		t.Fatalf("timeline has %d items", len(tl))
	}
	for i := 1; i < len(tl); i++ {
		if tl[i].At.Before(tl[i-1].At) {
			t.Fatal("timeline out of order")
		}
	}
}
