package console

import (
	"testing"
	"time"

	"github.com/battlettt/cardsharp/internal/txn"
)

func alert(id, card string, sev txn.Severity) txn.Alert {
	return txn.Alert{TxnID: id, CardID: card, Severity: sev, AmountCents: 100, EventTime: time.Unix(0, 0)}
}

func TestPrecisionRecallEitherOrder(t *testing.T) {
	v := NewView()
	v.AddAlert(alert("t1", "c1", txn.Block))
	v.AddAlert(alert("t2", "c1", txn.Review))
	v.AddChargeback(txn.Chargeback{TxnID: "t1"})
	// Chargeback before the alert is consumed (topics are read in parallel).
	v.AddChargeback(txn.Chargeback{TxnID: "t3"})
	v.AddAlert(alert("t3", "c2", txn.Review))
	v.AddChargeback(txn.Chargeback{TxnID: "t4"}) // missed fraud
	s := v.Stats()
	if s.Alerts != 3 || s.Blocks != 1 || s.Reviews != 2 || s.Chargebacks != 3 {
		t.Fatalf("counts: %+v", s)
	}
	if s.AlertsConfirmed != 2 || s.ChargebacksAlerted != 2 {
		t.Fatalf("confirmed: %+v", s)
	}
	if s.Precision < 0.666 || s.Precision > 0.667 || s.Recall < 0.666 || s.Recall > 0.667 {
		t.Fatalf("ratios: %+v", s)
	}
}

func TestDuplicatesCountedNotStored(t *testing.T) {
	v := NewView()
	v.AddAlert(alert("t1", "c1", txn.Block))
	v.AddAlert(alert("t1", "c1", txn.Block))
	v.AddChargeback(txn.Chargeback{TxnID: "t1"})
	v.AddChargeback(txn.Chargeback{TxnID: "t1"})
	s := v.Stats()
	if s.Alerts != 1 || s.Duplicates != 1 || s.Chargebacks != 1 || s.AlertsConfirmed != 1 {
		t.Fatalf("%+v", s)
	}
}

func TestRecentNewestFirstAndPerCard(t *testing.T) {
	v := NewView()
	for i := 0; i < recentCap+20; i++ {
		card := "a"
		if i%2 == 1 {
			card = "b"
		}
		v.AddAlert(alert(string(rune(0x4e00+i)), card, txn.Review))
	}
	all := v.Recent("", 0)
	if len(all) != recentCap {
		t.Fatalf("ring holds %d", len(all))
	}
	if all[0].TxnID != string(rune(0x4e00+recentCap+19)) {
		t.Fatal("not newest first")
	}
	if b := v.Recent("b", 5); len(b) != 5 || b[0].CardID != "b" {
		t.Fatalf("per-card: %+v", b)
	}
	if len(v.Recent("b", 0)) != perCardCap {
		t.Fatal("per-card cap not applied")
	}
}

func TestSubscribeFilters(t *testing.T) {
	v := NewView()
	all, stopAll := v.Subscribe("")
	defer stopAll()
	onlyB, stopB := v.Subscribe("b")
	v.AddAlert(alert("1", "a", txn.Review))
	v.AddAlert(alert("2", "b", txn.Block))
	if got := (<-all).TxnID; got != "1" {
		t.Fatal(got)
	}
	if got := (<-all).TxnID; got != "2" {
		t.Fatal(got)
	}
	if got := (<-onlyB).TxnID; got != "2" {
		t.Fatalf("filter let through %s", got)
	}
	stopB()
	v.AddAlert(alert("3", "b", txn.Block))
	select {
	case a := <-onlyB:
		t.Fatalf("unsubscribed watcher got %s", a.TxnID)
	default:
	}
}

func TestSlowSubscriberDoesNotBlock(t *testing.T) {
	v := NewView()
	_, stop := v.Subscribe("")
	defer stop()
	done := make(chan struct{})
	go func() {
		for i := 0; i < 1000; i++ {
			v.AddAlert(alert(string(rune(0x5000+i)), "c", txn.Review))
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a watcher that never reads stalled the view")
	}
}

func TestFlaggedMerchants(t *testing.T) {
	v := NewView()
	v.PutRisk(txn.MerchantRisk{MerchantID: "m1", Flagged: true})
	v.PutRisk(txn.MerchantRisk{MerchantID: "m2", Flagged: true})
	v.PutRisk(txn.MerchantRisk{MerchantID: "m2", Flagged: false})
	if s := v.Stats(); s.FlaggedMerchants != 1 || len(v.Flagged()) != 1 {
		t.Fatalf("%+v", s)
	}
}
