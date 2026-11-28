package txn

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func valid() Transaction {
	return Transaction{V: 2, ID: "t1", CardID: "card-1", MerchantID: "m1", Category: "coffee", AmountCents: 650,
		Currency: "CAD", Lat: 43.46, Lon: -80.52, Channel: CardPresent, EventTime: time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)}
}

func TestRoundTripV2(t *testing.T) {
	in := valid()
	out, err := Decode(in.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if out != in {
		t.Fatalf("round trip changed the transaction:\n in  %+v\n out %+v", in, out)
	}
}

func TestV1UpgradeRepairsFloatMoney(t *testing.T) {
	cases := []struct {
		amount string
		cents  int64
	}{
		{"19.99", 1999},
		{"0.3", 30},
		{"0.30000000000000004", 30}, // what 0.1 + 0.2 actually is in float64
		{"1234.565", 123457},
	}
	for _, c := range cases {
		raw := `{"v":1,"id":"t9","card":"card-2","merchant":"m2","category":"gas","amount":` + c.amount +
			`,"lat":43.4,"lon":-80.5,"card_present":true,"ts":1788264000000}`
		got, err := Decode([]byte(raw))
		if err != nil {
			t.Fatalf("%s: %v", c.amount, err)
		}
		if got.AmountCents != c.cents {
			t.Errorf("amount %s: got %d cents, want %d", c.amount, got.AmountCents, c.cents)
		}
		if got.V != CurrentVersion || got.Channel != CardPresent || got.CardID != "card-2" {
			t.Errorf("upgrade lost fields: %+v", got)
		}
	}
}

func TestV1OnlineChannel(t *testing.T) {
	got, err := Decode([]byte(`{"v":1,"id":"a","card":"c","merchant":"m","amount":5,"lat":1,"lon":1,"card_present":false,"ts":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if got.Channel != CardNotPresent {
		t.Fatalf("channel = %q", got.Channel)
	}
}

func TestUnknownVersion(t *testing.T) {
	_, err := Decode([]byte(`{"v":3,"id":"x"}`))
	if !errors.Is(err, ErrUnknownVersion) {
		t.Fatalf("want ErrUnknownVersion, got %v", err)
	}
	if _, err := Decode([]byte(`{"id":"x"}`)); !errors.Is(err, ErrUnknownVersion) {
		t.Fatalf("missing version should be unknown, got %v", err)
	}
}

func TestNotJSON(t *testing.T) {
	if _, err := Decode([]byte("not json")); err == nil {
		t.Fatal("expected error")
	}
}

func TestValidation(t *testing.T) {
	cases := map[string]func(*Transaction){
		"missing id":               func(t *Transaction) { t.ID = "" },
		"missing card_id":          func(t *Transaction) { t.CardID = "" },
		"missing merchant_id":      func(t *Transaction) { t.MerchantID = "" },
		"amount must be positive":  func(t *Transaction) { t.AmountCents = 0 },
		"amount above card limit":  func(t *Transaction) { t.AmountCents = 10_000_001 },
		"coordinates out of range": func(t *Transaction) { t.Lat = 91 },
		"unknown channel":          func(t *Transaction) { t.Channel = "fax" },
		"missing event_time":       func(t *Transaction) { t.EventTime = time.Time{} },
	}
	for want, mutate := range cases {
		tx := valid()
		mutate(&tx)
		err := tx.Validate()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v", want, err)
		}
		if _, err := Decode(tx.Encode()); err == nil {
			t.Errorf("%s: Decode accepted an invalid transaction", want)
		}
	}
}

func TestValidationReportsEveryProblem(t *testing.T) {
	err := Transaction{Channel: CardPresent}.Validate()
	for _, want := range []string{"missing id", "missing card_id", "amount must be positive", "missing event_time"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

func TestEncodeDefaults(t *testing.T) {
	tx := valid()
	tx.V, tx.Currency = 0, ""
	out, err := Decode(tx.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if out.V != CurrentVersion || out.Currency != "CAD" {
		t.Fatalf("defaults not applied: %+v", out)
	}
}

func TestDollars(t *testing.T) {
	if d := (Transaction{AmountCents: 1999}).Dollars(); d != 19.99 {
		t.Fatalf("got %v", d)
	}
}
