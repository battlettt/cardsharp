// Package txn defines the events that flow through cardsharp's topics and the
// wire formats they travel in.
//
// Transactions have two schema versions. v1 carried the amount as a float of
// dollars, which is a classic money bug: 0.1 + 0.2 is not 0.3 in binary
// floating point. v2 carries integer cents and an explicit channel. The decoder
// accepts both and upgrades v1 on read, so old producers keep working while
// new ones move over (see docs/adr/0003-versioned-json-not-registry.md).
package txn

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// Channel says whether the physical card was at the terminal.
type Channel string

const (
	CardPresent    Channel = "card_present"
	CardNotPresent Channel = "online"
)

// CurrentVersion is the schema version every cardsharp producer writes.
const CurrentVersion = 2

// Transaction is a single card authorization, in the current (v2) shape.
type Transaction struct {
	V           int       `json:"v"`
	ID          string    `json:"id"`
	CardID      string    `json:"card_id"`
	MerchantID  string    `json:"merchant_id"`
	Category    string    `json:"category"`
	AmountCents int64     `json:"amount_cents"`
	Currency    string    `json:"currency"`
	Lat         float64   `json:"lat"`
	Lon         float64   `json:"lon"`
	Channel     Channel   `json:"channel"`
	EventTime   time.Time `json:"event_time"`
}

// v1 is the legacy wire shape. Kept only so the decoder can upgrade it.
type v1 struct {
	V           int     `json:"v"`
	ID          string  `json:"id"`
	Card        string  `json:"card"`
	Merchant    string  `json:"merchant"`
	Category    string  `json:"category"`
	Amount      float64 `json:"amount"`
	Lat         float64 `json:"lat"`
	Lon         float64 `json:"lon"`
	CardPresent bool    `json:"card_present"`
	TS          int64   `json:"ts"` // unix millis
}

// ErrUnknownVersion is returned for a schema version this build cannot read.
var ErrUnknownVersion = errors.New("unknown schema version")

// Decode parses any supported schema version and returns a validated v2
// transaction. Anything it cannot parse or validate is an error, which the
// scorer routes to the dead-letter topic instead of crashing on.
func Decode(b []byte) (Transaction, error) {
	var probe struct {
		V int `json:"v"`
	}
	if err := json.Unmarshal(b, &probe); err != nil {
		return Transaction{}, fmt.Errorf("not json: %w", err)
	}
	var t Transaction
	switch probe.V {
	case 1:
		var old v1
		if err := json.Unmarshal(b, &old); err != nil {
			return Transaction{}, fmt.Errorf("v1: %w", err)
		}
		t = Upgrade(old.ID, old.Card, old.Merchant, old.Category, old.Amount, old.Lat, old.Lon, old.CardPresent, old.TS)
	case 2:
		if err := json.Unmarshal(b, &t); err != nil {
			return Transaction{}, fmt.Errorf("v2: %w", err)
		}
	default:
		return Transaction{}, fmt.Errorf("%w: %d", ErrUnknownVersion, probe.V)
	}
	if err := t.Validate(); err != nil {
		return Transaction{}, err
	}
	return t, nil
}

// Upgrade converts v1 fields to a v2 transaction. Dollars are rounded to the
// nearest cent, which is exactly the repair the float format needed.
func Upgrade(id, card, merchant, category string, dollars, lat, lon float64, present bool, tsMillis int64) Transaction {
	ch := CardNotPresent
	if present {
		ch = CardPresent
	}
	return Transaction{
		V: CurrentVersion, ID: id, CardID: card, MerchantID: merchant, Category: category,
		AmountCents: int64(math.Round(dollars * 100)), Currency: "CAD",
		Lat: lat, Lon: lon, Channel: ch, EventTime: time.UnixMilli(tsMillis).UTC(),
	}
}

// Validate rejects transactions no real card network would send.
func (t Transaction) Validate() error {
	var problems []string
	if t.ID == "" {
		problems = append(problems, "missing id")
	}
	if t.CardID == "" {
		problems = append(problems, "missing card_id")
	}
	if t.MerchantID == "" {
		problems = append(problems, "missing merchant_id")
	}
	if t.AmountCents <= 0 {
		problems = append(problems, "amount must be positive")
	}
	if t.AmountCents > 10_000_000 { // $100k: above any card limit we model
		problems = append(problems, "amount above card limit")
	}
	if t.Lat < -90 || t.Lat > 90 || t.Lon < -180 || t.Lon > 180 {
		problems = append(problems, "coordinates out of range")
	}
	if t.Channel != CardPresent && t.Channel != CardNotPresent {
		problems = append(problems, fmt.Sprintf("unknown channel %q", t.Channel))
	}
	if t.EventTime.IsZero() {
		problems = append(problems, "missing event_time")
	}
	if len(problems) > 0 {
		return errors.New("invalid transaction: " + strings.Join(problems, ", "))
	}
	return nil
}

// Encode writes the current schema version.
func (t Transaction) Encode() []byte {
	t.V = CurrentVersion
	if t.Currency == "" {
		t.Currency = "CAD"
	}
	b, _ := json.Marshal(t)
	return b
}

// Dollars is for display only. Money math stays in cents.
func (t Transaction) Dollars() float64 { return float64(t.AmountCents) / 100 }

// Severity of an alert. Review goes to an analyst queue; block declines.
type Severity string

const (
	Review Severity = "review"
	Block  Severity = "block"
)

// Reason is one rule's contribution to a score, kept so every alert can be
// explained to the analyst (and the cardholder) in plain words.
type Reason struct {
	Rule   string  `json:"rule"`
	P      float64 `json:"p"`
	Detail string  `json:"detail"`
}

// Alert is what the scorer emits for a suspicious transaction.
type Alert struct {
	TxnID       string    `json:"txn_id"`
	CardID      string    `json:"card_id"`
	MerchantID  string    `json:"merchant_id"`
	Category    string    `json:"category"`
	AmountCents int64     `json:"amount_cents"`
	Score       float64   `json:"score"`
	Severity    Severity  `json:"severity"`
	Reasons     []Reason  `json:"reasons"`
	EventTime   time.Time `json:"event_time"`
	ScoredAt    time.Time `json:"scored_at"`
}

// Chargeback is ground truth arriving late: the cardholder disputed a
// transaction days after it happened. The simulator knows which transactions
// were fraud and emits these on a delay, the way a real issuer learns.
type Chargeback struct {
	TxnID      string    `json:"txn_id"`
	CardID     string    `json:"card_id"`
	MerchantID string    `json:"merchant_id"`
	Scenario   string    `json:"scenario"`
	TxnTime    time.Time `json:"txn_time"`
	ReportedAt time.Time `json:"reported_at"`
}

// MerchantRisk is the investigator's verdict on one merchant.
type MerchantRisk struct {
	MerchantID string    `json:"merchant_id"`
	FraudCards int       `json:"fraud_cards"`
	TotalCards int       `json:"total_cards"`
	Rate       float64   `json:"rate"`
	WilsonLow  float64   `json:"wilson_low"`
	BaseRate   float64   `json:"base_rate"`
	Lift       float64   `json:"lift"`
	Flagged    bool      `json:"flagged"`
	UpdatedAt  time.Time `json:"updated_at"`
}
