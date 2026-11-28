// Package score is the fraud detector itself: a per-card behavioural profile
// and a set of explainable rules. It has no Kafka in it at all, which is what
// lets the same code run in the streaming scorer, the offline evaluator and
// the unit tests with identical results.
package score

import (
	"encoding/json"
	"math"
	"time"

	"github.com/battlettt/cardsharp/internal/geo"
	"github.com/battlettt/cardsharp/internal/txn"
)

// Profile tuning. These are deliberately few and named.
const (
	ewmaAlpha     = 0.08             // weight of the newest amount in the running average
	homeAlpha     = 0.05             // how fast "home" follows the cardholder
	recentWindow  = 60 * time.Minute // velocity look-back
	maxRecent     = 48
	maxVisits     = 32
	maxKnownMerch = 96
	maxRecentIDs  = 64
	visitLookback = 45 * 24 * time.Hour
)

// Recent is one transaction remembered for velocity rules.
type Recent struct {
	T        time.Time `json:"t"`
	Cents    int64     `json:"c"`
	Online   bool      `json:"o,omitempty"`
	Merchant string    `json:"m"`
	NewMerch bool      `json:"n,omitempty"`
}

// Visit is a card-present visit, kept for skimmer exposure checks.
type Visit struct {
	Merchant string    `json:"m"`
	T        time.Time `json:"t"`
}

// CardState is everything the scorer knows about one card. It is small on
// purpose: it is written to a compacted Kafka changelog after every update
// and replayed into memory when a scorer instance takes over a partition.
type CardState struct {
	// Seen counts every transaction applied to this card, alerted or not.
	// It is the exactly-once witness: cmd/audit compares it with the number
	// of transactions for the card in the input topic. A lost record makes
	// it smaller; a record applied twice after a crash makes it bigger.
	Seen       int               `json:"s"`
	N          int               `json:"n"`
	LogMean    float64           `json:"lm"`
	LogVar     float64           `json:"lv"`
	Hours      [24]uint16        `json:"h"`
	Categories map[string]uint16 `json:"cat"`
	HomeLat    float64           `json:"hla"`
	HomeLon    float64           `json:"hlo"`
	HomeN      int               `json:"hn"`
	LastCPLat  float64           `json:"cla,omitempty"`
	LastCPLon  float64           `json:"clo,omitempty"`
	LastCPTime time.Time         `json:"ct,omitempty"`
	LastFlight time.Time         `json:"lf,omitempty"`
	Recent     []Recent          `json:"r,omitempty"`
	Visits     []Visit           `json:"v,omitempty"`
	Known      []string          `json:"k,omitempty"`   // merchants seen before, oldest first
	IDs        []string          `json:"ids,omitempty"` // last transaction ids applied, for dedupe
	LastEvent  time.Time         `json:"le"`
}

// NewCardState returns an empty profile.
func NewCardState() *CardState { return &CardState{Categories: map[string]uint16{}} }

// Marshal and UnmarshalState are the changelog codec.
func (s *CardState) Marshal() []byte { b, _ := json.Marshal(s); return b }

// UnmarshalState decodes a changelog value.
func UnmarshalState(b []byte) (*CardState, error) {
	s := NewCardState()
	if err := json.Unmarshal(b, s); err != nil {
		return nil, err
	}
	if s.Categories == nil {
		s.Categories = map[string]uint16{}
	}
	return s, nil
}

// Duplicate reports whether a transaction id was already applied to this
// card. Kafka transactions make the pipeline exactly-once from the topic
// onward, but they cannot help when a client times out, retries, and the
// first attempt had in fact been written: the input topic then holds the
// same transaction twice. Remembering recent ids per card makes the scorer
// an idempotent consumer, which closes that gap. Retries arrive within
// seconds, so the last 64 ids per card is plenty.
func (s *CardState) Duplicate(id string) bool {
	for i := len(s.IDs) - 1; i >= 0; i-- {
		if s.IDs[i] == id {
			return true
		}
	}
	return false
}

func (s *CardState) knows(merchant string) bool {
	for _, m := range s.Known {
		if m == merchant {
			return true
		}
	}
	return false
}

// localHour is the hour of day where the cardholder is. Card-present
// transactions happen where the terminal is. Online ones carry the merchant's
// head-office location, which says nothing about the cardholder, so those use
// the card's home instead.
func (s *CardState) localHour(t txn.Transaction) int {
	lon := t.Lon
	if t.Channel == txn.CardNotPresent && s.HomeN > 0 {
		lon = s.HomeLon
	}
	return geo.LocalHour(t.EventTime.Hour(), lon)
}

func (s *CardState) hourShare(h int) float64 {
	total := 0
	for _, c := range s.Hours {
		total += int(c)
	}
	if total == 0 {
		return 1
	}
	return float64(s.Hours[h]) / float64(total)
}

// recentWithin returns remembered transactions within d before t.
func (s *CardState) recentWithin(t time.Time, d time.Duration) []Recent {
	var out []Recent
	for _, r := range s.Recent {
		if !r.T.Before(t.Add(-d)) && !r.T.After(t) {
			out = append(out, r)
		}
	}
	return out
}

// Learn folds a transaction into the profile. Apply only calls it for
// transactions that raised no alert.
func (s *CardState) Learn(t txn.Transaction) {
	x := math.Log(float64(t.AmountCents))
	if s.N == 0 {
		s.LogMean = x
		s.LogVar = 0.25
	} else {
		d := x - s.LogMean
		s.LogMean += ewmaAlpha * d
		s.LogVar = (1 - ewmaAlpha) * (s.LogVar + ewmaAlpha*d*d)
	}
	s.N++
	s.Hours[s.localHour(t)]++
	if s.Categories[t.Category] < math.MaxUint16 {
		s.Categories[t.Category]++
	}
	if t.Category == "airline" {
		s.LastFlight = t.EventTime
	}
	if t.Channel == txn.CardPresent {
		s.learnHome(t)
		s.LastCPLat, s.LastCPLon, s.LastCPTime = t.Lat, t.Lon, t.EventTime
		s.Visits = append(s.Visits, Visit{Merchant: t.MerchantID, T: t.EventTime})
		s.Visits = pruneVisits(s.Visits, t.EventTime)
	}
	if !s.knows(t.MerchantID) {
		s.Known = append(s.Known, t.MerchantID)
		if len(s.Known) > maxKnownMerch {
			s.Known = s.Known[len(s.Known)-maxKnownMerch:]
		}
	}
	s.LastEvent = t.EventTime
}

// Remember records a transaction for velocity rules whether or not it was
// learned from. Fraud attempts still count towards "too many, too fast".
func (s *CardState) Remember(t txn.Transaction, newMerchant bool) {
	s.Seen++
	s.IDs = append(s.IDs, t.ID)
	if len(s.IDs) > maxRecentIDs {
		s.IDs = s.IDs[len(s.IDs)-maxRecentIDs:]
	}
	s.Recent = append(s.Recent, Recent{T: t.EventTime, Cents: t.AmountCents, Online: t.Channel == txn.CardNotPresent, Merchant: t.MerchantID, NewMerch: newMerchant})
	cut := t.EventTime.Add(-recentWindow)
	i := 0
	for i < len(s.Recent) && s.Recent[i].T.Before(cut) {
		i++
	}
	s.Recent = s.Recent[i:]
	if len(s.Recent) > maxRecent {
		s.Recent = s.Recent[len(s.Recent)-maxRecent:]
	}
	if t.EventTime.After(s.LastEvent) {
		s.LastEvent = t.EventTime
	}
}

// learnHome keeps a slow-moving centre of card-present activity. It ignores
// points far from the current home once the home is established, so a trip
// to Vancouver does not drag "home" halfway across the country.
func (s *CardState) learnHome(t txn.Transaction) {
	if s.HomeN < 5 {
		s.HomeN++
		s.HomeLat += (t.Lat - s.HomeLat) / float64(s.HomeN)
		s.HomeLon += (t.Lon - s.HomeLon) / float64(s.HomeN)
		return
	}
	if geo.HaversineKm(s.HomeLat, s.HomeLon, t.Lat, t.Lon) > 150 {
		return
	}
	s.HomeN++
	s.HomeLat += homeAlpha * (t.Lat - s.HomeLat)
	s.HomeLon += homeAlpha * (t.Lon - s.HomeLon)
}

func pruneVisits(v []Visit, now time.Time) []Visit {
	cut := now.Add(-visitLookback)
	i := 0
	for i < len(v) && v[i].T.Before(cut) {
		i++
	}
	v = v[i:]
	if len(v) > maxVisits {
		v = v[len(v)-maxVisits:]
	}
	return v
}
