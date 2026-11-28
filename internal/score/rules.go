package score

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/battlettt/cardsharp/internal/geo"
	"github.com/battlettt/cardsharp/internal/txn"
)

// Thresholds turn a probability-like score into a decision.
type Thresholds struct {
	Review float64
	Block  float64
}

// DefaultThresholds were picked from the threshold sweep in docs/eval.md.
var DefaultThresholds = Thresholds{Review: 0.60, Block: 0.85}

// RiskTable answers "has this merchant been flagged as compromised, and
// since when". The streaming scorer backs it with the merchant-risk topic.
type RiskTable interface {
	FlaggedSince(merchantID string) (time.Time, bool)
}

// NoRisk is a RiskTable with nothing flagged.
type NoRisk struct{}

// FlaggedSince always reports not flagged.
func (NoRisk) FlaggedSince(string) (time.Time, bool) { return time.Time{}, false }

// Result is the scorer's verdict on one transaction.
type Result struct {
	Score    float64
	Severity txn.Severity // empty when the transaction passes
	Reasons  []txn.Reason
}

// Rule is one independent piece of evidence. Each returns a probability that
// the transaction is fraud given only that evidence, or 0 for "no opinion".
type rule struct {
	name string
	eval func(s *CardState, t txn.Transaction, risk RiskTable) (float64, string)
}

var rules = []rule{
	{"card_testing", cardTesting},
	{"impossible_travel", impossibleTravel},
	{"amount_spike", amountSpike},
	{"velocity", velocity},
	{"new_merchant_burst", newMerchantBurst},
	{"odd_hour_risky", oddHourRisky},
	{"far_from_home", farFromHome},
	{"skimmer_exposure", skimmerExposure},
}

// RuleNames lists every rule, for metrics labels and docs.
func RuleNames() []string {
	out := make([]string, len(rules))
	for i, r := range rules {
		out[i] = r.name
	}
	return out
}

// Score evaluates t against the card's profile. It does not mutate state;
// call Apply afterwards to update the profile with the decision.
//
// Rule outputs are combined with a noisy-OR: 1 - prod(1 - p_i). Two weak,
// independent signals add up to a strong one, but no amount of weak signals
// ever reaches certainty. That is the behaviour an analyst expects.
func Score(s *CardState, t txn.Transaction, risk RiskTable, th Thresholds) Result {
	if risk == nil {
		risk = NoRisk{}
	}
	keep := 1.0
	var reasons []txn.Reason
	for _, r := range rules {
		p, detail := r.eval(s, t, risk)
		if p <= 0 {
			continue
		}
		keep *= 1 - p
		reasons = append(reasons, txn.Reason{Rule: r.name, P: round3(p), Detail: detail})
	}
	sort.SliceStable(reasons, func(i, j int) bool { return reasons[i].P > reasons[j].P })
	res := Result{Score: round3(1 - keep), Reasons: reasons}
	switch {
	case res.Score >= th.Block:
		res.Severity = txn.Block
	case res.Score >= th.Review:
		res.Severity = txn.Review
	}
	return res
}

// Apply updates the profile after a decision. Every transaction counts
// towards velocity, but only clean ones (no alert) are learned as normal
// behaviour. That stops a fraudster from teaching the profile that midnight
// gift cards are fine, and stops a cloned card's swipe in Montreal from
// becoming the reference point that makes the real owner's next coffee in
// Waterloo look like impossible travel.
func Apply(s *CardState, t txn.Transaction, res Result) {
	newMerchant := !s.knows(t.MerchantID)
	s.Remember(t, newMerchant)
	if res.Severity == "" {
		s.Learn(t)
	}
}

// --- rules ---------------------------------------------------------------

const smallCents = 200 // a "probe" charge: under two dollars

// cardTesting: several sub-$2 online charges in minutes is how stolen card
// numbers are checked before they are sold or cashed out.
func cardTesting(s *CardState, t txn.Transaction, _ RiskTable) (float64, string) {
	if t.Channel != txn.CardNotPresent {
		return 0, ""
	}
	probes := 0
	for _, r := range s.recentWithin(t.EventTime, 45*time.Minute) {
		if r.Online && r.Cents < smallCents {
			probes++
		}
	}
	if t.AmountCents < smallCents {
		if probes+1 >= 3 {
			return 0.9, fmt.Sprintf("%d sub-$2 online charges in 45 min", probes+1)
		}
		return 0, ""
	}
	if probes >= 3 {
		return 0.97, fmt.Sprintf("$%.2f online right after %d probe charges", t.Dollars(), probes)
	}
	return 0, ""
}

// impossibleTravel: two card-present swipes further apart than a plane
// could cover in the time between them.
func impossibleTravel(s *CardState, t txn.Transaction, _ RiskTable) (float64, string) {
	if t.Channel != txn.CardPresent || s.LastCPTime.IsZero() {
		return 0, ""
	}
	km := geo.HaversineKm(s.LastCPLat, s.LastCPLon, t.Lat, t.Lon)
	if km < 150 {
		return 0, ""
	}
	hours := t.EventTime.Sub(s.LastCPTime).Hours()
	if hours < 0 {
		hours = 0
	}
	// Airport time makes short flights slow: allow 2 hours plus 800 km/h.
	needed := 2 + km/800
	if hours >= needed {
		return 0, ""
	}
	return 0.9, fmt.Sprintf("%.0f km from last swipe in %.1f h (needs %.1f h)", km, hours, needed)
}

// amountSpike: far above this card's usual ticket, measured in log space so
// a coffee drinker and a contractor are each compared to themselves.
func amountSpike(s *CardState, t txn.Transaction, _ RiskTable) (float64, string) {
	if s.N < 8 {
		return 0, ""
	}
	sd := math.Max(math.Sqrt(s.LogVar), 0.45)
	z := (math.Log(float64(t.AmountCents)) - s.LogMean) / sd
	if z < 2.5 {
		return 0, ""
	}
	p := math.Min(0.25+0.08*(z-2.5), 0.55)
	return p, fmt.Sprintf("$%.2f is %.1f sd above usual (~$%.0f)", t.Dollars(), z, math.Exp(s.LogMean)/100)
}

// velocity: lots of transactions in an hour, whatever their size.
func velocity(s *CardState, t txn.Transaction, _ RiskTable) (float64, string) {
	n := len(s.recentWithin(t.EventTime, recentWindow)) + 1
	if n < 4 {
		return 0, ""
	}
	return math.Min(0.3+0.07*float64(n-4), 0.7), fmt.Sprintf("%d transactions in 60 min", n)
}

// newMerchantBurst: a found card gets tapped at places the owner never goes.
func newMerchantBurst(s *CardState, t txn.Transaction, _ RiskTable) (float64, string) {
	if s.N < 10 || s.knows(t.MerchantID) {
		return 0, ""
	}
	fresh := 1
	for _, r := range s.recentWithin(t.EventTime, recentWindow) {
		if r.NewMerch {
			fresh++
		}
	}
	if fresh < 3 {
		return 0, ""
	}
	return math.Min(0.4+0.08*float64(fresh-3), 0.7), fmt.Sprintf("%d never-seen merchants in 60 min", fresh)
}

var risky = map[string]bool{"electronics": true, "gift_cards": true, "jewelry": true}

// oddHourRisky: resellable goods at an hour this card is never used.
func oddHourRisky(s *CardState, t txn.Transaction, _ RiskTable) (float64, string) {
	// An hour histogram needs a few weeks of history before "never at this
	// hour" means anything; with 15 data points most hours are empty.
	if s.N < 30 {
		return 0, ""
	}
	h := s.localHour(t)
	// Look at the hour either side too: someone who shops at 7 and 9 has not
	// done anything strange by shopping at 8.
	share := s.hourShare((h+23)%24) + s.hourShare(h) + s.hourShare((h+1)%24)
	if share > 0.015 {
		return 0, ""
	}
	if risky[t.Category] {
		return 0.6, fmt.Sprintf("%s at %02d:00 local, when this card is almost never used (%.1f%% of past use)", t.Category, h, share*100)
	}
	if s.Categories[t.Category] == 0 {
		return 0.2, fmt.Sprintf("first %s purchase, at %02d:00 local", t.Category, h)
	}
	return 0, ""
}

// farFromHome: card-present a long way from home with no flight on record.
// Real travellers usually buy a ticket first, which switches this rule off.
func farFromHome(s *CardState, t txn.Transaction, _ RiskTable) (float64, string) {
	if t.Channel != txn.CardPresent || s.HomeN < 5 {
		return 0, ""
	}
	km := geo.HaversineKm(s.HomeLat, s.HomeLon, t.Lat, t.Lon)
	if km < 400 {
		return 0, ""
	}
	if !s.LastFlight.IsZero() && t.EventTime.Sub(s.LastFlight) < 30*24*time.Hour {
		return 0, ""
	}
	return 0.4, fmt.Sprintf("card present %.0f km from home, no flight booked", km)
}

// skimmerExposure: the card was dipped at a merchant the investigator later
// flagged as compromised. On its own this is a nudge; with anything else
// unusual it tips the decision.
func skimmerExposure(s *CardState, t txn.Transaction, risk RiskTable) (float64, string) {
	for i := len(s.Visits) - 1; i >= 0; i-- {
		v := s.Visits[i]
		if _, ok := risk.FlaggedSince(v.Merchant); ok {
			return 0.35, fmt.Sprintf("card used at flagged merchant %s on %s", v.Merchant, v.T.Format("Jan 2"))
		}
	}
	return 0, ""
}

func round3(v float64) float64 { return math.Round(v*1000) / 1000 }
