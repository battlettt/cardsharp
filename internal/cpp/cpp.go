// Package cpp finds compromised merchants with common-point-of-purchase
// analysis, the technique card issuers use to locate skimmers.
//
// The idea: when cards start coming back as fraud, look at where those cards
// were physically used before the fraud began. A grocery store that half the
// city visits will show up in everyone's history, so raw counts mean nothing.
// What matters is whether a merchant's visitors go bad far more often than
// cardholders in general. A skimmed gas station stands out because a large
// share of the cards that dipped there were later cloned.
package cpp

import (
	"math"
	"sort"
	"time"

	"github.com/battlettt/cardsharp/internal/txn"
)

// Config tunes the analysis.
type Config struct {
	Lookback      time.Duration // how far before the first fraud to look
	MinFraudCards int           // never flag on fewer confirmed cards than this
	MinLift       float64       // Wilson lower bound must beat base rate by this factor
}

// DefaultConfig matches docs/eval.md.
func DefaultConfig() Config {
	return Config{Lookback: 30 * 24 * time.Hour, MinFraudCards: 8, MinLift: 2}
}

type visit struct {
	merchant string
	t        time.Time
}

// Analyzer accumulates card-present visits and confirmed fraud.
type Analyzer struct {
	cfg      Config
	visits   map[string][]visit   // card -> card-present visits, oldest first
	firstBad map[string]time.Time // card -> earliest confirmed fraud
	cards    map[string]bool      // every card seen
	flagged  map[string]time.Time
}

// New returns an empty analyzer.
func New(cfg Config) *Analyzer {
	return &Analyzer{cfg: cfg, visits: map[string][]visit{}, firstBad: map[string]time.Time{}, cards: map[string]bool{}, flagged: map[string]time.Time{}}
}

// ObserveTxn records a card-present visit.
func (a *Analyzer) ObserveTxn(t txn.Transaction) {
	a.cards[t.CardID] = true
	if t.Channel != txn.CardPresent {
		return
	}
	v := a.visits[t.CardID]
	v = append(v, visit{t.MerchantID, t.EventTime})
	// Keep roughly 90 days per card; older visits cannot matter.
	cut := t.EventTime.Add(-90 * 24 * time.Hour)
	i := 0
	for i < len(v) && v[i].t.Before(cut) {
		i++
	}
	a.visits[t.CardID] = v[i:]
}

// ObserveChargeback marks a card as confirmed fraud from the disputed
// transaction's time onward.
func (a *Analyzer) ObserveChargeback(cb txn.Chargeback) {
	if prev, ok := a.firstBad[cb.CardID]; !ok || cb.TxnTime.Before(prev) {
		a.firstBad[cb.CardID] = cb.TxnTime
	}
}

// Evaluate scores every merchant that a confirmed-fraud card visited and
// returns verdicts sorted by lift, highest first.
//
// It works the way a human investigator does, by explaining away. Skimmed
// cards share more than the skimmer: they share a neighbourhood, so the
// coffee shop next to a skimmed gas station also shows an elevated fraud
// rate. So the analysis flags the single most suspicious merchant, removes
// the fraud cards that merchant explains, and recomputes everything else
// on what is left. The coffee shop's excess disappears once the gas station
// has claimed its victims; a second, independent skimmer does not.
func (a *Analyzer) Evaluate(now time.Time) []txn.MerchantRisk {
	if len(a.cards) == 0 || len(a.firstBad) == 0 {
		return nil
	}
	// For each confirmed card, the merchants it visited in the window before
	// the fraud started: the places it could have been compromised.
	exposure := map[string]map[string]bool{}
	for card, bad := range a.firstBad {
		set := map[string]bool{}
		for _, v := range a.visits[card] {
			if !v.t.Before(bad) || v.t.Before(bad.Add(-a.cfg.Lookback)) {
				continue
			}
			set[v.merchant] = true
		}
		exposure[card] = set
	}
	// Distinct visitors per merchant, and which cards visited it.
	visitors := map[string]map[string]bool{}
	for card, vs := range a.visits {
		for _, v := range vs {
			if visitors[v.merchant] == nil {
				visitors[v.merchant] = map[string]bool{}
			}
			visitors[v.merchant][card] = true
		}
	}

	explained := map[string]bool{} // fraud cards already attributed to a flagged merchant
	verdict := map[string]txn.MerchantRisk{}
	still := map[string]time.Time{}
	for round := 0; round < 50; round++ {
		fraudCards := map[string]int{}
		for card, set := range exposure {
			if explained[card] {
				continue
			}
			for m := range set {
				if _, done := still[m]; !done {
					fraudCards[m]++
				}
			}
		}
		remainingFraud := len(exposure) - len(explained)
		remainingCards := len(a.cards) - len(explained)
		var best *txn.MerchantRisk
		for m, fc := range fraudCards {
			tc := 0
			for card := range visitors[m] {
				if !explained[card] {
					tc++
				}
			}
			if tc == 0 {
				continue
			}
			low := WilsonLower(fc, tc, 1.96)
			// Compare against everyone who did NOT shop here. Including the
			// merchant's own victims in the baseline would let a big skimming
			// operation hide itself by inflating the average.
			// Add-one smoothing keeps this finite when nobody shops elsewhere
			// (a merchant everyone visits is compared with almost nothing,
			// so it must not win by dividing by zero).
			base := float64(remainingFraud-fc+1) / float64(remainingCards-tc+2)
			r := txn.MerchantRisk{
				MerchantID: m, FraudCards: fc, TotalCards: tc, Rate: round4(float64(fc) / float64(tc)),
				WilsonLow: round4(low), BaseRate: round4(base), Lift: round4(low / base), UpdatedAt: now,
				Flagged: fc >= a.cfg.MinFraudCards && low/base >= a.cfg.MinLift,
			}
			verdict[m] = r // later rounds overwrite with the explained-away picture
			if r.Flagged && (best == nil || r.Lift > best.Lift || (r.Lift == best.Lift && r.MerchantID < best.MerchantID)) {
				rr := r
				best = &rr
			}
		}
		if best == nil {
			break
		}
		verdict[best.MerchantID] = *best
		if since, ok := a.flagged[best.MerchantID]; ok {
			still[best.MerchantID] = since
		} else {
			still[best.MerchantID] = now
		}
		for card, set := range exposure {
			if set[best.MerchantID] {
				explained[card] = true
			}
		}
	}
	// Verdicts are recomputed from scratch each run, so a merchant whose
	// evidence fades (more clean visitors, a dispute withdrawn) is unflagged.
	a.flagged = still
	out := make([]txn.MerchantRisk, 0, len(verdict))
	for m, r := range verdict {
		_, r.Flagged = still[m]
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Flagged != out[j].Flagged {
			return out[i].Flagged
		}
		if out[i].Lift != out[j].Lift {
			return out[i].Lift > out[j].Lift
		}
		return out[i].MerchantID < out[j].MerchantID
	})
	return out
}

// FlaggedSince implements score.RiskTable for offline use.
func (a *Analyzer) FlaggedSince(merchant string) (time.Time, bool) {
	t, ok := a.flagged[merchant]
	return t, ok
}

// WilsonLower is the lower bound of the Wilson score interval for k
// successes in n trials. Using the lower bound instead of the raw rate is
// what stops "2 of 2 visitors were fraud" (a 100% rate on almost no
// evidence) from outranking "40 of 80".
func WilsonLower(k, n int, z float64) float64 {
	if n == 0 {
		return 0
	}
	p := float64(k) / float64(n)
	nf := float64(n)
	den := 1 + z*z/nf
	centre := p + z*z/(2*nf)
	margin := z * math.Sqrt(p*(1-p)/nf+z*z/(4*nf*nf))
	return math.Max(0, (centre-margin)/den)
}

func round4(v float64) float64 { return math.Round(v*10000) / 10000 }
