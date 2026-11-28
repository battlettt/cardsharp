// Package eval replays a generated world through the exact scoring and
// investigation code the streaming services run, in event-time order, and
// measures how well it does against the hidden ground truth.
package eval

import (
	"sort"
	"time"

	"github.com/battlettt/cardsharp/internal/cpp"
	"github.com/battlettt/cardsharp/internal/score"
	"github.com/battlettt/cardsharp/internal/txn"
	"github.com/battlettt/cardsharp/internal/world"
)

// Options controls one replay.
type Options struct {
	Thresholds score.Thresholds
	Feedback   bool // feed chargebacks to the investigator and its flags back to the scorer
}

// Decision is what happened to one transaction.
type Decision struct {
	Event    *world.Event
	Score    float64
	Severity txn.Severity
	Rules    []string
}

// Report is the outcome of a replay.
type Report struct {
	Decisions []Decision
	Flagged   []txn.MerchantRisk // flagged merchants at the end
	FlagTimes map[string]time.Time
	Txns      int
	Frauds    int
}

// Run replays w.
func Run(w *world.World, o Options) Report {
	an := cpp.New(cpp.DefaultConfig())
	var risk score.RiskTable = score.NoRisk{}
	if o.Feedback {
		risk = an
	}
	states := map[string]*score.CardState{}
	rep := Report{FlagTimes: map[string]time.Time{}}
	dirty := false
	var day time.Time
	for _, it := range w.Timeline() {
		// The investigator runs once per simulated day, like a nightly batch.
		if d := it.At.Truncate(24 * time.Hour); d.After(day) {
			if dirty && o.Feedback {
				for _, r := range an.Evaluate(d) {
					if r.Flagged {
						if _, ok := rep.FlagTimes[r.MerchantID]; !ok {
							rep.FlagTimes[r.MerchantID] = d
						}
					}
				}
				dirty = false
			}
			day = d
		}
		if it.Chargeback != nil {
			an.ObserveChargeback(*it.Chargeback)
			dirty = true
			continue
		}
		e := it.Event
		st := states[e.Txn.CardID]
		if st == nil {
			st = score.NewCardState()
			states[e.Txn.CardID] = st
		}
		res := score.Score(st, e.Txn, risk, o.Thresholds)
		score.Apply(st, e.Txn, res)
		an.ObserveTxn(e.Txn)
		d := Decision{Event: e, Score: res.Score, Severity: res.Severity}
		for _, r := range res.Reasons {
			d.Rules = append(d.Rules, r.Rule)
		}
		rep.Decisions = append(rep.Decisions, d)
		rep.Txns++
		if e.Fraud {
			rep.Frauds++
		}
	}
	for _, r := range an.Evaluate(day) {
		if r.Flagged {
			rep.Flagged = append(rep.Flagged, r)
		}
	}
	return rep
}

// Confusion counts outcomes at a score threshold.
type Confusion struct {
	TP, FP, FN, TN int
}

// Precision of alerts.
func (c Confusion) Precision() float64 { return ratio(c.TP, c.TP+c.FP) }

// Recall of fraud transactions.
func (c Confusion) Recall() float64 { return ratio(c.TP, c.TP+c.FN) }

// F1 balances the two.
func (c Confusion) F1() float64 {
	p, r := c.Precision(), c.Recall()
	if p+r == 0 {
		return 0
	}
	return 2 * p * r / (p + r)
}

// At computes the confusion matrix for alerts at or above threshold.
func (r Report) At(threshold float64) Confusion {
	var c Confusion
	for _, d := range r.Decisions {
		alert := d.Score >= threshold
		switch {
		case alert && d.Event.Fraud:
			c.TP++
		case alert:
			c.FP++
		case d.Event.Fraud:
			c.FN++
		default:
			c.TN++
		}
	}
	return c
}

// Baseline is the rule a lot of shops start with: flag anything over $500.
func (r Report) Baseline(cents int64) Confusion {
	var c Confusion
	for _, d := range r.Decisions {
		alert := d.Event.Txn.AmountCents >= cents
		switch {
		case alert && d.Event.Fraud:
			c.TP++
		case alert:
			c.FP++
		case d.Event.Fraud:
			c.FN++
		default:
			c.TN++
		}
	}
	return c
}

// ScenarioStats summarises one scenario.
type ScenarioStats struct {
	Scenario       string
	Txns           int
	Alerted        int // at review or above
	Blocked        int
	Episodes       int
	EpisodesCaught int // at least one alert in the episode
	CentsTotal     int64
	CentsBlocked   int64   // fraud money stopped by a block decision
	FirstAlertAt   float64 // mean 1-based position of the first alert in caught episodes
}

// ByScenario groups decisions by ground-truth scenario.
func (r Report) ByScenario() []ScenarioStats {
	m := map[string]*ScenarioStats{}
	type epKey struct {
		s  string
		ep int
	}
	pos := map[epKey]int{}
	first := map[epKey]int{}
	for _, d := range r.Decisions {
		e := d.Event
		s := m[e.Scenario]
		if s == nil {
			s = &ScenarioStats{Scenario: e.Scenario}
			m[e.Scenario] = s
		}
		s.Txns++
		s.CentsTotal += e.Txn.AmountCents
		if d.Severity != "" {
			s.Alerted++
		}
		if d.Severity == txn.Block {
			s.Blocked++
			s.CentsBlocked += e.Txn.AmountCents
		}
		if e.Fraud {
			k := epKey{e.Scenario, e.Episode}
			pos[k]++
			if d.Severity != "" {
				if _, ok := first[k]; !ok {
					first[k] = pos[k]
				}
			}
		}
	}
	sum := map[string]int{}
	for k := range pos {
		m[k.s].Episodes++
		if f, ok := first[k]; ok {
			m[k.s].EpisodesCaught++
			sum[k.s] += f
		}
	}
	out := make([]ScenarioStats, 0, len(m))
	for _, s := range m {
		if s.EpisodesCaught > 0 {
			s.FirstAlertAt = float64(sum[s.Scenario]) / float64(s.EpisodesCaught)
		}
		out = append(out, *s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Scenario < out[j].Scenario })
	return out
}

// CompromisedCardFPs counts false positives on cards that had a fraud
// transaction in the 72 hours before. The transaction is the real owner's,
// but the alert is right that the card is in someone else's hands too.
func (r Report) CompromisedCardFPs() int {
	lastFraud := map[string]time.Time{}
	n := 0
	for _, d := range r.Decisions {
		e := d.Event
		if e.Fraud {
			lastFraud[e.Txn.CardID] = e.Txn.EventTime
			continue
		}
		if d.Severity == "" {
			continue
		}
		if t, ok := lastFraud[e.Txn.CardID]; ok && e.Txn.EventTime.Sub(t) < 72*time.Hour {
			n++
		}
	}
	return n
}

// RuleHits counts, per rule, how many true and false alerts it fired in.
func (r Report) RuleHits() map[string][2]int {
	out := map[string][2]int{}
	for _, d := range r.Decisions {
		if d.Severity == "" {
			continue
		}
		for _, rule := range d.Rules {
			v := out[rule]
			if d.Event.Fraud {
				v[0]++
			} else {
				v[1]++
			}
			out[rule] = v
		}
	}
	return out
}

func ratio(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}
