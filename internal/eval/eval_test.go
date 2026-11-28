package eval

import (
	"testing"

	"github.com/battlettt/cardsharp/internal/score"
	"github.com/battlettt/cardsharp/internal/world"
)

// These are regression guards on the numbers published in docs/eval.md. A
// rule change that quietly costs precision or recall fails here first.
func TestPublishedQualityHolds(t *testing.T) {
	w := world.Generate(world.DefaultConfig())
	r := Run(w, Options{Thresholds: score.DefaultThresholds, Feedback: true})
	c := r.At(score.DefaultThresholds.Review)
	if c.Precision() < 0.85 || c.Recall() < 0.62 {
		t.Fatalf("precision %.3f recall %.3f fell below 0.85 / 0.62", c.Precision(), c.Recall())
	}
	b := r.Baseline(50000)
	if c.F1() < 3*b.F1() {
		t.Fatalf("F1 %.3f is not clearly better than the $500 baseline %.3f", c.F1(), b.F1())
	}
	for _, s := range r.ByScenario() {
		if s.Scenario == world.CardTesting && s.EpisodesCaught != s.Episodes {
			t.Errorf("card testing: caught %d of %d episodes", s.EpisodesCaught, s.Episodes)
		}
		if s.Scenario == world.LegitTrip && s.Alerted > 3 {
			t.Errorf("legitimate trips alerted %d times", s.Alerted)
		}
	}
}

func TestFeedbackLoopFindsSkimmersAndHelps(t *testing.T) {
	w := world.Generate(world.DefaultConfig())
	with := Run(w, Options{Thresholds: score.DefaultThresholds, Feedback: true})
	without := Run(w, Options{Thresholds: score.DefaultThresholds, Feedback: false})
	real := map[string]bool{}
	for _, c := range w.Compromised {
		real[c.MerchantID] = true
		if _, ok := with.FlagTimes[c.MerchantID]; !ok {
			t.Errorf("skimmer at %s never flagged", c.MerchantID)
		}
	}
	for m := range with.FlagTimes {
		if !real[m] {
			t.Errorf("innocent merchant %s flagged", m)
		}
	}
	if with.At(0.6).Recall() <= without.At(0.6).Recall()+0.05 {
		t.Fatalf("feedback recall %.3f vs %.3f: the loop is not earning its keep", with.At(0.6).Recall(), without.At(0.6).Recall())
	}
	if len(without.FlagTimes) != 0 {
		t.Fatal("flags without feedback")
	}
}

func TestConfusionMath(t *testing.T) {
	c := Confusion{TP: 8, FP: 2, FN: 8, TN: 100}
	if c.Precision() != 0.8 || c.Recall() != 0.5 {
		t.Fatalf("p=%v r=%v", c.Precision(), c.Recall())
	}
	if f := c.F1(); f < 0.615 || f > 0.616 {
		t.Fatalf("f1=%v", f)
	}
	if (Confusion{}).F1() != 0 || (Confusion{}).Precision() != 0 {
		t.Fatal("zero division")
	}
}
