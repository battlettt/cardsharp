// Package world builds a synthetic but behaviourally honest card economy:
// cardholders with habits, merchants in real cities, legitimate surprises
// (trips, big purchases) and four fraud patterns modelled on how card fraud
// actually happens. Every transaction carries a hidden ground-truth label, so
// the detector can be scored with real precision and recall numbers.
//
// The world is fully deterministic for a given seed. That is what makes the
// evaluation numbers in docs/eval.md reproducible.
package world

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"time"

	"github.com/battlettt/cardsharp/internal/geo"
	"github.com/battlettt/cardsharp/internal/txn"
)

// Category is a kind of merchant with a typical ticket size.
type Category struct {
	Name        string
	MedianCents float64
	Sigma       float64 // spread of log amount
	OnlineOnly  bool
	Online      bool // can be bought online at all
	Risky       bool // what fraudsters convert stolen cards into
}

// Categories with rough Canadian ticket sizes.
var Categories = []Category{
	{Name: "grocery", MedianCents: 6000, Sigma: 0.55},
	{Name: "gas", MedianCents: 5500, Sigma: 0.30},
	{Name: "restaurant", MedianCents: 3500, Sigma: 0.50},
	{Name: "coffee", MedianCents: 650, Sigma: 0.30},
	{Name: "pharmacy", MedianCents: 2500, Sigma: 0.60},
	{Name: "clothing", MedianCents: 7500, Sigma: 0.60, Online: true},
	{Name: "electronics", MedianCents: 18000, Sigma: 0.80, Online: true, Risky: true},
	{Name: "online_retail", MedianCents: 4500, Sigma: 0.70, Online: true, OnlineOnly: true},
	{Name: "streaming", MedianCents: 1599, Sigma: 0.10, Online: true, OnlineOnly: true},
	{Name: "airline", MedianCents: 42000, Sigma: 0.40, Online: true, OnlineOnly: true},
	{Name: "jewelry", MedianCents: 45000, Sigma: 0.70, Risky: true},
	{Name: "gift_cards", MedianCents: 10000, Sigma: 0.50, Online: true, OnlineOnly: true, Risky: true},
}

func categoryByName(name string) Category {
	for _, c := range Categories {
		if c.Name == name {
			return c
		}
	}
	panic("unknown category " + name)
}

// Merchant is a place a card can be charged.
type Merchant struct {
	ID       string
	Name     string
	Category string
	City     string
	Lat, Lon float64
	Online   bool
}

// Card is a cardholder's habits.
type Card struct {
	ID          string
	Home        geo.City
	Favorites   []int // merchant indexes the cardholder returns to
	CatWeights  []float64
	OnlineShare float64
	DailyRate   float64
	SpendScale  float64
	WakeHour    int
	SleepHour   int
}

// Scenario names used in labels and reports.
const (
	Legit         = "legit"
	CardTesting   = "card_testing"
	TakeOver      = "account_takeover"
	LostCard      = "lost_card"
	SkimmerClone  = "skimmer_clone"
	LegitTrip     = "legit_trip"    // legit, but looks odd: a real trip
	LegitBigSpend = "legit_big_buy" // legit, but looks odd: a new laptop
)

// Event is a transaction plus its hidden truth.
type Event struct {
	Txn      txn.Transaction
	Fraud    bool
	Scenario string
	Episode  int
}

// World is the generated economy.
type World struct {
	Cfg         Config
	Cards       []Card
	Merchants   []Merchant
	Events      []Event
	Chargebacks []txn.Chargeback
	// Compromised lists the merchants where a skimmer was installed, and when.
	Compromised []Compromise
}

// Compromise is a skimmer on a terminal for a window of days.
type Compromise struct {
	MerchantID string
	From, To   time.Time
}

// Config sizes the world.
type Config struct {
	Seed      uint64
	Cards     int
	Days      int
	Start     time.Time
	Testers   int // card-testing episodes
	TakeOvers int
	LostCards int
	Skimmers  int     // compromised terminals
	SkimRate  float64 // chance a visit during the window clones the card
}

// DefaultConfig is the world used for docs/eval.md.
func DefaultConfig() Config {
	return Config{
		Seed: 42, Cards: 2000, Days: 60,
		Start:   time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC),
		Testers: 30, TakeOvers: 30, LostCards: 20, Skimmers: 2, SkimRate: 0.35,
	}
}

type gen struct {
	cfg     Config
	r       *rand.Rand
	w       *World
	byCity  map[string][]int // card-present merchant indexes per city
	online  []int
	seq     int
	ep      int
	cbDelay map[int]time.Duration
}

// Generate builds the world for cfg.
func Generate(cfg Config) *World {
	g := &gen{
		cfg: cfg, r: rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15)),
		w: &World{Cfg: cfg}, byCity: map[string][]int{}, cbDelay: map[int]time.Duration{},
	}
	g.merchants()
	g.cards()
	trips := g.plannedTrips()
	for ci := range g.w.Cards {
		g.normalLife(ci, trips[ci])
	}
	g.skimmers() // needs normal visits to exist
	g.cardTesting()
	g.takeOvers()
	g.lostCards()
	g.finish()
	return g.w
}

// merchantsPerCity reflects that the cardholders live in Waterloo Region.
var merchantsPerCity = map[string]int{
	"Waterloo": 130, "Kitchener": 110, "Toronto": 80, "Hamilton": 30, "London": 30,
}

func (g *gen) merchants() {
	n := 0
	add := func(m Merchant) int {
		n++
		m.ID = fmt.Sprintf("m%04d", n)
		g.w.Merchants = append(g.w.Merchants, m)
		return len(g.w.Merchants) - 1
	}
	cpCats := []string{"grocery", "gas", "restaurant", "coffee", "pharmacy", "clothing", "electronics", "jewelry"}
	cpWeights := []float64{0.18, 0.10, 0.25, 0.17, 0.08, 0.10, 0.07, 0.05}
	for _, c := range geo.Cities {
		count, ok := merchantsPerCity[c.Name]
		if !ok {
			count = 16
		}
		for i := 0; i < count; i++ {
			cat := cpCats[pick(g.r, cpWeights)]
			// Shops spread over roughly a 6 km radius around the centre.
			lat := c.Lat + g.r.NormFloat64()*0.03
			lon := c.Lon + g.r.NormFloat64()*0.04
			idx := add(Merchant{Name: fmt.Sprintf("%s %s %d", c.Name, cat, i+1), Category: cat, City: c.Name, Lat: lat, Lon: lon})
			g.byCity[c.Name] = append(g.byCity[c.Name], idx)
		}
	}
	onCats := []string{"online_retail", "streaming", "airline", "gift_cards", "electronics", "clothing"}
	onCounts := []int{14, 5, 6, 5, 6, 6}
	for i, cat := range onCats {
		for j := 0; j < onCounts[i]; j++ {
			hq := geo.Cities[g.r.IntN(len(geo.Cities))]
			idx := add(Merchant{Name: fmt.Sprintf("%s web %d", cat, j+1), Category: cat, City: hq.Name, Lat: hq.Lat, Lon: hq.Lon, Online: true})
			g.online = append(g.online, idx)
		}
	}
}

func (g *gen) cards() {
	homes := []string{"Waterloo", "Kitchener", "Toronto", "Hamilton", "London"}
	homeW := []float64{0.42, 0.38, 0.10, 0.05, 0.05}
	for i := 0; i < g.cfg.Cards; i++ {
		home := cityByName(homes[pick(g.r, homeW)])
		c := Card{
			ID: fmt.Sprintf("card-%04d", i+1), Home: home,
			OnlineShare: 0.08 + g.r.Float64()*0.22,
			DailyRate:   0.7 + g.r.Float64()*1.6,
			SpendScale:  math.Exp(g.r.NormFloat64() * 0.3),
			WakeHour:    6 + g.r.IntN(4),
			SleepHour:   21 + g.r.IntN(3),
		}
		c.CatWeights = make([]float64, len(Categories))
		for k, cat := range Categories {
			if cat.OnlineOnly || cat.Name == "jewelry" {
				continue
			}
			c.CatWeights[k] = 0.2 + g.r.Float64()
		}
		// Everyone has favourite places: two of each everyday category.
		local := g.byCity[home.Name]
		for _, want := range []string{"grocery", "gas", "coffee", "restaurant", "pharmacy"} {
			var options []int
			for _, mi := range local {
				if g.w.Merchants[mi].Category == want {
					options = append(options, mi)
				}
			}
			for k := 0; k < 2 && len(options) > 0; k++ {
				c.Favorites = append(c.Favorites, options[g.r.IntN(len(options))])
			}
		}
		g.w.Cards = append(g.w.Cards, c)
	}
}

type trip struct {
	dest       geo.City
	start, end int // day indexes, inclusive start, exclusive end
}

// plannedTrips sends about 5% of cardholders somewhere far away, with a
// flight bought ahead of time. These are the false-positive traps.
func (g *gen) plannedTrips() map[int]*trip {
	out := map[int]*trip{}
	far := []string{"Vancouver", "Calgary", "Halifax", "Montreal", "New York", "Miami", "Chicago", "Los Angeles", "Winnipeg"}
	for ci := range g.w.Cards {
		if g.r.Float64() > 0.05 {
			continue
		}
		start := 10 + g.r.IntN(g.cfg.Days-20)
		out[ci] = &trip{dest: cityByName(far[g.r.IntN(len(far))]), start: start, end: start + 3 + g.r.IntN(4)}
	}
	return out
}

func (g *gen) normalLife(ci int, tr *trip) {
	c := &g.w.Cards[ci]
	if tr != nil {
		// Book the flight 1 to 3 weeks out.
		bookDay := tr.start - 7 - g.r.IntN(14)
		if bookDay < 0 {
			bookDay = 0
		}
		g.emit(ci, g.onlineMerchant("airline"), g.amount("airline", c.SpendScale), g.at(bookDay, 20, c.Home.Lon), txn.CardNotPresent, false, LegitTrip, 0)
	}
	for day := 0; day < g.cfg.Days; day++ {
		away := tr != nil && day >= tr.start && day < tr.end
		n := poisson(g.r, c.DailyRate)
		for k := 0; k < n; k++ {
			hour := c.WakeHour + g.r.IntN(c.SleepHour-c.WakeHour)
			if away {
				// On the first day, land at least a flight's length after leaving home.
				if day == tr.start && hour < 15 {
					hour = 15 + g.r.IntN(6)
				}
				local := g.byCity[tr.dest.Name]
				mi := local[g.r.IntN(len(local))]
				m := g.w.Merchants[mi]
				g.emit(ci, mi, g.amount(m.Category, c.SpendScale), g.at(day, hour, tr.dest.Lon), txn.CardPresent, false, LegitTrip, 0)
				continue
			}
			// Coming home: the flight back lands in the afternoon.
			if tr != nil && day == tr.end && hour < 16 {
				hour = 16 + g.r.IntN(5)
			}
			if g.r.Float64() < c.OnlineShare {
				cat := []string{"online_retail", "online_retail", "streaming", "clothing", "electronics"}[g.r.IntN(5)]
				g.emit(ci, g.onlineMerchant(cat), g.amount(cat, c.SpendScale), g.at(day, hour, c.Home.Lon), txn.CardNotPresent, false, Legit, 0)
				continue
			}
			mi := g.localMerchant(c)
			m := g.w.Merchants[mi]
			g.emit(ci, mi, g.amount(m.Category, c.SpendScale), g.at(day, hour, c.Home.Lon), txn.CardPresent, false, Legit, 0)
		}
		// Now and then, a legitimate big purchase: the new laptop problem.
		if !away && g.r.Float64() < 0.004 {
			mi := g.pickLocal(c.Home.Name, "electronics")
			amt := int64(80000 + g.r.IntN(170000))
			g.emit(ci, mi, amt, g.at(day, 11+g.r.IntN(8), c.Home.Lon), txn.CardPresent, false, LegitBigSpend, 0)
		}
	}
}

func (g *gen) localMerchant(c *Card) int {
	if len(c.Favorites) > 0 && g.r.Float64() < 0.7 {
		return c.Favorites[g.r.IntN(len(c.Favorites))]
	}
	cat := Categories[pick(g.r, c.CatWeights)]
	return g.pickLocal(c.Home.Name, cat.Name)
}

func (g *gen) pickLocal(city, cat string) int {
	var options []int
	for _, mi := range g.byCity[city] {
		if g.w.Merchants[mi].Category == cat {
			options = append(options, mi)
		}
	}
	if len(options) == 0 {
		options = g.byCity[city]
	}
	return options[g.r.IntN(len(options))]
}

func (g *gen) onlineMerchant(cat string) int {
	var options []int
	for _, mi := range g.online {
		if g.w.Merchants[mi].Category == cat {
			options = append(options, mi)
		}
	}
	return options[g.r.IntN(len(options))]
}

// skimmers installs card skimmers on gas station terminals for two weeks.
// Some cards dipped there get cloned and spent in another city days later.
func (g *gen) skimmers() {
	var gas []int
	for _, mi := range append(append([]int{}, g.byCity["Waterloo"]...), g.byCity["Kitchener"]...) {
		if g.w.Merchants[mi].Category == "gas" {
			gas = append(gas, mi)
		}
	}
	// Busiest stations first: skimmers go where the traffic is.
	visits := map[int]int{}
	for _, e := range g.w.Events {
		visits[g.merchantIndex(e.Txn.MerchantID)]++
	}
	sort.SliceStable(gas, func(a, b int) bool { return visits[gas[a]] > visits[gas[b]] })
	far := []string{"Montreal", "Calgary", "Vancouver", "New York", "Chicago", "Miami", "Edmonton"}
	cloned := map[string]bool{}
	for s := 0; s < g.cfg.Skimmers && s < len(gas); s++ {
		mi := gas[s*2] // spread out: not just the top two
		from := g.cfg.Start.AddDate(0, 0, 8+s*6)
		to := from.AddDate(0, 0, 14)
		g.w.Compromised = append(g.w.Compromised, Compromise{MerchantID: g.w.Merchants[mi].ID, From: from, To: to})
		for _, e := range append([]Event{}, g.w.Events...) {
			if e.Txn.MerchantID != g.w.Merchants[mi].ID || e.Txn.EventTime.Before(from) || e.Txn.EventTime.After(to) || e.Fraud {
				continue
			}
			if cloned[e.Txn.CardID] || g.r.Float64() > g.cfg.SkimRate {
				continue
			}
			cloned[e.Txn.CardID] = true
			ci := g.cardIndex(e.Txn.CardID)
			when := e.Txn.EventTime.AddDate(0, 0, 5+g.r.IntN(12))
			if when.After(g.cfg.Start.AddDate(0, 0, g.cfg.Days-1)) {
				continue
			}
			city := cityByName(far[g.r.IntN(len(far))])
			g.ep++
			ep := g.ep
			g.cbDelay[ep] = time.Duration(3+g.r.IntN(10)) * 24 * time.Hour
			t := time.Date(when.Year(), when.Month(), when.Day(), 0, 0, 0, 0, time.UTC).Add(time.Duration(14-int(math.Round(city.Lon/15))) * time.Hour)
			for k, n := 0, 2+g.r.IntN(4); k < n; k++ {
				cat := []string{"electronics", "jewelry", "clothing", "grocery"}[g.r.IntN(4)]
				mi := g.pickLocal(city.Name, cat)
				amt := int64(15000 + g.r.IntN(75000))
				g.emit(ci, mi, amt, t, txn.CardPresent, true, SkimmerClone, ep)
				t = t.Add(time.Duration(20+g.r.IntN(70)) * time.Minute)
			}
		}
	}
}

// cardTesting: a stolen card number is checked with tiny online charges,
// then cashed out on something resellable.
func (g *gen) cardTesting() {
	for i := 0; i < g.cfg.Testers; i++ {
		ci, t, ep := g.victim()
		for k, n := 0, 5+g.r.IntN(8); k < n; k++ {
			cat := []string{"online_retail", "streaming", "gift_cards"}[g.r.IntN(3)]
			g.emit(ci, g.onlineMerchant(cat), int64(50+g.r.IntN(150)), t, txn.CardNotPresent, true, CardTesting, ep)
			t = t.Add(time.Duration(10+g.r.IntN(50)) * time.Second)
		}
		t = t.Add(time.Duration(5+g.r.IntN(25)) * time.Minute)
		for k, n := 0, 1+g.r.IntN(2); k < n; k++ {
			cat := []string{"electronics", "gift_cards"}[g.r.IntN(2)]
			g.emit(ci, g.onlineMerchant(cat), int64(30000+g.r.IntN(120000)), t, txn.CardNotPresent, true, CardTesting, ep)
			t = t.Add(time.Duration(2+g.r.IntN(8)) * time.Minute)
		}
	}
}

// takeOvers: someone logs into the cardholder's accounts and shops at night.
func (g *gen) takeOvers() {
	for i := 0; i < g.cfg.TakeOvers; i++ {
		ci, t, ep := g.victim()
		c := g.w.Cards[ci]
		day := int(t.Sub(g.cfg.Start).Hours() / 24)
		t = g.at(day, 1+g.r.IntN(4), c.Home.Lon)
		for k, n := 0, 3+g.r.IntN(4); k < n; k++ {
			cat := []string{"electronics", "gift_cards", "online_retail"}[g.r.IntN(3)]
			g.emit(ci, g.onlineMerchant(cat), int64(25000+g.r.IntN(95000)), t, txn.CardNotPresent, true, TakeOver, ep)
			t = t.Add(time.Duration(5+g.r.IntN(20)) * time.Minute)
		}
	}
}

// lostCards: a dropped card gets tapped around town until it hits a limit.
func (g *gen) lostCards() {
	for i := 0; i < g.cfg.LostCards; i++ {
		ci, t, ep := g.victim()
		c := g.w.Cards[ci]
		day := int(t.Sub(g.cfg.Start).Hours() / 24)
		t = g.at(day, 12+g.r.IntN(7), c.Home.Lon)
		for k, n := 0, 6+g.r.IntN(5); k < n; k++ {
			cat := []string{"clothing", "electronics", "gas", "grocery", "pharmacy", "restaurant"}[g.r.IntN(6)]
			mi := g.pickLocal(c.Home.Name, cat)
			g.emit(ci, mi, int64(6000+g.r.IntN(29000)), t, txn.CardPresent, true, LostCard, ep)
			t = t.Add(time.Duration(4+g.r.IntN(9)) * time.Minute)
		}
	}
}

// victim picks a card with a few weeks of history and a time for the attack.
func (g *gen) victim() (int, time.Time, int) {
	ci := g.r.IntN(len(g.w.Cards))
	day := 14 + g.r.IntN(g.cfg.Days-16)
	g.ep++
	g.cbDelay[g.ep] = time.Duration(2+g.r.IntN(10)) * 24 * time.Hour
	return ci, g.at(day, g.r.IntN(24), g.w.Cards[ci].Home.Lon), g.ep
}

// at converts a local hour on a sim day to UTC.
func (g *gen) at(day, localHour int, lon float64) time.Time {
	utc := localHour - int(math.Round(lon/15))
	return g.cfg.Start.AddDate(0, 0, day).Add(time.Duration(utc)*time.Hour + time.Duration(g.r.IntN(3600))*time.Second)
}

func (g *gen) amount(cat string, scale float64) int64 {
	c := categoryByName(cat)
	v := c.MedianCents * scale * math.Exp(g.r.NormFloat64()*c.Sigma)
	if cat == "streaming" {
		v = c.MedianCents
	}
	return int64(math.Max(100, math.Round(v)))
}

func (g *gen) emit(ci, mi int, cents int64, at time.Time, ch txn.Channel, fraud bool, scenario string, ep int) {
	m := g.w.Merchants[mi]
	lat, lon := m.Lat, m.Lon
	g.seq++
	g.w.Events = append(g.w.Events, Event{
		Txn: txn.Transaction{
			V: txn.CurrentVersion, ID: fmt.Sprintf("tmp-%d", g.seq), CardID: g.w.Cards[ci].ID,
			MerchantID: m.ID, Category: m.Category, AmountCents: cents, Currency: "CAD",
			Lat: round6(lat), Lon: round6(lon), Channel: ch, EventTime: at.UTC(),
		},
		Fraud: fraud, Scenario: scenario, Episode: ep,
	})
}

// finish sorts by event time, assigns stable ids and schedules chargebacks.
func (g *gen) finish() {
	sort.SliceStable(g.w.Events, func(i, j int) bool { return g.w.Events[i].Txn.EventTime.Before(g.w.Events[j].Txn.EventTime) })
	for i := range g.w.Events {
		g.w.Events[i].Txn.ID = fmt.Sprintf("t%07d", i+1)
	}
	for _, e := range g.w.Events {
		if !e.Fraud {
			continue
		}
		g.w.Chargebacks = append(g.w.Chargebacks, txn.Chargeback{
			TxnID: e.Txn.ID, CardID: e.Txn.CardID, MerchantID: e.Txn.MerchantID, Scenario: e.Scenario,
			TxnTime: e.Txn.EventTime, ReportedAt: e.Txn.EventTime.Add(g.cbDelay[e.Episode]),
		})
	}
	sort.SliceStable(g.w.Chargebacks, func(i, j int) bool { return g.w.Chargebacks[i].ReportedAt.Before(g.w.Chargebacks[j].ReportedAt) })
}

func (g *gen) merchantIndex(id string) int {
	var n int
	fmt.Sscanf(id, "m%04d", &n)
	return n - 1
}

func (g *gen) cardIndex(id string) int {
	var n int
	fmt.Sscanf(id, "card-%04d", &n)
	return n - 1
}

// Item is one step of the merged timeline: a transaction or a chargeback.
type Item struct {
	At         time.Time
	Event      *Event
	Chargeback *txn.Chargeback
}

// Timeline merges transactions and chargebacks into one event-time order,
// which is how both the evaluator and the simulator replay the world.
func (w *World) Timeline() []Item {
	out := make([]Item, 0, len(w.Events)+len(w.Chargebacks))
	for i := range w.Events {
		out = append(out, Item{At: w.Events[i].Txn.EventTime, Event: &w.Events[i]})
	}
	for i := range w.Chargebacks {
		out = append(out, Item{At: w.Chargebacks[i].ReportedAt, Chargeback: &w.Chargebacks[i]})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out
}

func cityByName(name string) geo.City {
	for _, c := range geo.Cities {
		if c.Name == name {
			return c
		}
	}
	panic("unknown city " + name)
}

func pick(r *rand.Rand, w []float64) int {
	total := 0.0
	for _, v := range w {
		total += v
	}
	x := r.Float64() * total
	for i, v := range w {
		if x < v {
			return i
		}
		x -= v
	}
	return len(w) - 1
}

func poisson(r *rand.Rand, lambda float64) int {
	l, k, p := math.Exp(-lambda), 0, 1.0
	for {
		p *= r.Float64()
		if p <= l {
			return k
		}
		k++
	}
}

func round6(v float64) float64 { return math.Round(v*1e6) / 1e6 }
