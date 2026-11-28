// Package console is the analyst's window into cardsharp: a materialized
// view of alerts, chargebacks and merchant verdicts, served over gRPC and as
// a live web page.
package console

import (
	"sync"

	"github.com/battlettt/cardsharp/internal/obs"
	"github.com/battlettt/cardsharp/internal/txn"
)

const (
	recentCap  = 500
	perCardCap = 50
)

// Stats are the live quality numbers.
type Stats struct {
	Alerts, Blocks, Reviews int64
	Chargebacks             int64
	AlertsConfirmed         int64 // alerts whose transaction was later charged back
	ChargebacksAlerted      int64 // chargebacks whose transaction had been alerted
	Duplicates              int64
	Precision, Recall       float64
	FlaggedMerchants        int64
}

// View is rebuilt from the topics on every start. It is the console's only
// state, so the console is stateless as far as Kubernetes is concerned.
type View struct {
	mu      sync.RWMutex
	recent  []txn.Alert // ring, oldest first
	byCard  map[string][]txn.Alert
	alerted map[string]txn.Severity // txn id -> severity
	charged map[string]bool         // txn id -> charged back
	stats   Stats
	risk    map[string]txn.MerchantRisk
	subs    map[chan txn.Alert]string // subscriber -> card filter ("" = all)
}

// NewView returns an empty view.
func NewView() *View {
	return &View{byCard: map[string][]txn.Alert{}, alerted: map[string]txn.Severity{}, charged: map[string]bool{}, risk: map[string]txn.MerchantRisk{}, subs: map[chan txn.Alert]string{}}
}

// AddAlert folds in one committed alert.
func (v *View) AddAlert(a txn.Alert) {
	v.mu.Lock()
	if _, dup := v.alerted[a.TxnID]; dup {
		// With read_committed consumers and transactional producers this
		// should never happen. It is counted so the chaos test can prove it.
		v.stats.Duplicates++
		obs.DuplicateAlerts.Inc()
		v.mu.Unlock()
		return
	}
	v.alerted[a.TxnID] = a.Severity
	v.stats.Alerts++
	if a.Severity == txn.Block {
		v.stats.Blocks++
	} else {
		v.stats.Reviews++
	}
	if v.charged[a.TxnID] {
		v.stats.AlertsConfirmed++
		v.stats.ChargebacksAlerted++
	}
	v.recent = append(v.recent, a)
	if len(v.recent) > recentCap {
		v.recent = v.recent[len(v.recent)-recentCap:]
	}
	c := append(v.byCard[a.CardID], a)
	if len(c) > perCardCap {
		c = c[len(c)-perCardCap:]
	}
	v.byCard[a.CardID] = c
	v.recompute()
	subs := make(map[chan txn.Alert]string, len(v.subs))
	for ch, f := range v.subs {
		subs[ch] = f
	}
	v.mu.Unlock()
	for ch, filter := range subs {
		if filter != "" && filter != a.CardID {
			continue
		}
		select {
		case ch <- a:
		default: // a slow watcher misses alerts rather than stalling the view
		}
	}
}

// AddChargeback folds in ground truth.
func (v *View) AddChargeback(cb txn.Chargeback) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.charged[cb.TxnID] {
		return
	}
	v.charged[cb.TxnID] = true
	v.stats.Chargebacks++
	if _, ok := v.alerted[cb.TxnID]; ok {
		v.stats.AlertsConfirmed++
		v.stats.ChargebacksAlerted++
	}
	v.recompute()
}

// PutRisk folds in a merchant verdict.
func (v *View) PutRisk(r txn.MerchantRisk) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.risk[r.MerchantID] = r
	n := int64(0)
	for _, m := range v.risk {
		if m.Flagged {
			n++
		}
	}
	v.stats.FlaggedMerchants = n
}

// recompute updates the ratios. Precision here is a lower bound while
// chargebacks are still arriving: a fraud alert from yesterday may not have
// been disputed yet. Caller holds the lock.
func (v *View) recompute() {
	if v.stats.Alerts > 0 {
		v.stats.Precision = float64(v.stats.AlertsConfirmed) / float64(v.stats.Alerts)
	}
	if v.stats.Chargebacks > 0 {
		v.stats.Recall = float64(v.stats.ChargebacksAlerted) / float64(v.stats.Chargebacks)
	}
	obs.LivePrecision.Set(v.stats.Precision)
	obs.LiveRecall.Set(v.stats.Recall)
}

// Stats returns a snapshot.
func (v *View) Stats() Stats {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.stats
}

// Recent returns up to limit alerts, newest first, optionally for one card.
func (v *View) Recent(card string, limit int) []txn.Alert {
	v.mu.RLock()
	defer v.mu.RUnlock()
	src := v.recent
	if card != "" {
		src = v.byCard[card]
	}
	if limit <= 0 || limit > len(src) {
		limit = len(src)
	}
	out := make([]txn.Alert, 0, limit)
	for i := len(src) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, src[i])
	}
	return out
}

// Confirmed reports whether an alerted transaction was charged back.
func (v *View) Confirmed(txnID string) bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.charged[txnID]
}

// Flagged lists flagged merchants.
func (v *View) Flagged() []txn.MerchantRisk {
	v.mu.RLock()
	defer v.mu.RUnlock()
	var out []txn.MerchantRisk
	for _, r := range v.risk {
		if r.Flagged {
			out = append(out, r)
		}
	}
	return out
}

// Subscribe registers a live watcher. Call the returned func to stop.
func (v *View) Subscribe(card string) (<-chan txn.Alert, func()) {
	ch := make(chan txn.Alert, 64)
	v.mu.Lock()
	v.subs[ch] = card
	v.mu.Unlock()
	return ch, func() {
		v.mu.Lock()
		delete(v.subs, ch)
		v.mu.Unlock()
	}
}
