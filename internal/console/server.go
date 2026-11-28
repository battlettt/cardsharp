package console

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/battlettt/cardsharp/internal/console/pb"
	"github.com/battlettt/cardsharp/internal/stream"
	"github.com/battlettt/cardsharp/internal/txn"
)

// Tail rebuilds the view from the beginning of the alert, chargeback and
// risk topics, then keeps it current. read_committed means aborted scorer
// transactions are never seen, which is what keeps duplicates at zero.
func Tail(ctx context.Context, brokers []string, v *View, ready func(), log *slog.Logger) error {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumeTopics(stream.TopicAlerts, stream.TopicChargebacks, stream.TopicRisk),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return err
	}
	defer cl.Close()
	ready()
	for {
		f := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		f.EachRecord(func(r *kgo.Record) {
			switch r.Topic {
			case stream.TopicAlerts:
				var a txn.Alert
				if json.Unmarshal(r.Value, &a) == nil {
					v.AddAlert(a)
				}
			case stream.TopicChargebacks:
				var cb txn.Chargeback
				if json.Unmarshal(r.Value, &cb) == nil {
					v.AddChargeback(cb)
				}
			case stream.TopicRisk:
				var mr txn.MerchantRisk
				if json.Unmarshal(r.Value, &mr) == nil {
					v.PutRisk(mr)
				}
			}
		})
	}
}

// GRPC implements the Console service.
type GRPC struct {
	pb.UnimplementedConsoleServer
	View *View
}

func (g *GRPC) toPB(a txn.Alert) *pb.Alert {
	out := &pb.Alert{
		TxnId: a.TxnID, CardId: a.CardID, MerchantId: a.MerchantID, Category: a.Category,
		AmountCents: a.AmountCents, Score: a.Score, Severity: string(a.Severity),
		EventTimeUnixMs: a.EventTime.UnixMilli(), ScoredAtUnixMs: a.ScoredAt.UnixMilli(),
		ConfirmedFraud: g.View.Confirmed(a.TxnID),
	}
	for _, r := range a.Reasons {
		out.Reasons = append(out.Reasons, &pb.Reason{Rule: r.Rule, P: r.P, Detail: r.Detail})
	}
	return out
}

// ListAlerts implements pb.ConsoleServer.
func (g *GRPC) ListAlerts(_ context.Context, req *pb.ListAlertsRequest) (*pb.ListAlertsResponse, error) {
	limit := int(req.GetLimit())
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	resp := &pb.ListAlertsResponse{}
	for _, a := range g.View.Recent(req.GetCardId(), limit) {
		resp.Alerts = append(resp.Alerts, g.toPB(a))
	}
	return resp, nil
}

// GetStats implements pb.ConsoleServer.
func (g *GRPC) GetStats(context.Context, *pb.GetStatsRequest) (*pb.Stats, error) {
	s := g.View.Stats()
	return &pb.Stats{
		Alerts: s.Alerts, Blocks: s.Blocks, Reviews: s.Reviews, Chargebacks: s.Chargebacks,
		AlertsConfirmed: s.AlertsConfirmed, ChargebacksAlerted: s.ChargebacksAlerted,
		Precision: s.Precision, Recall: s.Recall, DuplicateAlerts: s.Duplicates, FlaggedMerchants: s.FlaggedMerchants,
	}, nil
}

// ListFlaggedMerchants implements pb.ConsoleServer.
func (g *GRPC) ListFlaggedMerchants(context.Context, *pb.ListFlaggedMerchantsRequest) (*pb.ListFlaggedMerchantsResponse, error) {
	resp := &pb.ListFlaggedMerchantsResponse{}
	fl := g.View.Flagged()
	sort.Slice(fl, func(i, j int) bool { return fl[i].Lift > fl[j].Lift })
	for _, r := range fl {
		resp.Merchants = append(resp.Merchants, &pb.MerchantRisk{
			MerchantId: r.MerchantID, FraudCards: int32(r.FraudCards), TotalCards: int32(r.TotalCards),
			Rate: r.Rate, WilsonLow: r.WilsonLow, BaseRate: r.BaseRate, Lift: r.Lift,
		})
	}
	return resp, nil
}

// WatchAlerts implements pb.ConsoleServer.
func (g *GRPC) WatchAlerts(req *pb.WatchAlertsRequest, stream pb.Console_WatchAlertsServer) error {
	ch, stop := g.View.Subscribe(req.GetCardId())
	defer stop()
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case a := <-ch:
			if err := stream.Send(g.toPB(a)); err != nil {
				return err
			}
		}
	}
}

//go:embed web/index.html
var web embed.FS

// Routes registers the web console: the page, a JSON snapshot and an SSE
// stream of alerts.
func Routes(mux *http.ServeMux, v *View) {
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		b, _ := web.ReadFile("web/index.html")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(b)
	})
	mux.HandleFunc("GET /api/snapshot", func(w http.ResponseWriter, r *http.Request) {
		type alertJSON struct {
			txn.Alert
			Confirmed bool `json:"confirmed"`
		}
		var alerts []alertJSON
		for _, a := range v.Recent(r.URL.Query().Get("card"), 40) {
			alerts = append(alerts, alertJSON{a, v.Confirmed(a.TxnID)})
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"stats": v.Stats(), "alerts": alerts, "merchants": v.Flagged()})
	})
	mux.HandleFunc("GET /api/stream", func(w http.ResponseWriter, r *http.Request) {
		fl, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		ch, stop := v.Subscribe(r.URL.Query().Get("card"))
		defer stop()
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case a := <-ch:
				b, _ := json.Marshal(a)
				fmt.Fprintf(w, "event: alert\ndata: %s\n\n", b)
				fl.Flush()
			case <-tick.C:
				b, _ := json.Marshal(v.Stats())
				fmt.Fprintf(w, "event: stats\ndata: %s\n\n", b)
				fl.Flush()
			}
		}
	})
}
