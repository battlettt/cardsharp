// Package obs wires up the three things every cardsharp service exposes:
// Prometheus metrics, OpenTelemetry traces and health endpoints.
package obs

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/plugin/kotel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// Logger returns a JSON logger tagged with the service name, which is what
// a log pipeline in Kubernetes wants.
func Logger(service string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})).With("service", service)
}

// Tracing sets up an OTLP exporter when OTEL_EXPORTER_OTLP_ENDPOINT is set
// and a no-op tracer otherwise, so the services run fine on a laptop with
// no collector. It returns a kotel tracer for the Kafka clients and a
// shutdown func that flushes spans.
func Tracing(ctx context.Context, service string) (*kotel.Tracer, trace.Tracer, func(context.Context) error) {
	prop := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
	otel.SetTextMapPropagator(prop)
	shutdown := func(context.Context) error { return nil }
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		exp, err := otlptracegrpc.New(ctx)
		if err == nil {
			res, _ := resource.Merge(resource.Default(), resource.NewWithAttributes(semconv.SchemaURL, semconv.ServiceName(service)))
			// Sample 10% of traces in steady state; enough to see shape and tails
			// without the collector becoming the bottleneck under load.
			ratio := sdktrace.ParentBased(sdktrace.TraceIDRatioBased(sampleRatio()))
			tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(res), sdktrace.WithSampler(ratio))
			otel.SetTracerProvider(tp)
			shutdown = tp.Shutdown
		}
	}
	kt := kotel.NewTracer(kotel.TracerProvider(otel.GetTracerProvider()), kotel.TracerPropagator(prop))
	return kt, otel.Tracer("cardsharp/" + service), shutdown
}

func sampleRatio() float64 {
	if os.Getenv("CARDSHARP_TRACE_ALL") == "1" {
		return 1
	}
	return 0.1
}

// Health tracks readiness. Liveness is "the process answers"; readiness is
// set by the service once it can do useful work (for the scorer: after its
// partitions are assigned and state is restored).
type Health struct{ ready atomic.Bool }

// SetReady flips readiness.
func (h *Health) SetReady(v bool) { h.ready.Store(v) }

// Ready reports readiness.
func (h *Health) Ready() bool { return h.ready.Load() }

// Serve runs the ops HTTP server: /metrics, /healthz, /readyz, plus any
// extra routes the service registers on mux.
func Serve(ctx context.Context, addr string, h *Health, mux *http.ServeMux, log *slog.Logger) {
	if mux == nil {
		mux = http.NewServeMux()
	}
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !h.Ready() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ready"))
	})
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
	}()
	log.Info("ops server listening", "addr", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("ops server", "err", err)
		os.Exit(1)
	}
}

// Latency buckets tuned for a pipeline whose SLO is 500 ms end to end.
var LatencyBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

// Metrics shared across services. Names follow Prometheus conventions so the
// SLO rules in the nightshift repo can rely on them.
var (
	GatewayAccepted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "cardsharp_gateway_accepted_total", Help: "Transactions acknowledged by Kafka and returned 202.",
	})
	GatewayRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "cardsharp_gateway_rejected_total", Help: "Requests refused, by reason.",
	}, []string{"reason"})
	GatewayLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "cardsharp_gateway_request_seconds", Help: "Ingest request latency including the Kafka ack.", Buckets: LatencyBuckets,
	})
	Scored = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "cardsharp_scorer_records_total", Help: "Records committed by the scorer, by outcome (scored, dlq, duplicate).",
	}, []string{"outcome"})
	Alerts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "cardsharp_alerts_total", Help: "Alerts committed, by severity.",
	}, []string{"severity"})
	RuleFired = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "cardsharp_rule_fired_total", Help: "Times each rule contributed to a committed alert.",
	}, []string{"rule"})
	EndToEnd = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "cardsharp_e2e_seconds", Help: "Gateway receipt to scorer commit, per transaction.", Buckets: LatencyBuckets,
	})
	TxnCommit = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "cardsharp_scorer_txn_commit_seconds", Help: "Time to commit one Kafka transaction (batch).", Buckets: LatencyBuckets,
	})
	TxnAborts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "cardsharp_scorer_txn_aborts_total", Help: "Kafka transactions aborted (rebalance, broker loss).",
	})
	BatchSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "cardsharp_scorer_batch_records", Help: "Records per committed transaction.", Buckets: []float64{1, 5, 10, 50, 100, 250, 500, 1000, 2500},
	})
	Restore = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "cardsharp_scorer_restore_seconds", Help: "Time to rebuild card state from the changelog after an assignment.", Buckets: LatencyBuckets,
	})
	CardsInState = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "cardsharp_scorer_cards", Help: "Card profiles held in memory by this instance.",
	})
	Partitions = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "cardsharp_scorer_partitions", Help: "Partitions owned by this instance.",
	})
	FlaggedMerchants = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "cardsharp_flagged_merchants", Help: "Merchants currently flagged as compromised.",
	})
	ConsumerLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "cardsharp_consumer_lag", Help: "Records behind the end of the log, per group.",
	}, []string{"group"})
	DuplicateAlerts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "cardsharp_console_duplicate_alerts_total", Help: "Alerts seen twice for the same transaction. Exactly-once means this stays 0.",
	})
	LivePrecision = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "cardsharp_live_precision", Help: "Share of alerts later confirmed by a chargeback.",
	})
	LiveRecall = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "cardsharp_live_recall", Help: "Share of chargebacks that had been alerted.",
	})
)

// Env reads a setting from the environment with a default. Every cardsharp
// service is configured this way so Kubernetes manifests stay declarative.
func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
