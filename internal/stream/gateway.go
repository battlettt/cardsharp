package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/battlettt/cardsharp/internal/obs"
	"github.com/battlettt/cardsharp/internal/txn"
)

// MaxBatch caps one ingest request. Large enough for a terminal batch
// upload, small enough that one request cannot hog the producer.
const MaxBatch = 500

// Gateway is the HTTP front door: payment terminals (and k6) POST
// transactions, the gateway validates them and returns 202 only once Kafka
// has acknowledged the write with acks=all. A 202 is a durability promise.
type Gateway struct {
	Client *kgo.Client
	Tracer trace.Tracer
	Log    *slog.Logger
	// Timeout bounds how long a request waits for the Kafka ack before the
	// gateway gives up and returns 503, so callers can retry elsewhere.
	Timeout time.Duration
}

type ingestResponse struct {
	Accepted int      `json:"accepted"`
	IDs      []string `json:"ids,omitempty"`
	Errors   []string `json:"errors,omitempty"`
}

// Routes registers the gateway's endpoints.
func (g *Gateway) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/transactions", g.ingest)
}

func (g *Gateway) ingest(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() { obs.GatewayLatency.Observe(time.Since(start).Seconds()) }()
	ctx, span := g.Tracer.Start(r.Context(), "POST /v1/transactions", trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		g.reject(w, span, http.StatusRequestEntityTooLarge, "too_large", err)
		return
	}
	raws, err := splitBatch(body)
	if err != nil {
		g.reject(w, span, http.StatusBadRequest, "bad_json", err)
		return
	}
	if len(raws) == 0 || len(raws) > MaxBatch {
		g.reject(w, span, http.StatusBadRequest, "batch_size", fmt.Errorf("batch must hold 1 to %d transactions, got %d", MaxBatch, len(raws)))
		return
	}

	// Validate everything first: a batch is accepted whole or not at all, so
	// a terminal never has to work out which half of its upload landed.
	txns := make([]txn.Transaction, 0, len(raws))
	var problems []string
	for i, raw := range raws {
		t, err := txn.Decode(raw)
		if err != nil {
			problems = append(problems, fmt.Sprintf("item %d: %v", i, err))
			continue
		}
		txns = append(txns, t)
	}
	if len(problems) > 0 {
		obs.GatewayRejected.WithLabelValues("invalid").Add(float64(len(raws)))
		span.SetStatus(codes.Error, "invalid")
		writeJSON(w, http.StatusBadRequest, ingestResponse{Errors: problems})
		return
	}

	recvMs := []byte(strconv.FormatInt(start.UnixMilli(), 10))
	records := make([]*kgo.Record, len(txns))
	ids := make([]string, len(txns))
	for i, t := range txns {
		// Keyed by card: every transaction for a card lands on one partition,
		// in order, which is what lets the scorer keep per-card state locally.
		records[i] = &kgo.Record{
			Topic: TopicTxns, Key: []byte(t.CardID), Value: t.Encode(),
			Headers: []kgo.RecordHeader{{Key: HeaderIngestMs, Value: recvMs}},
		}
		ids[i] = t.ID
	}
	span.SetAttributes(attribute.Int("cardsharp.batch_size", len(records)))

	pctx, cancel := context.WithTimeout(ctx, g.Timeout)
	defer cancel()
	if err := g.Client.ProduceSync(pctx, records...).FirstErr(); err != nil {
		reason := "kafka_error"
		if errors.Is(err, context.DeadlineExceeded) {
			reason = "kafka_timeout"
		}
		g.Log.Warn("produce failed", "err", err, "batch", len(records))
		obs.GatewayRejected.WithLabelValues(reason).Add(float64(len(records)))
		span.RecordError(err)
		span.SetStatus(codes.Error, reason)
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, ingestResponse{Errors: []string{"not stored, retry: " + reason}})
		return
	}
	obs.GatewayAccepted.Add(float64(len(records)))
	writeJSON(w, http.StatusAccepted, ingestResponse{Accepted: len(records), IDs: ids})
}

func (g *Gateway) reject(w http.ResponseWriter, span trace.Span, code int, reason string, err error) {
	obs.GatewayRejected.WithLabelValues(reason).Inc()
	span.SetStatus(codes.Error, reason)
	writeJSON(w, code, ingestResponse{Errors: []string{err.Error()}})
}

// splitBatch accepts a single JSON object or an array of them, and returns
// each item's raw bytes so the versioned decoder can read each one.
func splitBatch(body []byte) ([]json.RawMessage, error) {
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return nil, errors.New("empty body")
	}
	if body[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(body, &items); err != nil {
			return nil, err
		}
		return items, nil
	}
	if !json.Valid(body) {
		return nil, errors.New("invalid json")
	}
	return []json.RawMessage{body}, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
