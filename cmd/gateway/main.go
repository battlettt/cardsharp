// Command gateway is cardsharp's HTTP ingest service.
package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kprom"

	"github.com/battlettt/cardsharp/internal/obs"
	"github.com/battlettt/cardsharp/internal/stream"
)

func main() {
	log := obs.Logger("gateway")
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	kt, tracer, shutdown := obs.Tracing(ctx, "gateway")
	defer shutdown(context.Background())

	brokers := strings.Split(obs.Env("CARDSHARP_BROKERS", "localhost:19092"), ",")
	parts, _ := strconv.Atoi(obs.Env("CARDSHARP_PARTITIONS", "12"))
	repl, _ := strconv.Atoi(obs.Env("CARDSHARP_REPLICATION", "1"))
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()), // explicit: a 202 means every in-sync replica has it
		kgo.ProducerLinger(2*time.Millisecond),
		kgo.WithHooks(kt, kprom.NewMetrics("cardsharp_gateway_kafka")),
	)
	if err != nil {
		log.Error("kafka client", "err", err)
		os.Exit(1)
	}
	defer cl.Close()
	if err := stream.EnsureTopics(ctx, cl, int32(parts), int16(repl)); err != nil {
		log.Error("topics", "err", err)
		os.Exit(1)
	}
	health := &obs.Health{}
	health.SetReady(true)
	mux := http.NewServeMux()
	(&stream.Gateway{Client: cl, Tracer: tracer, Log: log, Timeout: 2 * time.Second}).Routes(mux)
	obs.Serve(ctx, obs.Env("CARDSHARP_ADDR", ":8080"), health, mux, log)
}
