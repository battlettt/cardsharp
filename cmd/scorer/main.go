// Command scorer is cardsharp's exactly-once fraud scoring consumer.
package main

import (
	"context"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/battlettt/cardsharp/internal/obs"
	"github.com/battlettt/cardsharp/internal/score"
	"github.com/battlettt/cardsharp/internal/stream"
)

func main() {
	log := obs.Logger("scorer")
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	kt, _, shutdown := obs.Tracing(ctx, "scorer")
	defer shutdown(context.Background())

	host, _ := os.Hostname()
	th := score.DefaultThresholds
	if v, err := strconv.ParseFloat(obs.Env("CARDSHARP_REVIEW_AT", ""), 64); err == nil {
		th.Review = v
	}
	if v, err := strconv.ParseFloat(obs.Env("CARDSHARP_BLOCK_AT", ""), 64); err == nil {
		th.Block = v
	}
	health := &obs.Health{}
	go obs.Serve(ctx, obs.Env("CARDSHARP_ADDR", ":8081"), health, nil, log)

	s := stream.NewScorer(stream.ScorerConfig{
		Brokers: strings.Split(obs.Env("CARDSHARP_BROKERS", "localhost:19092"), ","),
		// One transactional id per pod. With KIP-447 fencing happens through
		// the consumer group generation, so ids do not need to map to
		// partitions and pods can come and go freely.
		InstanceID: "cardsharp-scorer-" + obs.Env("POD_NAME", host),
		Thresholds: th, Log: log, Kotel: kt, Health: health,
	})
	if err := s.Run(ctx); err != nil {
		log.Error("scorer stopped", "err", err)
		os.Exit(1)
	}
	log.Info("scorer shut down cleanly")
}
