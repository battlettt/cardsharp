// Command sleuth finds compromised merchants from chargebacks.
package main

import (
	"context"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/battlettt/cardsharp/internal/obs"
	"github.com/battlettt/cardsharp/internal/stream"
)

func main() {
	log := obs.Logger("sleuth")
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	every, err := time.ParseDuration(obs.Env("CARDSHARP_SLEUTH_EVERY", "10s"))
	if err != nil {
		every = 10 * time.Second
	}
	health := &obs.Health{}
	go obs.Serve(ctx, obs.Env("CARDSHARP_ADDR", ":8082"), health, nil, log)
	s := stream.NewSleuth(stream.SleuthConfig{
		Brokers: strings.Split(obs.Env("CARDSHARP_BROKERS", "localhost:19092"), ","),
		Every:   every, Log: log, Health: health,
	})
	if err := s.Run(ctx); err != nil {
		log.Error("sleuth stopped", "err", err)
		os.Exit(1)
	}
}
