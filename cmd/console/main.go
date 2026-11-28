// Command console serves the analyst gRPC API and live web console.
package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/battlettt/cardsharp/internal/console"
	"github.com/battlettt/cardsharp/internal/console/pb"
	"github.com/battlettt/cardsharp/internal/obs"
	"github.com/battlettt/cardsharp/internal/stream"
)

func main() {
	log := obs.Logger("console")
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	brokers := strings.Split(obs.Env("CARDSHARP_BROKERS", "localhost:19092"), ",")

	view := console.NewView()
	h := &obs.Health{}
	go func() {
		if err := console.Tail(ctx, brokers, view, func() { h.SetReady(true) }, log); err != nil {
			log.Error("tail", "err", err)
			os.Exit(1)
		}
	}()

	// Lag for the dashboards.
	if cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...)); err == nil {
		defer cl.Close()
		go stream.LagWatcherFor(ctx, kadm.NewClient(cl), log)
	}

	gs := grpc.NewServer()
	pb.RegisterConsoleServer(gs, &console.GRPC{View: view})
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	reflection.Register(gs) // so grpcurl works without the .proto
	lis, err := net.Listen("tcp", obs.Env("CARDSHARP_GRPC_ADDR", ":9090"))
	if err != nil {
		log.Error("listen", "err", err)
		os.Exit(1)
	}
	go func() {
		log.Info("grpc listening", "addr", lis.Addr().String())
		gs.Serve(lis)
	}()
	go func() { <-ctx.Done(); gs.GracefulStop() }()

	mux := http.NewServeMux()
	console.Routes(mux, view)
	obs.Serve(ctx, obs.Env("CARDSHARP_ADDR", ":8083"), h, mux, log)
}
