package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"github.com/kirillidk/distributed-kv-storage/api/replication"
	"github.com/kirillidk/distributed-kv-storage/internal/grpc-proxy"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("grpc-proxy failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("grpc-proxy", flag.ContinueOnError)
	manifestPath := flags.String("manifest", "", "path to the cluster YAML manifest")
	watchPath := flags.String("watch-manifest", "", "local controller topology snapshot")
	columnPath := flags.String("column-manifest", "", "trusted candidate for a single column expansion")
	listenAddr := flags.String("listen", "127.0.0.1:9000", "gRPC listen address")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *manifestPath == "" || *listenAddr == "" || flags.NArg() != 0 {
		return errors.New("usage: grpc-proxy --manifest PATH [--listen HOST:PORT]")
	}

	proxy, err := grpcproxy.NewWatchingServer(*manifestPath, *columnPath, *watchPath)
	if err != nil {
		return err
	}
	defer proxy.Close()
	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		return fmt.Errorf("listen on %q: %w", *listenAddr, err)
	}

	server := grpc.NewServer(grpc.MaxRecvMsgSize(replication.MaxMessageSize))
	kvv1.RegisterKVServiceServer(server, proxy)
	healthServer := health.NewServer()
	healthServer.SetServingStatus(kvv1.KVService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, healthServer)

	stopped := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(stopped)
		healthServer.Shutdown()
		timer := time.AfterFunc(5*time.Second, server.Stop)
		defer timer.Stop()
		server.GracefulStop()
	})
	slog.Info("grpc-proxy listening", "address", listener.Addr().String())
	err = server.Serve(listener)
	if !stop() {
		<-stopped
	}
	if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("serve gRPC: %w", err)
	}
	return nil
}
