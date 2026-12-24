//go:build unix

package main

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	enginev1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/engine/v1"
	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type replayEngine struct {
	enginev1.UnimplementedEngineServiceServer
	kvv1.UnimplementedKVServiceServer
	applied atomic.Uint64
	stallAt uint64
	health  *health.Server
}

func (e *replayEngine) GetOffset(context.Context, *enginev1.GetOffsetRequest) (*enginev1.GetOffsetResponse, error) {
	offset := e.applied.Load()
	if offset < e.stallAt {
		offset = e.applied.Add(1)
	}
	if offset >= 8 {
		e.health.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	}
	return &enginev1.GetOffsetResponse{Offset: offset}, nil
}

func (e *replayEngine) Get(context.Context, *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	if e.applied.Load() < 8 {
		return nil, status.Error(codes.Unavailable, "WAL recovery in progress")
	}
	return &kvv1.GetResponse{Value: []byte("persisted")}, nil
}

func recoveryCluster(t *testing.T, stallAt uint64) *cluster {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := health.NewServer()
	h.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	engine := &replayEngine{stallAt: stallAt, health: h}
	server := grpc.NewServer()
	enginev1.RegisterEngineServiceServer(server, engine)
	kvv1.RegisterKVServiceServer(server, engine)
	healthpb.RegisterHealthServer(server, h)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	c := &cluster{nodes: make([]node, 1), shards: []*shard{{ID: "shard-a", Replicas: []*replica{{engine: conn}}}}}
	c.nodes[0].Name = "node-1"
	return c
}

func TestRecoveryOutlivesIdleTimeoutWhileReplayAdvances(t *testing.T) {
	c := recoveryCluster(t, 8)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	idle := 250 * time.Millisecond
	start := time.Now()
	err := c.waitForRecovery(ctx, []proofResult{{Shard: "shard-a", Key: "key", Value: "persisted"}}, map[string]uint64{"shard-a": 8}, idle)
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(start) <= idle {
		t.Fatal("fixture did not exercise a replay longer than the idle timeout")
	}
	if len(c.proof.Results) != 1 || c.proof.Results[0].Readings[0].Value != "persisted" {
		t.Fatal("replay completed without verifying the persisted value")
	}
}

func TestRecoveryStopsWhenReplayStalls(t *testing.T) {
	c := recoveryCluster(t, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := c.waitForRecovery(ctx, []proofResult{{Shard: "shard-a", Key: "key", Value: "persisted"}}, map[string]uint64{"shard-a": 8}, 250*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "нет прогресса") {
		t.Fatalf("expected stalled recovery diagnostics, got %v", err)
	}
	if ctx.Err() != nil {
		t.Fatal("recovery waited for the global context instead of detecting the stalled replica")
	}
	if c.proof.Recovery[0].Applied != 3 || c.proof.Recovery[0].Ready {
		t.Fatal("lost the last replica recovery status")
	}
}

func TestRecoveryRequiresTargetEvenWhenKeyMatches(t *testing.T) {
	// This engine serves the proof key at offset 8 but never reaches the
	// committed position observed on another replica before the restart.
	c := recoveryCluster(t, 8)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := c.waitForRecovery(ctx, []proofResult{{Shard: "shard-a", Key: "key", Value: "persisted"}}, map[string]uint64{"shard-a": 9}, 250*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("want a stalled replay at 8/9, got %v", err)
	}
	row := c.proof.Recovery[0]
	if row.Applied != 8 || row.Target != 9 || row.Ready {
		t.Fatalf("unexpected progress: %+v", row)
	}
}
