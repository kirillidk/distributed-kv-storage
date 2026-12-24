package repl

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestDemoIsolationOnExistingConnections(t *testing.T) {
	isolation := demoIsolation(filepath.Join(t.TempDir(), "isolated"))
	listen := func(gate demoIsolation) string {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		server := grpc.NewServer(grpc.UnaryInterceptor(gate.incoming))
		raftv1.RegisterRaftServiceServer(server, &raftv1.UnimplementedRaftServiceServer{})
		healthpb.RegisterHealthServer(server, health.NewServer())
		t.Cleanup(server.Stop)
		go server.Serve(listener)
		return listener.Addr().String()
	}

	fromIsolated, err := isolation.dial(listen(""))
	require.NoError(t, err)
	defer fromIsolated.Close()
	toIsolated, err := demoIsolation("").dial(listen(isolation))
	require.NoError(t, err)
	defer toIsolated.Close()

	probe := func(conn *grpc.ClientConn, expected codes.Code) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		client := raftv1.NewRaftServiceClient(conn)
		_, err := client.RequestVote(ctx, &raftv1.RequestVoteRequest{})
		require.Equal(t, expected, status.Code(err))
		_, err = client.AppendEntries(ctx, &raftv1.AppendEntriesRequest{})
		require.Equal(t, expected, status.Code(err))
		_, err = client.TimeoutNow(ctx, &raftv1.TimeoutNowRequest{})
		require.Equal(t, expected, status.Code(err))
		_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
		require.NoError(t, err)
	}
	probe(toIsolated, codes.Unimplemented)
	probe(fromIsolated, codes.Unimplemented)
	require.NoError(t, os.WriteFile(string(isolation), nil, 0600))
	probe(toIsolated, codes.Unavailable)
	probe(fromIsolated, codes.Unavailable)
	require.NoError(t, os.Remove(string(isolation)))
	probe(toIsolated, codes.Unimplemented)
	probe(fromIsolated, codes.Unimplemented)
}
