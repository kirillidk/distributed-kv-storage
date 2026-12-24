package server

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/collector"
	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/config"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type readingEngine struct {
	kvv1.UnimplementedKVServiceServer
}

func (readingEngine) Get(_ context.Context, request *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	if string(request.Key) != "demo key" {
		return nil, status.Error(codes.NotFound, "key not found")
	}
	return &kvv1.GetResponse{Value: []byte("v1")}, nil
}

func TestReplicaReadingsIncludeUnavailablePeers(t *testing.T) {
	live, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	down, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { down.Close() }) // Bound port with no gRPC server.
	grpcServer := grpc.NewServer()
	kvv1.RegisterKVServiceServer(grpcServer, readingEngine{})
	t.Cleanup(grpcServer.Stop)
	go grpcServer.Serve(live)

	components := []config.Component{
		{NodeID: "a", ShardID: "shard-0", Type: config.TypeKVEngine, Address: live.Addr().String()},
	}
	s := New("127.0.0.1:0", collector.New(components, time.Hour, time.Second), components, time.Second, "")
	t.Cleanup(func() { require.NoError(t, s.Shutdown(t.Context())) })
	s.ServeReplicaReadings(&manifest.Manifest{Shards: []manifest.Shard{{ID: "shard-0"}}}, 500*time.Millisecond)
	s.AddComponents([]config.Component{
		{NodeID: "d", ShardID: "shard-0", Type: config.TypeKVEngine, Address: down.Addr().String()},
		{NodeID: "other", ShardID: "other", Type: config.TypeKVEngine, Address: live.Addr().String()},
	})
	request := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		s.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/replica-readings", strings.NewReader(body)))
		return rec
	}
	res := request(`{"key":"demo key"}`)
	require.Equal(t, http.StatusOK, res.Code)
	var rows []replicaReading
	require.NoError(t, json.Unmarshal(res.Body.Bytes(), &rows))
	require.Equal(t, []replicaReading{{Node: "a", Value: "v1", Code: "OK"}, {Node: "d", Code: "DeadlineExceeded"}}, rows)
	require.Equal(t, http.StatusBadRequest, request(`{"key":"demo key","address":"foreign.invalid"}`).Code)
}
