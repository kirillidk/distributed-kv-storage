package server

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"github.com/kirillidk/distributed-kv-storage/api/sharding"
	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/collector"
	"github.com/kirillidk/distributed-kv-storage/internal/clusterstat/config"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type replicaReading struct {
	Node  string `json:"node"`
	Value string `json:"value"`
	Code  string `json:"code"`
}

// ServeReplicaReadings enables an opt-in, read-only diagnostic on a demo
// deployment. Targets come from the component registry, including new columns.
func (s *Server) ServeReplicaReadings(topology *manifest.Manifest, timeout time.Duration) {
	shards := topology.SortedShards()
	s.httpServer.Handler.(*http.ServeMux).HandleFunc("POST /api/v1/replica-readings", func(w http.ResponseWriter, req *http.Request) {
		var input struct {
			Key string `json:"key"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, 8192))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil || input.Key == "" {
			http.Error(w, "a key is required", http.StatusBadRequest)
			return
		}
		shard := shards[sharding.ForKey([]byte(input.Key), uint32(len(shards)))].ID
		ctx, cancel := context.WithTimeout(req.Context(), timeout)
		defer cancel()

		var targets []collector.ComponentState
		for _, component := range s.collector.Snapshot() {
			if component.Type == config.TypeKVEngine && component.ShardID == shard {
				targets = append(targets, component)
			}
		}
		slices.SortFunc(targets, func(a, b collector.ComponentState) int { return strings.Compare(a.NodeID, b.NodeID) })
		rows := make([]replicaReading, len(targets))
		var calls sync.WaitGroup
		for i, target := range targets {
			calls.Go(func() { rows[i] = readReplica(ctx, target, input.Key) })
		}
		calls.Wait()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(rows)
	})
}

func readReplica(ctx context.Context, target collector.ComponentState, key string) replicaReading {
	row := replicaReading{Node: target.NodeID}
	conn, err := grpc.NewClient(target.Address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err == nil {
		defer conn.Close()
		var result *kvv1.GetResponse
		result, err = kvv1.NewKVServiceClient(conn).Get(ctx, &kvv1.GetRequest{Key: []byte(key)})
		row.Value = string(result.GetValue())
	}
	row.Code = status.Code(err).String()
	return row
}
