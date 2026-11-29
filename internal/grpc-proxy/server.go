package grpcProxy

import (
	"context"
	"math/rand"
	"sync/atomic"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/sharding"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type replica struct {
	nodeID string
	engine kvv1.KVServiceClient
}

type Shard struct {
	replicas []replica
	// writer is the index of the last known leader, or -1 before one is known.
	writer atomic.Int32
}

type server struct {
	kvv1.UnimplementedKVServiceServer
	manifest    manifest.Manifest
	shards      []*Shard
	shardsCount uint32
}

func NewServer(manifestPath string) (*server, error) {
	cfg, err := manifest.Load(manifestPath)
	if err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	shards := make([]*Shard, len(cfg.Shards))
	for i, shard := range cfg.SortedShards() {
		shardState := &Shard{}
		shardState.writer.Store(-1)
		for _, replicaConfig := range shard.Replicas {
			conn, err := grpc.NewClient(replicaConfig.Engine.ConnectAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return nil, err
			}
			shardState.replicas = append(shardState.replicas, replica{
				nodeID: replicaConfig.NodeID,
				engine: kvv1.NewKVServiceClient(conn),
			})
		}
		shards[i] = shardState
	}
	return &server{
		manifest:    *cfg,
		shards:      shards,
		shardsCount: uint32(len(shards)),
	}, nil
}

func (s *server) shardFor(key []byte) *Shard {
	return s.shards[sharding.ForKey(key, s.shardsCount)]
}

func (s *server) getNodeForRead(key []byte) kvv1.KVServiceClient {
	shard := s.shardFor(key)
	return shard.replicas[rand.Intn(len(shard.replicas))].engine
}

func (sh *Shard) indexOf(nodeID string) int {
	for i := range sh.replicas {
		if sh.replicas[i].nodeID == nodeID {
			return i
		}
	}
	return -1
}

// leaderHint reads the detail attached by Propose when the contacted replica is
// not the leader. An empty result means the status carried no usable hint.
func leaderHint(err error) string {
	for _, detail := range status.Convert(err).Details() {
		if hint, ok := detail.(*replv1.LeaderHint); ok {
			return hint.GetLeaderId()
		}
	}
	return ""
}

func (s *server) write[T any](key []byte, call func(kvv1.KVServiceClient) (T, error)) (T, error) {
	shard := s.shardFor(key)
	index := int(shard.writer.Load())
	if index < 0 || index >= len(shard.replicas) {
		index = rand.Intn(len(shard.replicas))
	}
	response, err := call(shard.replicas[index].engine)
	if err == nil {
		shard.writer.Store(int32(index))
		return response, nil
	}
	if status.Code(err) != codes.Unavailable {
		var zero T
		return zero, err
	}
	// The selected replica is not the leader. Remember the leader it named and
	// retry once on it; later writes start there.
	leader := shard.indexOf(leaderHint(err))
	if leader < 0 || leader == index {
		var zero T
		return zero, err
	}
	shard.writer.Store(int32(leader))
	return call(shard.replicas[leader].engine)
}

func (s *server) Set(ctx context.Context, in *kvv1.SetRequest) (*kvv1.SetResponse, error) {
	return s.write(in.Key, func(client kvv1.KVServiceClient) (*kvv1.SetResponse, error) {
		return client.Set(ctx, in)
	})
}

func (s *server) Get(ctx context.Context, in *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	return s.getNodeForRead(in.Key).Get(ctx, in)
}

func (s *server) GetExpireTime(ctx context.Context, in *kvv1.GetExpireTimeRequest) (*kvv1.GetExpireTimeResponse, error) {
	return s.getNodeForRead(in.Key).GetExpireTime(ctx, in)
}

func (s *server) Add(ctx context.Context, in *kvv1.AddRequest) (*kvv1.AddResponse, error) {
	return s.write(in.Key, func(client kvv1.KVServiceClient) (*kvv1.AddResponse, error) {
		return client.Add(ctx, in)
	})
}

func (s *server) Replace(ctx context.Context, in *kvv1.ReplaceRequest) (*kvv1.ReplaceResponse, error) {
	return s.write(in.Key, func(client kvv1.KVServiceClient) (*kvv1.ReplaceResponse, error) {
		return client.Replace(ctx, in)
	})
}

func (s *server) Delete(ctx context.Context, in *kvv1.DeleteRequest) (*kvv1.DeleteResponse, error) {
	return s.write(in.Key, func(client kvv1.KVServiceClient) (*kvv1.DeleteResponse, error) {
		return client.Delete(ctx, in)
	})
}

func (s *server) Incr(ctx context.Context, in *kvv1.IncrRequest) (*kvv1.IncrResponse, error) {
	return s.write(in.Key, func(client kvv1.KVServiceClient) (*kvv1.IncrResponse, error) {
		return client.Incr(ctx, in)
	})
}

func (s *server) Decr(ctx context.Context, in *kvv1.DecrRequest) (*kvv1.DecrResponse, error) {
	return s.write(in.Key, func(client kvv1.KVServiceClient) (*kvv1.DecrResponse, error) {
		return client.Decr(ctx, in)
	})
}
