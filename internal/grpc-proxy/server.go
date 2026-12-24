package grpcproxy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/replication"
	"github.com/kirillidk/distributed-kv-storage/api/sharding"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type replica struct {
	nodeID string
	engine kvv1.KVServiceClient
	leader *atomic.Bool
}

type shard struct {
	expanded atomic.Pointer[shard]
	replicas []replica
	// writer is the index of the last known leader, or -1 during discovery.
	writer atomic.Int32
	// Discovery starts at a random replica and cycles through the shard.
	nextReplica atomic.Uint64
}

type server struct {
	kvv1.UnimplementedKVServiceServer
	shards      []*shard
	conns       []*grpc.ClientConn
	stopWatches context.CancelFunc
	watches     sync.WaitGroup
}

func NewServer(manifestPath string) (*server, error) {
	return NewServerWithColumn(manifestPath, "")
}

func NewServerWithColumn(manifestPath, columnPath string) (*server, error) {
	return NewWatchingServer(manifestPath, columnPath, "")
}
func NewWatchingServer(manifestPath, columnPath, watchPath string) (*server, error) {
	cfg, err := manifest.Load(manifestPath)
	if err != nil {
		return nil, err
	}

	watchCtx, stop := context.WithCancel(context.Background())
	s := &server{shards: make([]*shard, 0, len(cfg.Shards)), stopWatches: stop}
	repls := make(map[string]healthpb.HealthClient, len(cfg.Nodes))
	for _, node := range cfg.Nodes {
		conn, err := grpc.NewClient(node.Repl.ConnectAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, errors.Join(err, s.Close())
		}
		s.conns = append(s.conns, conn)
		repls[node.ID] = healthpb.NewHealthClient(conn)
	}
	for _, placement := range cfg.SortedShards() {
		state := &shard{replicas: make([]replica, 0, len(placement.Replicas))}
		state.writer.Store(-1)
		state.nextReplica.Store(uint64(rand.IntN(len(placement.Replicas))))
		for _, member := range placement.Replicas {
			conn, err := grpc.NewClient(member.Engine.ConnectAddr,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDisableRetry(),
				grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(replication.MaxMessageSize)),
			)
			if err != nil {
				return nil, errors.Join(fmt.Errorf("connect to engine on node %q in shard %q: %w", member.NodeID, placement.ID, err), s.Close())
			}
			s.conns = append(s.conns, conn)
			serving := new(atomic.Bool)
			state.replicas = append(state.replicas, replica{
				nodeID: member.NodeID,
				engine: kvv1.NewKVServiceClient(conn),
				leader: serving,
			})
			s.watches.Go(func() {
				watchLeader(watchCtx, repls[member.NodeID], placement.ID, serving)
			})
		}
		s.shards = append(s.shards, state)
	}
	if columnPath != "" {
		if err := s.watchColumn(watchCtx, cfg, columnPath); err != nil {
			return nil, errors.Join(err, s.Close())
		}
	}
	if watchPath != "" {
		s.watches.Go(func() {
			err := manifest.WatchColumns(watchCtx, cfg, watchPath, func(plan *manifest.ColumnAdditionPlan) error {
				return s.addColumn(watchCtx, plan)
			})
			if err != nil {
				slog.Error("watch manifest", "error", err)
			}
		})
	}
	return s, nil
}

func (s *server) Close() error {
	if s.stopWatches != nil {
		s.stopWatches()
	}
	s.watches.Wait()
	var err error
	for _, conn := range s.conns {
		err = errors.Join(err, conn.Close())
	}
	return err
}

func (s *server) shardFor(key []byte) *shard {
	base := s.shards[sharding.ForKey(key, uint32(len(s.shards)))]
	if expanded := base.expanded.Load(); expanded != nil {
		return expanded
	}
	return base
}

func read[T any](sh *shard, call func(kvv1.KVServiceClient) (T, error)) (response T, err error) {
	// A follower can still answer Get while cut off from replication.
	// Prefer the observed leader, retaining best-effort reads during elections.
	// A health observation alone does not guarantee a linearizable read.
	start := int(sh.observedLeader())
	if start < 0 {
		start = rand.IntN(len(sh.replicas))
	}
	for i := range sh.replicas {
		response, err = call(sh.replicas[(start+i)%len(sh.replicas)].engine)
		if status.Code(err) != codes.Unavailable {
			break
		}
	}
	return response, err
}

func (sh *shard) indexOf(nodeID string) int32 {
	for i, replica := range sh.replicas {
		if replica.nodeID == nodeID {
			return int32(i)
		}
	}
	return -1
}

func redirectLeader(err error) string {
	for _, detail := range status.Convert(err).Details() {
		if hint, ok := detail.(*replv1.LeaderHint); ok && hint.GetRejectedBeforeAppend() {
			return hint.GetLeaderId()
		}
	}
	return ""
}

func (sh *shard) forgetWriter(cached int32) {
	if cached >= 0 && sh.writer.CompareAndSwap(cached, -1) {
		sh.nextReplica.Store(uint64(cached) + 1)
	}
}

// observeWrite updates the cache only if it still holds the value seen before
// the call. A nonnegative return value authorizes one redirect for this write.
func (sh *shard) observeWrite(cached, contacted int32, err error) int32 {
	switch status.Code(err) {
	case codes.OK:
		sh.writer.CompareAndSwap(cached, contacted)
	case codes.Unavailable:
		if next := sh.indexOf(redirectLeader(err)); next >= 0 && next != contacted {
			sh.writer.CompareAndSwap(cached, next)
			return next
		}
		sh.forgetWriter(cached)
	case codes.DeadlineExceeded:
		sh.forgetWriter(cached)
	}
	return -1
}

func write[T any](sh *shard, call func(kvv1.KVServiceClient) (T, error)) (T, error) {
	cached := sh.writer.Load()
	index := cached
	if observed := sh.observedLeader(); observed >= 0 {
		index = observed
	}
	if index < 0 {
		index = int32((sh.nextReplica.Add(1) - 1) % uint64(len(sh.replicas)))
	}
	response, err := call(sh.replicas[index].engine)
	if next := sh.observeWrite(cached, index, err); next >= 0 {
		response, err = call(sh.replicas[next].engine)
		// Learn from the redirected call without retrying it again.
		sh.observeWrite(next, next, err)
	}
	return response, err
}

func (s *server) Set(ctx context.Context, in *kvv1.SetRequest) (*kvv1.SetResponse, error) {
	return write(s.shardFor(in.Key), func(client kvv1.KVServiceClient) (*kvv1.SetResponse, error) {
		return client.Set(ctx, in)
	})
}

func (s *server) Get(ctx context.Context, in *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	return read(s.shardFor(in.Key), func(client kvv1.KVServiceClient) (*kvv1.GetResponse, error) {
		return client.Get(ctx, in)
	})
}

func (s *server) GetExpireTime(ctx context.Context, in *kvv1.GetExpireTimeRequest) (*kvv1.GetExpireTimeResponse, error) {
	return read(s.shardFor(in.Key), func(client kvv1.KVServiceClient) (*kvv1.GetExpireTimeResponse, error) {
		return client.GetExpireTime(ctx, in)
	})
}

func (s *server) Add(ctx context.Context, in *kvv1.AddRequest) (*kvv1.AddResponse, error) {
	return write(s.shardFor(in.Key), func(client kvv1.KVServiceClient) (*kvv1.AddResponse, error) {
		return client.Add(ctx, in)
	})
}

func (s *server) Replace(ctx context.Context, in *kvv1.ReplaceRequest) (*kvv1.ReplaceResponse, error) {
	return write(s.shardFor(in.Key), func(client kvv1.KVServiceClient) (*kvv1.ReplaceResponse, error) {
		return client.Replace(ctx, in)
	})
}

func (s *server) Delete(ctx context.Context, in *kvv1.DeleteRequest) (*kvv1.DeleteResponse, error) {
	return write(s.shardFor(in.Key), func(client kvv1.KVServiceClient) (*kvv1.DeleteResponse, error) {
		return client.Delete(ctx, in)
	})
}

func (s *server) Incr(ctx context.Context, in *kvv1.IncrRequest) (*kvv1.IncrResponse, error) {
	return write(s.shardFor(in.Key), func(client kvv1.KVServiceClient) (*kvv1.IncrResponse, error) {
		return client.Incr(ctx, in)
	})
}

func (s *server) Decr(ctx context.Context, in *kvv1.DecrRequest) (*kvv1.DecrResponse, error) {
	return write(s.shardFor(in.Key), func(client kvv1.KVServiceClient) (*kvv1.DecrResponse, error) {
		return client.Decr(ctx, in)
	})
}
