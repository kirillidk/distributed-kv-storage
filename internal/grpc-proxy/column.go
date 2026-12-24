package grpcproxy

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/replication"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// Publish each new immutable route only after D has committed final and
// opened its engine. Existing calls retain their route and connections.
func (s *server) watchColumn(ctx context.Context, base *manifest.Manifest, path string) error {
	desired, err := manifest.Load(path)
	if err != nil {
		return err
	}
	plan, err := manifest.ColumnTopology(base, desired)
	if err != nil {
		return err
	}
	return s.addColumn(ctx, plan)
}
func (s *server) addColumn(ctx context.Context, plan *manifest.ColumnAdditionPlan) error {
	base, desired := plan.Current, plan.Desired
	retry := backoff.DefaultConfig
	retry.BaseDelay, retry.MaxDelay = 200*time.Millisecond, 500*time.Millisecond
	conns := make(map[string]*grpc.ClientConn)
	for _, node := range plan.Nodes {
		conn, err := grpc.NewClient(node.Repl.ConnectAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithConnectParams(grpc.ConnectParams{Backoff: retry, MinConnectTimeout: time.Second}))
		if err != nil {
			return err
		}
		s.conns = append(s.conns, conn)
		conns[node.ID] = conn
	}
	layout := desired.TopologyRevision()
	for i, added := range plan.Added {
		conn := conns[added.Node.ID]
		admin := replv1.NewReplAdminServiceClient(conn)
		engine, err := grpc.NewClient(added.Replica.Engine.ConnectAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(replication.MaxMessageSize)))
		if err != nil {
			return err
		}
		s.conns = append(s.conns, engine)
		old := s.shards[i]
		if current := old.expanded.Load(); current != nil {
			old = current
		}
		serving := new(atomic.Bool)
		next := &shard{replicas: append(slices.Clone(old.replicas), replica{nodeID: added.Node.ID, engine: kvv1.NewKVServiceClient(engine), leader: serving})}
		next.writer.Store(-1)
		s.watches.Go(func() {
			request := &replv1.GetManifestStatusRequest{ClusterId: base.ClusterID, ShardId: added.Shard.ID}
			tick := time.NewTicker(150 * time.Millisecond)
			defer tick.Stop()
			for ctx.Err() == nil {
				rpc, cancel := context.WithTimeout(ctx, time.Second)
				state, err := admin.GetManifestStatus(rpc, request, grpc.WaitForReady(true))
				cancel()
				if err == nil && state.NodeId == added.Node.ID && state.TopologyRevision == layout && len(state.Replicas) == 1 {
					r := state.Replicas[0]
					if r.ShardId == added.Shard.ID && r.Ready && !r.Joint && len(r.CommittedVoters) == len(next.replicas) &&
						!slices.ContainsFunc(next.replicas, func(peer replica) bool { return !slices.Contains(r.CommittedVoters, peer.nodeID) }) {
						serving.Store(r.LeaderId == added.Node.ID)
						s.shards[i].expanded.Store(next)
						watchLeader(ctx, healthpb.NewHealthClient(conn), added.Shard.ID, serving)
						return
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				}
			}
		})
	}
	return nil
}
