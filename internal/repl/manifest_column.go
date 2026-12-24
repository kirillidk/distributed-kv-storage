package repl

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// The approved file only describes the candidate. The local log determines
// when a node can report that layout and accept subsequent build updates.
func (a *manifestAdmin) activeLayout() string {
	if a.state == nil {
		return a.layout
	}
	a.state.mu.Lock()
	plan := a.state.column
	a.state.mu.Unlock()
	if plan == nil {
		return a.layout
	}
	for _, added := range plan.Added {
		replica := a.services.replicas[added.Shard.ID]
		if replica == nil {
			continue
		}
		r := replica.raft
		r.mu.Lock()
		final := r.finalMemberLocked(added.Node.ID)
		r.mu.Unlock()
		if !final {
			return a.layout
		}
	}
	return plan.Desired.TopologyRevision()
}

func (a *manifestAdmin) runColumn(base manifest.Manifest, op manifestRollout) {
	plan, err := manifest.ColumnAddition(&base, &op.Desired)
	if err != nil {
		a.saveProgress(op, manifest.EngineChange{}, err)
		return
	}
	clients := make(map[string]replv1.ReplAdminServiceClient)
	for _, node := range op.Desired.Nodes {
		conn, err := grpc.NewClient(node.Repl.ConnectAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			a.saveProgress(op, manifest.EngineChange{NodeID: node.ID}, err)
			return
		}
		defer conn.Close()
		clients[node.ID] = replv1.NewReplAdminServiceClient(conn)
	}
	// Recheck all groups on resume, including those previously marked complete.
	for start := 0; start < len(plan.Added); start += op.BatchSize {
		end := min(start+op.BatchSize, len(plan.Added))
		ctx, cancel := context.WithTimeout(a.ctx, rolloutNoProgress)
		var failed manifest.EngineChange
		err := pollRollout(ctx, func() (bool, error) {
			changed, done := false, true
			phases := maps.Clone(op.ShardJoins)
			for _, added := range plan.Added[start:end] {
				shard := added.Shard.ID
				phase, err := a.columnStep(ctx, clients, plan, added)
				if err != nil {
					failed.ShardID, failed.NodeID = shard, added.Node.ID
					return false, err
				}
				if phase != replv1.JoinPhase_JOIN_PHASE_COMPLETED {
					done = false
					failed.ShardID, failed.NodeID = shard, added.Node.ID
				}
				if phases[shard] != phase {
					changed = true
					phases[shard] = phase
				}
			}
			if changed || done {
				op.ShardJoins = phases
				if done {
					op.Completed = max(op.Completed, end)
				}
				if !a.saveProgress(op, manifest.EngineChange{}, nil) {
					return true, context.Canceled
				}
			}
			return done, nil
		})
		cancel()
		if err != nil {
			a.saveProgress(op, failed, err)
			return
		}
	}
}

func (a *manifestAdmin) columnStep(ctx context.Context, clients map[string]replv1.ReplAdminServiceClient, plan *manifest.ColumnAdditionPlan, added manifest.AddedReplica) (replv1.JoinPhase, error) {
	rpc, cancel := context.WithTimeout(ctx, manifestRPCDeadline)
	defer cancel()
	shard, node := added.Shard, added.Node
	query := &replv1.GetManifestStatusRequest{ClusterId: plan.Current.ClusterID, ShardId: shard.ID}
	target, err := clients[node.ID].GetManifestStatus(rpc, query)
	if err != nil {
		return 0, err
	}
	if target.NodeId != node.ID || target.TopologyRevision != plan.Desired.TopologyRevision() || len(target.Replicas) != 1 ||
		target.Replicas[0].ShardId != shard.ID || target.Replicas[0].EngineRevision != added.Replica.Engine.Revision() {
		return 0, errors.New("learner does not match desired manifest")
	}
	req := &replv1.JoinShardRequest{ClusterId: query.ClusterId, ShardId: shard.ID, Revision: plan.Desired.Revision(),
		OperationId: plan.Desired.Revision() + ":" + shard.ID + ":" + node.ID, NodeId: node.ID, ReplAddress: node.Repl.ConnectAddr,
		EngineAddress: added.Replica.Engine.ConnectAddr, DataDir: added.Replica.DataDir, EngineCommand: added.Replica.Engine.Command}
	for _, replica := range shard.Replicas {
		peer, _ := plan.Current.FindNode(replica.NodeID)
		req.SourceVoters = append(req.SourceVoters, peer.ID)
		req.SourceNodeIds = append(req.SourceNodeIds, peer.ID)
		req.SourceReplAddresses = append(req.SourceReplAddresses, peer.Repl.ConnectAddr)
	}
	voters := append(slices.Clone(req.SourceVoters), node.ID)
	for _, id := range voters {
		state, err := clients[id].GetManifestStatus(rpc, query)
		if err != nil || state.NodeId != id || len(state.Replicas) != 1 {
			continue
		}
		leader := state.Replicas[0]
		if leader.LeaderId != id || !leader.HasQuorum {
			continue
		}
		d := target.Replicas[0]
		if !leader.Joint && sameVoters(leader.CommittedVoters, voters) {
			if d.Ready && !d.Joint && sameVoters(d.CommittedVoters, voters) {
				return replv1.JoinPhase_JOIN_PHASE_COMPLETED, nil
			}
			return replv1.JoinPhase_JOIN_PHASE_FINAL, nil
		}
		// Re-submit the same intent to the actual leader. This also recovers
		// progress if the coordinator lost its response or the term changed.
		signed, err := manifestauth.Sign(rpc, a.token, replv1.ReplAdminService_JoinShard_FullMethodName, req)
		if err != nil {
			return 0, err
		}
		result, err := clients[id].JoinShard(signed, req)
		if err != nil {
			return 0, err
		}
		if result.Phase == replv1.JoinPhase_JOIN_PHASE_FAILED {
			return 0, fmt.Errorf("join %s: %s", shard.ID, result.Reason)
		}
		if result.Phase == replv1.JoinPhase_JOIN_PHASE_COMPLETED {
			return replv1.JoinPhase_JOIN_PHASE_FINAL, nil
		}
		return result.Phase, nil
	}
	return 0, status.Errorf(codes.Unavailable, "no writable leader for %s", shard.ID)
}
