package repl

import (
	"context"
	"net"
	"slices"
	"strings"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *replAdminServer) JoinShard(ctx context.Context, in *replv1.JoinShardRequest) (*replv1.JoinShardResponse, error) {
	a := s.updates
	if a == nil {
		return nil, status.Error(codes.FailedPrecondition, "join is unavailable")
	}
	if err := manifestauth.Verify(ctx, a.token, replv1.ReplAdminService_JoinShard_FullMethodName, in); err != nil {
		return nil, err
	}
	if err := validateJoinRequest(a, in); err != nil {
		return nil, err
	}
	replica, err := a.services.lookup(in.ClusterId, in.ShardId)
	if err != nil {
		return nil, err
	}
	if replica.raft.status().Role != leader {
		state := replica.raft.status()
		return nil, status.Errorf(codes.Unavailable, "shard leader is %q", state.LeaderID)
	}
	response, err := replica.raft.beginJoin(a.ctx, in)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return response, nil
}

func (s *replAdminServer) GetJoinStatus(ctx context.Context, in *replv1.GetJoinStatusRequest) (*replv1.GetJoinStatusResponse, error) {
	a := s.updates
	if a == nil {
		return nil, status.Error(codes.FailedPrecondition, "join is unavailable")
	}
	if err := manifestauth.Verify(ctx, a.token, replv1.ReplAdminService_GetJoinStatus_FullMethodName, in); err != nil {
		return nil, err
	}
	if in.ClusterId != a.topology.ClusterID {
		return nil, status.Error(codes.FailedPrecondition, "cluster_id does not match this cluster")
	}
	replica, err := a.services.lookup(in.ClusterId, in.ShardId)
	if err != nil {
		return nil, err
	}
	if in.NodeId == "" || in.OperationId == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id and operation_id are required")
	}
	response, err := replica.raft.joinStatus(ctx, in.OperationId, in.NodeId, nil)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	if response != nil {
		return &replv1.GetJoinStatusResponse{
			OperationId: response.OperationId, Phase: response.Phase, Target: response.Target,
			CatchupIndex: response.CatchupIndex, CatchupOffset: response.CatchupOffset,
			LeaderId: response.LeaderId, Reason: response.Reason,
		}, nil
	}
	return nil, status.Error(codes.NotFound, "join operation is not known")
}

func validateJoinRequest(a *manifestAdmin, in *replv1.JoinShardRequest) error {
	if in == nil || in.ClusterId != a.topology.ClusterID || in.ShardId == "" || in.OperationId == "" ||
		in.NodeId == "" || in.Revision == "" || !joinCommandCompatible(in) {
		return status.Error(codes.InvalidArgument, "invalid join request")
	}
	if _, _, err := net.SplitHostPort(in.ReplAddress); err != nil {
		return status.Errorf(codes.InvalidArgument, "invalid learner repl address: %v", err)
	}
	if _, _, err := net.SplitHostPort(in.EngineAddress); err != nil {
		return status.Errorf(codes.InvalidArgument, "invalid learner engine address: %v", err)
	}
	if len(in.SourceVoters) == 0 || len(in.SourceNodeIds) != len(in.SourceReplAddresses) || len(in.SourceNodeIds) == 0 {
		return status.Error(codes.InvalidArgument, "source voters and checked peer addresses are required")
	}
	for _, address := range in.SourceReplAddresses {
		if _, _, err := net.SplitHostPort(address); err != nil {
			return status.Errorf(codes.InvalidArgument, "invalid source repl address: %v", err)
		}
	}
	if !slices.Equal(sortedVoters(in.SourceVoters), slices.Clone(in.SourceVoters)) {
		return status.Error(codes.InvalidArgument, "source_voters must be sorted and unique")
	}
	if len(slices.Compact(slices.Clone(in.SourceVoters))) != len(in.SourceVoters) {
		return status.Error(codes.InvalidArgument, "source_voters must be sorted and unique")
	}
	seen := make(map[string]bool, len(in.SourceNodeIds))
	for i, id := range in.SourceNodeIds {
		if strings.TrimSpace(id) == "" || !slices.Contains(in.SourceVoters, id) || id == in.NodeId || i >= len(in.SourceReplAddresses) {
			return status.Error(codes.InvalidArgument, "source peer list does not match source voters")
		}
		if seen[id] {
			return status.Error(codes.InvalidArgument, "source peer list contains duplicate node IDs")
		}
		seen[id] = true
	}
	if len(seen) != len(in.SourceVoters) {
		return status.Error(codes.InvalidArgument, "source peer list must contain every source voter")
	}
	return nil
}
