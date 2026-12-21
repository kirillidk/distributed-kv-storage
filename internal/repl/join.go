package repl

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

const joinPoll = 75 * time.Millisecond

// The operation and its response are guarded by raftNode.mu. RPCs run unlocked.
type joinOperation struct {
	request  *replv1.JoinShardRequest
	response *replv1.JoinShardResponse
	term     uint64
}

// A restarted leader has the actual membership in its WAL, but no cached
// operation. Report the current phase and check D itself before claiming success.
func (r *raftNode) joinStatus(ctx context.Context, operation, node string, retry *replv1.JoinShardRequest) (*replv1.JoinShardResponse, error) {
	r.mu.Lock()
	if op := r.join; op != nil {
		defer r.mu.Unlock()
		if op.request.OperationId != operation || op.request.NodeId != node {
			return nil, nil
		}
		if retry != nil && !proto.Equal(retry, op.request) {
			return nil, errors.New("join operation has different parameters")
		}
		return proto.Clone(op.response).(*replv1.JoinShardResponse), nil
	}
	if containsVoter(r.initialConfig, node) || !containsVoter(r.configuration, node) {
		r.mu.Unlock()
		return nil, nil
	}
	address := r.peerAddresses[node]
	if retry != nil && (address != retry.ReplAddress || !sameVoters(r.configuration.Voters, append(slices.Clone(retry.SourceVoters), node))) {
		r.mu.Unlock()
		return nil, errors.New("join target does not match recorded membership")
	}
	result := &replv1.JoinShardResponse{OperationId: operation, LeaderId: r.leaderID,
		Phase: replv1.JoinPhase_JOIN_PHASE_JOINT, Target: &replv1.JoinReplicaStatus{NodeId: node, RaftIndex: r.matchIndex[node]}}
	final := r.finalMemberLocked(node)
	if containsVoter(r.committedConfig, node) {
		result.Phase = replv1.JoinPhase_JOIN_PHASE_FINAL
	}
	r.mu.Unlock()
	if !final {
		return result, nil
	}
	result.Reason = "waiting for target readiness"
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	target, err := r.readJoinReplica(ctx, replv1.NewReplAdminServiceClient(conn), node)
	if err != nil {
		result.Reason = err.Error()
		return result, nil
	}
	target.RaftIndex = result.Target.RaftIndex
	result.Target = target
	if target.Ready {
		result.Phase, result.Reason = replv1.JoinPhase_JOIN_PHASE_COMPLETED, "final configuration committed"
	}
	return result, nil
}

func (r *raftNode) finalMemberLocked(id string) bool {
	return len(r.committedConfig.OldVoters) == 0 && containsVoter(r.committedConfig, id)
}

func (r *raftNode) beginJoin(ctx context.Context, request *replv1.JoinShardRequest) (*replv1.JoinShardResponse, error) {
	if response, err := r.joinStatus(ctx, request.OperationId, request.NodeId, request); response != nil || err != nil {
		return response, err
	}
	conn, err := grpc.NewClient(request.ReplAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, err
	}
	client := replv1.NewReplAdminServiceClient(conn)
	// Check the endpoint before giving it a copy of the WAL.
	target, err := r.readJoinReplica(ctx, client, request.NodeId)
	if err != nil || target.Ready {
		_ = conn.Close()
		if err != nil {
			return nil, err
		}
		return nil, errors.New("join target already serves clients")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.join != nil {
		_ = conn.Close()
		if proto.Equal(r.join.request, request) {
			return proto.Clone(r.join.response).(*replv1.JoinShardResponse), nil
		}
		return nil, errors.New("another shard join is already in progress")
	}
	if !sameVoters(request.SourceVoters, r.configuration.Voters) || len(r.configuration.OldVoters) != 0 || r.configIndex != r.committedConfigIndex {
		_ = conn.Close()
		return nil, errors.New("join source membership does not match the current stable configuration")
	}
	for i, id := range request.SourceNodeIds {
		if r.peerAddresses[id] != request.SourceReplAddresses[i] {
			_ = conn.Close()
			return nil, fmt.Errorf("source address does not match peer %q", id)
		}
	}
	if r.role != leader || !r.quorumLocked(time.Now()) {
		_ = conn.Close()
		return nil, errors.New("join requires a leader with a live quorum")
	}
	if err := r.addLearnerLocked(request.NodeId, raftv1.NewRaftServiceClient(conn), conn.Close); err != nil {
		_ = conn.Close()
		return nil, err
	}
	r.peerAddresses[request.NodeId] = request.ReplAddress
	op := &joinOperation{
		request: proto.Clone(request).(*replv1.JoinShardRequest), term: r.hard.Term,
		response: &replv1.JoinShardResponse{OperationId: request.OperationId, Phase: replv1.JoinPhase_JOIN_PHASE_LEARNER, LeaderId: r.id,
			CatchupIndex: r.hard.CommitIndex, CatchupOffset: r.commitOffset, Target: target},
	}
	r.join = op
	r.workers.Go(func() { r.runJoin(ctx, op, client) })
	return proto.Clone(op.response).(*replv1.JoinShardResponse), nil
}

func (r *raftNode) runJoin(ctx context.Context, op *joinOperation, client replv1.ReplAdminServiceClient) {
	node, response := op.request.NodeId, op.response
	ticker := time.NewTicker(joinPoll)
	defer ticker.Stop()
	for {
		target, err := r.readJoinReplica(ctx, client, node)
		r.mu.Lock()
		if ctx.Err() != nil || r.stopped || r.role != leader || r.hard.Term != op.term {
			response.Phase, response.Reason = replv1.JoinPhase_JOIN_PHASE_FAILED, "shard leadership changed, retry on current leader"
			response.LeaderId = r.leaderID
			r.mu.Unlock()
			return
		}
		if err == nil {
			target.RaftIndex = r.matchIndex[node]
			response.Target = target
		}
		propose := false
		switch {
		case r.finalMemberLocked(node):
			response.Phase, response.Reason = replv1.JoinPhase_JOIN_PHASE_FINAL, "waiting for target readiness"
			if err == nil && target.Ready && target.AppliedOffset >= response.CatchupOffset {
				response.Phase, response.Reason = replv1.JoinPhase_JOIN_PHASE_COMPLETED, "final configuration committed"
				r.mu.Unlock()
				return
			}
		case containsVoter(r.committedConfig, node):
			response.Phase, response.Reason = replv1.JoinPhase_JOIN_PHASE_FINAL, "joint configuration committed, waiting for final"
		case containsVoter(r.configuration, node):
			response.Phase, response.Reason = replv1.JoinPhase_JOIN_PHASE_JOINT, "joint configuration appended"
		default:
			response.Phase, response.Reason = replv1.JoinPhase_JOIN_PHASE_CATCHING_UP, "waiting for durable learner catch-up"
			ack := r.recentAcks[node]
			propose = err == nil && ack.membershipVersion == membershipVersion && time.Since(ack.at) < r.timing.electionMin &&
				ack.commitIndex >= response.CatchupIndex && target.AppliedOffset >= response.CatchupOffset
		}
		if err != nil {
			response.Reason = err.Error()
		}
		if propose {
			voters := append(slices.Clone(op.request.SourceVoters), node)
			if err := r.proposeJointLocked(ctx, voters); err != nil {
				response.Phase, response.Reason = replv1.JoinPhase_JOIN_PHASE_FAILED, err.Error()
				r.mu.Unlock()
				return
			}
			response.Phase, response.Reason = replv1.JoinPhase_JOIN_PHASE_JOINT, "joint configuration appended"
		}
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (r *raftNode) readJoinReplica(ctx context.Context, client replv1.ReplAdminServiceClient, node string) (*replv1.JoinReplicaStatus, error) {
	rpc, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	status, err := client.GetManifestStatus(rpc, &replv1.GetManifestStatusRequest{ClusterId: r.clusterID, ShardId: r.shardID})
	if err != nil {
		return nil, err
	}
	if status.NodeId != node || len(status.Replicas) != 1 || status.Replicas[0].ShardId != r.shardID {
		return nil, fmt.Errorf("expected join target %q for shard %q, got node %q", node, r.shardID, status.NodeId)
	}
	t := status.Replicas[0]
	return &replv1.JoinReplicaStatus{NodeId: node, Ready: t.Ready, AppliedOffset: t.AppliedOffset, CommitOffset: t.CommitOffset, Error: t.Error}, nil
}

func joinCommandCompatible(request *replv1.JoinShardRequest) bool {
	return request != nil && request.NodeId != "" && len(request.EngineCommand) > 0 &&
		strings.TrimSpace(request.EngineCommand[0]) != ""
}
