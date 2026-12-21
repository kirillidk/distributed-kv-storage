package repl

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

const joinPoll = 75 * time.Millisecond

type joinOperation struct {
	mu       sync.Mutex
	request  *replv1.JoinShardRequest
	response replv1.JoinShardResponse
	client   replv1.ReplAdminServiceClient
	ctx      context.Context
}

func (r *raftNode) joinStatus(operation string) (*replv1.JoinShardResponse, bool) {
	r.mu.Lock()
	op := r.join
	r.mu.Unlock()
	if op == nil {
		return nil, false
	}
	op.mu.Lock()
	defer op.mu.Unlock()
	if operation != "" && op.response.OperationId != operation {
		return nil, false
	}
	return proto.Clone(&op.response).(*replv1.JoinShardResponse), true
}

func (r *raftNode) beginJoin(ctx context.Context, request *replv1.JoinShardRequest) (*replv1.JoinShardResponse, error) {
	if request == nil || request.OperationId == "" || request.NodeId == "" || request.ReplAddress == "" {
		return nil, errors.New("join requires operation_id, node_id and repl_address")
	}
	if _, _, err := net.SplitHostPort(request.ReplAddress); err != nil {
		return nil, fmt.Errorf("invalid learner repl address: %w", err)
	}
	r.mu.Lock()
	if r.committedConfig != nil && containsVoter(r.committedConfig, request.NodeId) {
		r.mu.Unlock()
		return &replv1.JoinShardResponse{OperationId: request.OperationId, Phase: replv1.JoinPhase_JOIN_PHASE_COMPLETED, LeaderId: r.id}, nil
	}
	if len(r.configuration.OldVoters) == 0 && containsVoter(r.configuration, request.NodeId) {
		r.mu.Unlock()
		return &replv1.JoinShardResponse{OperationId: request.OperationId, Phase: replv1.JoinPhase_JOIN_PHASE_COMPLETED, LeaderId: r.id}, nil
	}
	if r.join != nil {
		op := r.join
		r.mu.Unlock()
		op.mu.Lock()
		defer op.mu.Unlock()
		if op.request.OperationId == request.OperationId {
			return proto.Clone(&op.response).(*replv1.JoinShardResponse), nil
		}
		return nil, errors.New("another shard join is already in progress")
	}
	if !slices.Equal(sortedVoters(request.SourceVoters), sortedVoters(r.configuration.Voters)) || len(r.configuration.OldVoters) != 0 {
		r.mu.Unlock()
		return nil, errors.New("join source membership does not match the current stable configuration")
	}
	if r.role != leader || !r.quorumLocked(time.Now()) {
		r.mu.Unlock()
		return nil, errors.New("join requires a leader with a live quorum")
	}
	r.mu.Unlock()

	conn, err := grpc.NewClient(request.ReplAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, err
	}
	client := replv1.NewReplAdminServiceClient(conn)
	r.setPeerAddress(request.NodeId, request.ReplAddress)
	if err := r.addLearner(request.NodeId, raftv1.NewRaftServiceClient(conn), conn.Close); err != nil {
		_ = conn.Close()
		return nil, err
	}
	op := &joinOperation{
		request: proto.Clone(request).(*replv1.JoinShardRequest), client: client, ctx: ctx,
		response: replv1.JoinShardResponse{OperationId: request.OperationId, Phase: replv1.JoinPhase_JOIN_PHASE_LEARNER, LeaderId: r.id,
			Target: &replv1.JoinReplicaStatus{NodeId: request.NodeId}},
	}
	r.mu.Lock()
	if r.join != nil {
		r.mu.Unlock()
		_ = conn.Close()
		return nil, errors.New("another shard join is already in progress")
	}
	r.join = op
	r.mu.Unlock()
	go r.runJoin(op)
	return proto.Clone(&op.response).(*replv1.JoinShardResponse), nil
}

func (r *raftNode) updateJoin(phase replv1.JoinPhase, reason string, target *replv1.JoinReplicaStatus) {
	r.mu.Lock()
	op := r.join
	leaderID := r.leaderID
	r.mu.Unlock()
	if op == nil {
		return
	}
	op.mu.Lock()
	defer op.mu.Unlock()
	op.response.Phase = phase
	op.response.Reason = reason
	if target != nil {
		op.response.Target = proto.Clone(target).(*replv1.JoinReplicaStatus)
	}
	if leaderID != "" {
		op.response.LeaderId = leaderID
	}
}

func (r *raftNode) runJoin(op *joinOperation) {
	request := op.request
	fail := func(err error) {
		r.updateJoin(replv1.JoinPhase_JOIN_PHASE_FAILED, err.Error(), nil)
	}
	boundaryIndex, boundaryOffset := r.committed()
	r.updateJoin(replv1.JoinPhase_JOIN_PHASE_CATCHING_UP, "waiting for durable learner catch-up", nil)
	for {
		if op.ctx.Err() != nil {
			fail(op.ctx.Err())
			return
		}
		r.mu.Lock()
		valid := r.role == leader && r.hard.Term != 0 && r.peers[request.NodeId] != nil
		match := r.matchIndex[request.NodeId]
		r.replicateSoonLocked()
		r.mu.Unlock()
		if !valid {
			fail(errors.New("leader or learner transport changed during catch-up"))
			return
		}
		status, err := readJoinReplica(op.ctx, op.client, request.ClusterId, request.ShardId)
		if err == nil {
			target := status.GetReplicas()
			if len(target) == 1 {
				t := target[0]
				r.updateJoin(replv1.JoinPhase_JOIN_PHASE_CATCHING_UP, "waiting for committed offset", &replv1.JoinReplicaStatus{
					NodeId: request.NodeId, Ready: t.Ready, AppliedOffset: t.AppliedOffset, CommitOffset: t.CommitOffset, RaftIndex: match,
				})
				if match >= boundaryIndex && t.AppliedOffset >= boundaryOffset {
					break
				}
			}
		}
		select {
		case <-op.ctx.Done():
			fail(op.ctx.Err())
			return
		case <-time.After(joinPoll):
		}
	}
	r.mu.Lock()
	voters := append(slices.Clone(r.configuration.Voters), request.NodeId)
	r.mu.Unlock()
	if err := r.proposeJoint(op.ctx, voters); err != nil {
		fail(err)
		return
	}
	r.updateJoin(replv1.JoinPhase_JOIN_PHASE_JOINT, "joint configuration appended", nil)
	for {
		if op.ctx.Err() != nil {
			fail(op.ctx.Err())
			return
		}
		r.mu.Lock()
		jointCommitted := r.configIndex != 0 && r.configIndex <= r.hard.CommitIndex && len(r.configuration.OldVoters) != 0
		final := r.committedConfig != nil && containsVoter(r.committedConfig, request.NodeId) && len(r.committedConfig.OldVoters) == 0
		r.mu.Unlock()
		if final {
			r.updateJoin(replv1.JoinPhase_JOIN_PHASE_COMPLETED, "final configuration committed", nil)
			return
		}
		if jointCommitted {
			r.updateJoin(replv1.JoinPhase_JOIN_PHASE_FINAL, "joint configuration committed, waiting for final", nil)
		}
		select {
		case <-op.ctx.Done():
			fail(op.ctx.Err())
			return
		case <-time.After(joinPoll):
		}
	}
}

func readJoinReplica(ctx context.Context, client replv1.ReplAdminServiceClient, cluster, shard string) (*replv1.GetManifestStatusResponse, error) {
	rpc, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	return client.GetManifestStatus(rpc, &replv1.GetManifestStatusRequest{ClusterId: cluster, ShardId: shard})
}

func joinCommandCompatible(request *replv1.JoinShardRequest) bool {
	return request != nil && request.NodeId != "" && len(request.EngineCommand) > 0 &&
		strings.TrimSpace(request.EngineCommand[0]) != ""
}
