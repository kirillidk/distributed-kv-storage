package repl

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	rolloutNoProgress = 30 * time.Second
	rolloutPoll       = 100 * time.Millisecond
)

func (a *manifestAdmin) runRollout(base manifest.Manifest, op manifestRollout) {
	defer func() {
		a.state.mu.Lock()
		a.running = false
		// Apply may have retried the operation while its previous worker exited.
		if a.state.storageErr == nil {
			a.startLocked()
		}
		a.state.mu.Unlock()
	}()
	if len(op.ShardJoins) > 0 {
		a.runColumn(base, op)
		return
	}
	changes, err := manifest.Plan(&base, &op.Desired)
	if err != nil || len(changes) != op.Total || op.Completed < 0 || op.Completed > op.Total || op.BatchSize < 1 || op.BatchSize > maxManifestBatch {
		a.saveProgress(op, manifest.EngineChange{}, fmt.Errorf("invalid saved manifest operation: %v", err))
		return
	}
	peers := rolloutPeers{admin: a, clients: make(map[string]replv1.ReplAdminServiceClient), voters: make(map[string][]string)}
	for _, shard := range base.Shards {
		for _, replica := range shard.Replicas {
			peers.voters[shard.ID] = append(peers.voters[shard.ID], replica.NodeID)
		}
	}
	for _, node := range base.Nodes {
		conn, err := grpc.NewClient(node.Repl.ConnectAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			a.saveProgress(op, manifest.EngineChange{NodeID: node.ID}, err)
			return
		}
		defer conn.Close()
		peers.clients[node.ID] = replv1.NewReplAdminServiceClient(conn)
	}
	// After a coordinator restart, verify earlier targets against the live
	// processes before scheduling the next batch.
	for _, change := range changes[:op.Completed] {
		if change.Restart() {
			if err := peers.waitReady(a.ctx, change, op.Generation, change.Desired.Revision()); err != nil {
				a.saveProgress(op, change, err)
				return
			}
		}
	}
	for op.Completed < len(changes) && a.ctx.Err() == nil {
		start := op.Completed
		end := batchEnd(changes, start, op.BatchSize)
		var workers sync.WaitGroup
		failures := make([]error, end-start)
		for i, change := range changes[start:end] {
			workers.Go(func() { failures[i] = peers.update(a.ctx, op.Generation, change) })
		}
		workers.Wait()
		for i, err := range failures {
			if err != nil {
				a.saveProgress(op, changes[start+i], err)
				return
			}
		}
		op.Completed = end
		if !a.saveProgress(op, manifest.EngineChange{}, nil) {
			return
		}
	}
}

func batchEnd(changes []manifest.EngineChange, start, limit int) int {
	shards := make(map[string]bool, limit)
	end := start
	for end < len(changes) && end-start < limit {
		shard := changes[end].ShardID
		if shards[shard] {
			break
		}
		shards[shard] = true
		end++
	}
	return end
}

func (a *manifestAdmin) saveProgress(op manifestRollout, failed manifest.EngineChange, cause error) bool {
	a.state.mu.Lock()
	defer a.state.mu.Unlock()
	if a.ctx.Err() != nil {
		return false // Leave the running operation available for restart.
	}
	next := a.state.data
	switch {
	case cause != nil:
		op.Phase = replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_FAILED
		op.FailedShardID, op.FailedNodeID, op.Error = failed.ShardID, failed.NodeID, cause.Error()
	case op.Completed == op.Total:
		op.Phase = replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_COMPLETED
		next.Current = op.Desired
	}
	next.Rollout = &op
	if err := a.state.saveLocked(next); err != nil {
		a.logger.Error("manifest rollout could not save progress", "error", err)
		return false
	}
	if cause != nil {
		a.logger.Error("manifest rollout failed", "revision", op.Revision, "shard_id", failed.ShardID, "node_id", failed.NodeID, "error", cause)
	} else if op.Completed == op.Total {
		a.logger.Info("manifest rollout completed", "revision", op.Revision, "updated_replicas", op.Total)
	}
	return cause == nil
}

type rolloutPeers struct {
	admin   *manifestAdmin
	clients map[string]replv1.ReplAdminServiceClient
	voters  map[string][]string
}

func (p rolloutPeers) replica(ctx context.Context, node, shard string) (*replv1.ManifestReplicaStatus, error) {
	rpc, cancel := context.WithTimeout(ctx, manifestRPCDeadline)
	defer cancel()
	reply, err := p.clients[node].GetManifestStatus(rpc, &replv1.GetManifestStatusRequest{
		ClusterId: p.admin.topology.ClusterID, ShardId: shard,
	})
	if err != nil {
		return nil, err
	}
	if reply.NodeId != node || reply.TopologyRevision != p.admin.activeLayout() || len(reply.Replicas) != 1 || reply.Replicas[0].ShardId != shard {
		return nil, status.Error(codes.FailedPrecondition, "remote replica has different manifest topology")
	}
	return reply.Replicas[0], nil
}

func (p rolloutPeers) update(ctx context.Context, generation uint64, change manifest.EngineChange) error {
	request := &replv1.ReplaceEngineRequest{
		ClusterId: p.admin.topology.ClusterID, NodeId: change.NodeID, ShardId: change.ShardID,
		TopologyRevision: p.admin.activeLayout(), Generation: generation, ExpectedEngineRevision: change.Current.Revision(),
		Command: change.Desired.Command, RestartDelayNanos: int64(change.Desired.RestartDelay.Duration),
		ShutdownTimeoutNanos: int64(change.Desired.ShutdownTimeout.Duration),
	}
	target := change.Desired.Revision()
	stepCtx, cancel := context.WithTimeout(ctx, rolloutNoProgress)
	defer cancel()
	err := pollRollout(stepCtx, func() (bool, error) {
		engine, err := p.replica(stepCtx, change.NodeID, change.ShardID)
		if err != nil {
			return false, err
		}
		if engine.Generation == generation && engine.EngineRevision == target {
			return true, nil
		}
		if engine.Generation >= generation || engine.EngineRevision != request.ExpectedEngineRevision {
			return false, status.Error(codes.FailedPrecondition, "replica settings differ from the accepted plan")
		}
		if change.Restart() {
			leader, successor, err := p.writableShard(stepCtx, change)
			if err != nil {
				return false, err
			}
			request.RecoveryOffset = max(request.RecoveryOffset, leader.CommitOffset)
			if successor != "" {
				if err := p.transfer(stepCtx, change, successor, leader.Term); err != nil {
					return false, err
				}
				return false, nil
			}
			if leader.AppliedOffset < request.RecoveryOffset {
				return false, status.Error(codes.Unavailable, "leader has not applied the rollout boundary")
			}
			request.LeaderId, request.LeaderTerm = leader.LeaderId, leader.Term
		}
		rpc, stop := context.WithTimeout(stepCtx, manifestRPCDeadline)
		defer stop()
		signed, err := manifestauth.Sign(rpc, p.admin.token, replv1.ReplAdminService_ReplaceEngine_FullMethodName, request)
		if err != nil {
			return false, err
		}
		_, err = p.clients[change.NodeID].ReplaceEngine(signed, request)
		return err == nil, err
	})
	if err != nil || !change.Restart() {
		return err
	}
	if err := p.waitReady(ctx, change, generation, target); err != nil {
		return err
	}
	check, stop := context.WithTimeout(ctx, rolloutNoProgress)
	defer stop()
	return pollRollout(check, func() (bool, error) {
		_, _, err := p.writableShard(check, manifest.EngineChange{ShardID: change.ShardID})
		return err == nil, err
	})
}

func (p rolloutPeers) writableShard(ctx context.Context, change manifest.EngineChange) (*replv1.ManifestReplicaStatus, string, error) {
	members := p.voters[change.ShardID]
	var workers sync.WaitGroup
	states := make([]*replv1.ManifestReplicaStatus, len(members))
	errs := make([]error, len(members))
	for i, node := range members {
		workers.Go(func() { states[i], errs[i] = p.replica(ctx, node, change.ShardID) })
	}
	workers.Wait()
	var term uint64
	for i, state := range states {
		if status.Code(errs[i]) == codes.FailedPrecondition {
			return nil, "", errs[i]
		}
		term = max(term, state.GetTerm())
	}
	for i, state := range states {
		if state.GetTerm() != term || state.GetLeaderId() != members[i] || !state.GetHasQuorum() || !state.GetReady() {
			continue
		}
		current, err := p.replica(ctx, members[i], change.ShardID)
		if err != nil {
			return nil, "", err
		}
		if current.Term != term || current.LeaderId != members[i] || !current.HasQuorum || !current.Ready {
			break
		}
		if change.NodeID != members[i] || len(members) == 1 {
			return current, "", nil
		}
		for j, peer := range states {
			if i != j && peer.GetTerm() == term && peer.GetLeaderId() == members[i] && peer.GetReady() &&
				peer.GetAppliedOffset() >= peer.GetCommitOffset() {
				return current, members[j], nil
			}
		}
		return nil, "", status.Error(codes.Unavailable, "no ready follower can take leadership")
	}
	return nil, "", status.Error(codes.Unavailable, "shard has no ready leader with a live quorum")
}

func (p rolloutPeers) transfer(ctx context.Context, change manifest.EngineChange, successor string, term uint64) error {
	rpc, cancel := context.WithTimeout(ctx, manifestRPCDeadline)
	defer cancel()
	request := &replv1.TransferShardLeadershipRequest{
		ClusterId: p.admin.topology.ClusterID, NodeId: change.NodeID, ShardId: change.ShardID, SuccessorId: successor, Term: term,
	}
	signed, err := manifestauth.Sign(rpc, p.admin.token, replv1.ReplAdminService_TransferShardLeadership_FullMethodName, request)
	if err != nil {
		return err
	}
	_, err = p.clients[change.NodeID].TransferShardLeadership(signed, request)
	return err
}

func (p rolloutPeers) waitReady(ctx context.Context, change manifest.EngineChange, generation uint64, revision string) error {
	deadline := time.Now().Add(rolloutNoProgress)
	var largest, boundary uint64
	var lastError error
	ticker := time.NewTicker(rolloutPoll)
	defer ticker.Stop()
	for {
		replica, err := p.replica(ctx, change.NodeID, change.ShardID)
		if err != nil {
			lastError = err
		} else if replica.Generation == generation && replica.EngineRevision == revision {
			if replica.Ready && replica.AppliedOffset >= replica.RecoveryOffset {
				return nil
			}
			if replica.AppliedOffset > largest {
				largest = replica.AppliedOffset
				deadline = time.Now().Add(rolloutNoProgress)
			}
			boundary = replica.RecoveryOffset
			if replica.Error != "" {
				lastError = errors.New(replica.Error)
			}
		} else {
			return status.Error(codes.FailedPrecondition, "replica no longer has the expected engine revision")
		}
		if !time.Now().Before(deadline) {
			return errors.Join(fmt.Errorf("engine did not become ready (applied offset %d, required %d)", largest, boundary), lastError)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func pollRollout(ctx context.Context, check func() (bool, error)) error {
	ticker := time.NewTicker(rolloutPoll)
	defer ticker.Stop()
	var last error
	for {
		done, err := check()
		if done {
			return err
		}
		switch status.Code(err) {
		case codes.OK:
		case codes.Unavailable, codes.Aborted, codes.DeadlineExceeded:
			last = err
		default:
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), last)
		case <-ticker.C:
		}
	}
}
