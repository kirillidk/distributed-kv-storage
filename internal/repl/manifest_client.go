package repl

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func ApplyColumn(ctx context.Context, current, desired *manifest.Manifest, token string, batch uint32, report func(string)) error {
	if token == "" {
		return errors.New("set REPL_MANIFEST_TOKEN to apply a manifest")
	}
	plan, err := manifest.ColumnAddition(current, desired)
	if err != nil {
		return err
	}
	if batch == 0 {
		batch = 1
	}
	if batch > 16 {
		return errors.New("batch-size must be at most 16")
	}
	data, err := desired.ExpandedYAML()
	if err != nil {
		return err
	}
	tmpDir, err := os.MkdirTemp("", "repl-column-")
	if err != nil {
		return err
	}
	path := filepath.Join(tmpDir, "with-d.yaml")
	if err := os.WriteFile(path, data, 0600); err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(executable, "--learner", "--manifest", path, "--node-id", plan.Node.ID)
	cmd.Env = append(os.Environ(), ManifestTokenEnv+"="+token)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start learner %q: %w", plan.Node.ID, err)
	}
	completed := 0
	for start := 0; start < len(plan.Added); start += int(batch) {
		end := min(start+int(batch), len(plan.Added))
		for _, added := range plan.Added[start:end] {
			if err := applyShardJoin(ctx, current, desired, plan.Node.ID, added, token, report); err != nil {
				return err
			}
			completed++
			if report != nil {
				report(fmt.Sprintf("column=%s progress=%d/%d", plan.Column, completed, len(plan.Added)))
			}
		}
	}
	return nil
}

func applyShardJoin(ctx context.Context, current, desired *manifest.Manifest, learnerID string, added manifest.AddedReplica, token string, report func(string)) error {
	shard := added.Shard
	var leader replv1.ReplAdminServiceClient
	for _, replica := range shard.Replicas {
		node, _ := current.FindNode(replica.NodeID)
		conn, err := grpc.NewClient(node.Repl.ConnectAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			continue
		}
		client := replv1.NewReplAdminServiceClient(conn)
		status, err := client.GetManifestStatus(ctx, &replv1.GetManifestStatusRequest{ClusterId: current.ClusterID, ShardId: shard.ID})
		if err == nil && len(status.Replicas) == 1 && status.Replicas[0].LeaderId == replica.NodeID {
			leader = client
			defer conn.Close()
			break
		}
		_ = conn.Close()
	}
	if leader == nil {
		return fmt.Errorf("no leader for shard %q", shard.ID)
	}
	var err error
	var signed context.Context
	targetNode, _ := desired.FindNode(learnerID)
	request := &replv1.JoinShardRequest{ClusterId: current.ClusterID, ShardId: shard.ID,
		OperationId: current.Revision() + ":" + shard.ID + ":" + learnerID, Revision: desired.Revision(), NodeId: learnerID,
		ReplAddress: targetNode.Repl.ConnectAddr, SourceVoters: make([]string, 0, len(shard.Replicas)),
		SourceNodeIds: make([]string, 0, len(shard.Replicas)), SourceReplAddresses: make([]string, 0, len(shard.Replicas)),
		EngineAddress: added.Replica.Engine.ConnectAddr, DataDir: added.Replica.DataDir, EngineCommand: slices.Clone(added.Replica.Engine.Command)}
	for _, replica := range shard.Replicas {
		request.SourceVoters = append(request.SourceVoters, replica.NodeID)
		node, _ := current.FindNode(replica.NodeID)
		request.SourceNodeIds = append(request.SourceNodeIds, replica.NodeID)
		request.SourceReplAddresses = append(request.SourceReplAddresses, node.Repl.ConnectAddr)
	}
	var response *replv1.JoinShardResponse
	for {
		signed, signErr := signedManifestContext(ctx, token, replv1.ReplAdminService_JoinShard_FullMethodName, request)
		if signErr != nil {
			return signErr
		}
		response, err = leader.JoinShard(signed, request)
		if err == nil {
			break
		}
		if status.Code(err) != codes.Unavailable && status.Code(err) != codes.DeadlineExceeded {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	if report != nil {
		report(fmt.Sprintf("shard=%s phase=%s", shard.ID, response.Phase.String()))
	}
	for {
		if response.Phase == replv1.JoinPhase_JOIN_PHASE_COMPLETED {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
		statusReq := &replv1.GetJoinStatusRequest{ClusterId: current.ClusterID, ShardId: shard.ID, OperationId: request.OperationId, NodeId: learnerID}
		signed, err = signedManifestContext(ctx, token, replv1.ReplAdminService_GetJoinStatus_FullMethodName, statusReq)
		if err != nil {
			return err
		}
		response, err = leader.GetJoinStatus(signed, statusReq)
		if err != nil {
			return err
		}
		if report != nil {
			report(fmt.Sprintf("shard=%s phase=%s", shard.ID, response.Phase.String()))
		}
		if response.Phase == replv1.JoinPhase_JOIN_PHASE_FAILED {
			return errors.New(response.Reason)
		}
	}
}

// ApplyManifest submits a revision to the coordinator and reports its durable progress.
// The coordinator continues when the CLI disconnects.
func ApplyManifest(ctx context.Context, current, desired *manifest.Manifest, token string, batch uint32, report func(*replv1.ManifestOperation)) error {
	if token == "" {
		return errors.New("set REPL_MANIFEST_TOKEN to apply a manifest")
	}
	node, err := current.FindNode(current.Coordinator())
	if err != nil {
		return err
	}
	data, err := desired.ExpandedYAML()
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(node.Repl.ConnectAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	client := replv1.NewReplAdminServiceClient(conn)
	getStatus := func() (*replv1.GetManifestStatusResponse, error) {
		rpc, cancel := context.WithTimeout(ctx, manifestRPCDeadline)
		defer cancel()
		return client.GetManifestStatus(rpc, &replv1.GetManifestStatusRequest{ClusterId: current.ClusterID})
	}
	var before *replv1.GetManifestStatusResponse
	err = pollRollout(ctx, func() (bool, error) {
		var err error
		before, err = getStatus()
		return !manifestConnectionError(err), err
	})
	if err != nil {
		return fmt.Errorf("read manifest state from %q: %w", node.ID, err)
	}
	if before.NodeId != node.ID || before.TopologyRevision != current.TopologyRevision() {
		return fmt.Errorf("coordinator %q has different manifest topology", node.ID)
	}
	request := &replv1.ApplyManifestRequest{
		ClusterId: current.ClusterID, ExpectedRevision: current.Revision(), DesiredManifest: data, BatchSize: batch,
		ExpectedGeneration: before.GetOperation().GetGeneration(),
	}
	var accepted *replv1.ApplyManifestResponse
	err = pollRollout(ctx, func() (bool, error) {
		rpc, cancel := context.WithTimeout(ctx, manifestRPCDeadline)
		defer cancel()
		signed, err := signedManifestContext(rpc, token, replv1.ReplAdminService_ApplyManifest_FullMethodName, request)
		if err != nil {
			return true, err
		}
		accepted, err = client.ApplyManifest(signed, request)
		return !manifestConnectionError(err), err
	})
	if err != nil {
		return fmt.Errorf("apply manifest on %q: %w", node.ID, err)
	}
	op := accepted.GetOperation()
	if op == nil || op.Revision != desired.Revision() {
		return errors.New("coordinator did not accept the requested revision")
	}
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var previous *replv1.ManifestOperation
	for {
		if !proto.Equal(previous, op) && report != nil {
			report(op)
		}
		switch op.Phase {
		case replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_COMPLETED:
			return nil
		case replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_FAILED:
			return fmt.Errorf("revision %s failed on shard %q, node %q: %s", op.Revision, op.FailedShardId, op.FailedNodeId, op.Error)
		}
		previous = op
		for {
			select {
			case <-ctx.Done():
				return fmt.Errorf("waiting for revision %s: %w", op.Revision, ctx.Err())
			case <-ticker.C:
			}
			state, err := getStatus()
			if err != nil {
				if manifestConnectionError(err) {
					continue
				}
				return err
			}
			if state.CurrentRevision == op.Revision && state.GetOperation().GetRevision() != op.Revision {
				return nil
			}
			if state.GetOperation().GetRevision() != op.Revision || state.GetOperation().GetGeneration() != op.Generation {
				return errors.New("coordinator no longer reports the accepted manifest operation")
			}
			op = state.Operation
			break
		}
	}
}

func manifestConnectionError(err error) bool {
	code := status.Code(err)
	return code == codes.Unavailable || code == codes.DeadlineExceeded
}
