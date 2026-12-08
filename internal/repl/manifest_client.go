package repl

import (
	"context"
	"errors"
	"fmt"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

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
