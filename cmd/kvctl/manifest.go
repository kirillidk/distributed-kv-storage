package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const manifestRPCDeadline = 3 * time.Second

func reportManifest(out io.Writer, op *replv1.ManifestOperation) {
	phase := strings.ToLower(strings.TrimPrefix(op.Phase.String(), "MANIFEST_OPERATION_PHASE_"))
	if len(op.ShardJoins) > 0 {
		var joins []string
		for shard, step := range op.ShardJoins {
			joins = append(joins, shard+"="+strings.ToLower(strings.TrimPrefix(step.String(), "JOIN_PHASE_")))
		}
		sort.Strings(joins)
		fmt.Fprintf(out, "generation %d %s (%d/%d)  %s\n", op.Generation, phase, op.Completed, op.Total, strings.Join(joins, "  "))
		return
	}
	fmt.Fprintf(out, "generation %d %s (%d/%d)\n", op.Generation, phase, op.Completed, op.Total)
}

func confirmManifest(ctx context.Context, preview *replv1.PreviewManifestResponse, revision, approved string, in io.Reader, out io.Writer) (bool, error) {
	if preview.Diff == "" {
		_, err := fmt.Fprintln(out, "Already up to date. No changes.")
		return false, err
	}
	if approved != "" {
		if approved != manifest.Approval(preview.CurrentRevision, preview.Generation, revision) {
			return false, errors.New("manifest changed since confirmation, review the diff again")
		}
		return true, nil
	}
	switch preview.Pending.GetPhase() {
	case replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING:
		_, err := fmt.Fprintln(out, "Already running. Following progress.")
		return true, err
	case replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_FAILED:
		fmt.Fprintf(out, "Retrying failed update (%d/%d completed).\n", preview.Pending.Completed, preview.Pending.Total)
	}
	return manifest.Confirm(ctx, in, out, preview.Diff)
}

// applyDirect pins the submitted manifest to the coordinator snapshot shown
// in the preview. The coordinator continues when the CLI disconnects.
func applyDirect(ctx context.Context, desired *manifest.Manifest, node *manifest.Node, token, approved string, in io.Reader, out io.Writer) error {
	if token == "" {
		return errors.New("set REPL_MANIFEST_TOKEN to apply a manifest")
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
	previewReq := &replv1.PreviewManifestRequest{ClusterId: desired.ClusterID, DesiredManifest: data}
	rpc, cancel := context.WithTimeout(ctx, manifestRPCDeadline)
	defer cancel()
	signed, err := manifestauth.Sign(rpc, token, replv1.ReplAdminService_PreviewManifest_FullMethodName, previewReq)
	if err != nil {
		return err
	}
	preview, err := client.PreviewManifest(signed, previewReq)
	if err != nil {
		return fmt.Errorf("preview manifest on %q: %w", node.ID, err)
	}
	if preview.NodeId != node.ID || preview.CurrentRevision == "" {
		return fmt.Errorf("invalid preview from coordinator %q", node.ID)
	}
	revision := desired.Revision()
	if (preview.Diff == "") != (preview.CurrentRevision == revision) {
		return errors.New("coordinator returned an inconsistent manifest diff")
	}
	ok, err := confirmManifest(ctx, preview, revision, approved, in, out)
	if err != nil || !ok {
		return err
	}
	op := preview.Pending
	if op.GetPhase() != replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING {
		// Pin both fields to the preview, even if the user paused at the prompt.
		request := &replv1.ApplyManifestRequest{
			ClusterId: desired.ClusterID, ExpectedRevision: preview.CurrentRevision, DesiredManifest: data,
			ExpectedGeneration: preview.Generation,
		}
		var accepted *replv1.ApplyManifestResponse
		// The coordinator deduplicates retries by the target revision and
		// the expected revision/generation pair.
		for {
			rpc, cancel := context.WithTimeout(ctx, manifestRPCDeadline)
			signed, err := manifestauth.Sign(rpc, token, replv1.ReplAdminService_ApplyManifest_FullMethodName, request)
			if err == nil {
				accepted, err = client.ApplyManifest(signed, request)
			}
			cancel()
			if err == nil {
				break
			}
			if !manifestConnectionError(err) {
				return fmt.Errorf("apply manifest on %q: %w", node.ID, err)
			}
			select {
			case <-ctx.Done():
				return errors.Join(ctx.Err(), err)
			case <-time.After(100 * time.Millisecond):
			}
		}
		op = accepted.GetOperation()
	}
	if op == nil || op.Revision != revision {
		return errors.New("coordinator did not accept the requested revision")
	}
	return followManifest(ctx, client, desired.ClusterID, op, out)
}

func followManifest(ctx context.Context, client replv1.ReplAdminServiceClient, clusterID string, op *replv1.ManifestOperation, out io.Writer) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var previous *replv1.ManifestOperation
	for {
		if !proto.Equal(previous, op) {
			reportManifest(out, op)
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
			rpc, cancel := context.WithTimeout(ctx, manifestRPCDeadline)
			state, err := client.GetManifestStatus(rpc, &replv1.GetManifestStatusRequest{ClusterId: clusterID})
			cancel()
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
