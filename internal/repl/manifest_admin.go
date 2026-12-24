package repl

import (
	"bytes"
	"context"
	"log/slog"
	"math"
	"slices"
	"sync"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultManifestBatch = 1
	maxManifestBatch     = 16
	manifestRPCDeadline  = 3 * time.Second
)

type manifestAdmin struct {
	ctx      context.Context
	nodeID   string
	token    string
	topology *manifest.Manifest
	layout   string
	state    *manifestState
	services *replicaServices
	logger   *slog.Logger
	workers  sync.WaitGroup
	running  bool // guarded by state.mu
}

func newManifestAdmin(ctx context.Context, m *manifest.Manifest, nodeID, token string, state *manifestState, services *replicaServices, logger *slog.Logger) *manifestAdmin {
	return &manifestAdmin{
		ctx: ctx, nodeID: nodeID, token: token, topology: m, layout: m.TopologyRevision(),
		state: state, services: services, logger: logger,
	}
}

func (s *replAdminServer) GetManifestStatus(_ context.Context, in *replv1.GetManifestStatusRequest) (*replv1.GetManifestStatusResponse, error) {
	a := s.updates
	if a == nil {
		return nil, status.Error(codes.Unimplemented, "manifest status unavailable")
	}
	if in.GetClusterId() != a.topology.ClusterID {
		return nil, status.Error(codes.FailedPrecondition, "cluster_id does not match this cluster")
	}
	response := &replv1.GetManifestStatusResponse{
		NodeId: a.nodeID, TopologyRevision: a.activeLayout(),
		DemoIsolationAvailable: a.services.isolation != "", DemoIsolated: a.services.isolation.isolated(),
	}
	if a.state != nil && a.nodeID == a.topology.Coordinator() {
		a.state.mu.Lock()
		response.CurrentRevision = a.state.data.Current.Revision()
		response.Operation = a.state.data.Rollout.status()
		a.state.mu.Unlock()
	}
	if in.GetShardId() != "" {
		replica, err := a.services.lookup(in.ClusterId, in.ShardId)
		if err != nil {
			return nil, err
		}
		response.Replicas = []*replv1.ManifestReplicaStatus{replica.updateStatus()}
	} else {
		for _, replica := range a.services.replicas {
			response.Replicas = append(response.Replicas, replica.updateStatus())
		}
		slices.SortFunc(response.Replicas, func(a, b *replv1.ManifestReplicaStatus) int {
			switch {
			case a.ShardId < b.ShardId:
				return -1
			case a.ShardId > b.ShardId:
				return 1
			default:
				return 0
			}
		})
	}
	return response, nil
}

// PreviewManifest reads one consistent snapshot. Only ApplyManifest may persist
// a target or start a worker.
func (s *replAdminServer) PreviewManifest(ctx context.Context, in *replv1.PreviewManifestRequest) (*replv1.PreviewManifestResponse, error) {
	a := s.updates
	if a == nil || a.state == nil {
		return nil, status.Error(codes.FailedPrecondition, "manifest updates require persistent state")
	}
	if err := manifestauth.Verify(ctx, a.token, replv1.ReplAdminService_PreviewManifest_FullMethodName, in); err != nil {
		return nil, err
	}
	if in.GetClusterId() != a.topology.ClusterID || a.nodeID != a.topology.Coordinator() {
		return nil, status.Error(codes.FailedPrecondition, "cluster or coordinator does not match")
	}
	desired, err := manifest.Decode(bytes.NewReader(in.DesiredManifest))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid desired manifest: %v", err)
	}
	a.state.mu.Lock()
	current := a.state.data.Current
	last := a.state.data.Rollout.status()
	a.state.mu.Unlock()

	preview := &replv1.PreviewManifestResponse{
		NodeId: a.nodeID, CurrentRevision: current.Revision(), Generation: last.GetGeneration(),
	}
	if last != nil && last.Phase != replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_COMPLETED {
		if last.Revision != desired.Revision() {
			return nil, status.Errorf(codes.FailedPrecondition, "revision %s is already accepted", last.Revision)
		}
		preview.Pending = last
	}
	changes, column, err := a.planManifest(&current, desired)
	if err != nil {
		return nil, err
	}
	if column != nil {
		preview.Diff = manifest.FormatColumnAddition(column)
	} else if len(changes) != 0 {
		preview.Diff = manifest.FormatPlan(changes)
	}
	return preview, nil
}

func (a *manifestAdmin) planManifest(current, desired *manifest.Manifest) ([]manifest.EngineChange, *manifest.ColumnAdditionPlan, error) {
	changes, err := manifest.Plan(current, desired)
	if err == nil {
		return changes, nil, nil
	}
	column, columnErr := manifest.ColumnAddition(current, desired)
	if columnErr != nil {
		return nil, nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return nil, column, nil
}

func (s *replAdminServer) ApplyManifest(ctx context.Context, in *replv1.ApplyManifestRequest) (*replv1.ApplyManifestResponse, error) {
	a := s.updates
	if a == nil || a.state == nil {
		return nil, status.Error(codes.FailedPrecondition, "manifest updates require persistent state")
	}
	if err := manifestauth.Verify(ctx, a.token, replv1.ReplAdminService_ApplyManifest_FullMethodName, in); err != nil {
		return nil, err
	}
	if in.GetClusterId() != a.topology.ClusterID || a.nodeID != a.topology.Coordinator() {
		return nil, status.Errorf(codes.FailedPrecondition, "send manifest apply to cluster %q node %q", a.topology.ClusterID, a.topology.Coordinator())
	}
	batch := int(in.GetBatchSize())
	if batch > maxManifestBatch {
		return nil, status.Errorf(codes.InvalidArgument, "batch_size must be at most %d", maxManifestBatch)
	}
	if batch == 0 {
		batch = defaultManifestBatch
	}
	desired, err := manifest.Decode(bytes.NewReader(in.DesiredManifest))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid desired manifest: %v", err)
	}
	operation, err := a.accept(ctx, in, desired, batch)
	if err != nil {
		return nil, err
	}
	return &replv1.ApplyManifestResponse{Operation: operation}, nil
}

func (a *manifestAdmin) accept(ctx context.Context, in *replv1.ApplyManifestRequest, desired *manifest.Manifest, batch int) (*replv1.ManifestOperation, error) {
	a.state.mu.Lock()
	defer a.state.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if a.ctx.Err() != nil {
		return nil, status.Error(codes.Unavailable, "repl is stopping")
	}
	if a.state.storageErr != nil {
		return nil, status.Error(codes.Internal, a.state.storageErr.Error())
	}
	next := a.state.data
	current, revision := next.Current.Revision(), desired.Revision()
	last := next.Rollout
	var generation uint64
	if last != nil {
		generation = last.Generation
		same := revision == last.Revision && (in.ExpectedRevision == last.BaseRevision || in.ExpectedRevision == current)
		if last.Phase != replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_COMPLETED {
			if !same {
				return nil, status.Errorf(codes.FailedPrecondition, "revision %s is already accepted", last.Revision)
			}
			if last.Phase == replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING {
				return last.status(), nil
			}
			if in.ExpectedGeneration != generation || in.ExpectedRevision != current {
				return nil, status.Error(codes.Aborted, "manifest changed since preview, review the diff again")
			}
			retry := *last
			retry.Phase = replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING
			retry.FailedShardID, retry.FailedNodeID, retry.Error = "", "", ""
			next.Rollout = &retry
			if err := a.state.saveLocked(next); err != nil {
				return nil, status.Error(codes.Internal, err.Error())
			}
			a.startLocked()
			return retry.status(), nil
		}
		if same {
			return last.status(), nil
		}
	}
	if in.ExpectedRevision != current || in.ExpectedGeneration != generation {
		return nil, status.Errorf(codes.Aborted, "current manifest revision is %s (generation %d)", current, generation)
	}
	changes, plan, err := a.planManifest(&next.Current, desired)
	if err != nil {
		return nil, err
	}
	total := len(changes)
	var joins map[string]replv1.JoinPhase
	if plan != nil {
		joins = make(map[string]replv1.JoinPhase)
		for _, added := range plan.Added {
			joins[added.Shard.ID] = replv1.JoinPhase_JOIN_PHASE_UNSPECIFIED
		}
		total = len(joins)
	}
	if total == 0 {
		return &replv1.ManifestOperation{Revision: current, Generation: generation,
			Phase: replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_COMPLETED}, nil
	}
	if generation == math.MaxUint64 || uint64(total) > math.MaxUint32 {
		return nil, status.Error(codes.ResourceExhausted, "manifest operation exceeds supported limits")
	}
	next.Rollout = &manifestRollout{
		Generation: generation + 1, BaseRevision: current, Revision: revision, Desired: desired.Canonical(),
		BatchSize: batch, Total: total, ShardJoins: joins, Phase: replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING,
	}
	if err := a.state.saveLocked(next); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if plan != nil {
		a.state.column = plan
	}
	a.startLocked()
	return next.Rollout.status(), nil
}

func (s *replAdminServer) ReplaceEngine(ctx context.Context, in *replv1.ReplaceEngineRequest) (*replv1.ReplaceEngineResponse, error) {
	a := s.updates
	if a == nil || a.state == nil {
		return nil, status.Error(codes.FailedPrecondition, "manifest updates require persistent state")
	}
	if err := manifestauth.Verify(ctx, a.token, replv1.ReplAdminService_ReplaceEngine_FullMethodName, in); err != nil {
		return nil, err
	}
	if in.GetNodeId() != a.nodeID || in.GetTopologyRevision() != a.activeLayout() {
		return nil, status.Error(codes.FailedPrecondition, "node or manifest topology does not match")
	}
	replica, err := a.services.lookup(in.GetClusterId(), in.GetShardId())
	if err != nil {
		return nil, err
	}
	if err := replica.acceptEngine(ctx, a.state, in); err != nil {
		return nil, err
	}
	return &replv1.ReplaceEngineResponse{}, nil
}

func (s *replAdminServer) TransferShardLeadership(ctx context.Context, in *replv1.TransferShardLeadershipRequest) (*replv1.TransferShardLeadershipResponse, error) {
	a := s.updates
	if a == nil || a.state == nil {
		return nil, status.Error(codes.FailedPrecondition, "manifest updates require persistent state")
	}
	if err := manifestauth.Verify(ctx, a.token, replv1.ReplAdminService_TransferShardLeadership_FullMethodName, in); err != nil {
		return nil, err
	}
	if in.GetNodeId() != a.nodeID {
		return nil, status.Error(codes.FailedPrecondition, "node_id does not match this node")
	}
	replica, err := a.services.lookup(in.GetClusterId(), in.GetShardId())
	if err != nil {
		return nil, err
	}
	transfer, cancel := context.WithTimeout(ctx, manifestRPCDeadline)
	defer cancel()
	if err := replica.raft.transferLeadership(transfer, in.SuccessorId, in.Term); err != nil {
		return nil, err
	}
	return &replv1.TransferShardLeadershipResponse{}, nil
}

func (a *manifestAdmin) resume() {
	if a.state == nil || a.token == "" || a.nodeID != a.topology.Coordinator() {
		return
	}
	a.state.mu.Lock()
	defer a.state.mu.Unlock()
	a.startLocked()
}

func (a *manifestAdmin) startLocked() {
	op := a.state.data.Rollout
	if a.running || a.ctx.Err() != nil || op == nil || op.Phase != replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING {
		return
	}
	a.running = true
	base := a.state.data.Current
	a.workers.Go(func() { a.runRollout(base, *op) })
}
