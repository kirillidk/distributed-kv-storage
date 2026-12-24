package repl

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
)

type engineSettings struct {
	Engine         manifest.Engine
	Generation     uint64
	RecoveryOffset uint64
	Updating       bool
}

type manifestRollout struct {
	ShardJoins    map[string]replv1.JoinPhase
	Generation    uint64
	BaseRevision  string
	Revision      string
	Desired       manifest.Manifest
	BatchSize     int
	Total         int
	Completed     int
	Phase         replv1.ManifestOperationPhase
	FailedShardID string
	FailedNodeID  string
	Error         string
}

func (r *manifestRollout) status() *replv1.ManifestOperation {
	if r == nil {
		return nil
	}
	return &replv1.ManifestOperation{
		ShardJoins: maps.Clone(r.ShardJoins), Revision: r.Revision, Generation: r.Generation, Phase: r.Phase,
		Total: uint32(r.Total), Completed: uint32(r.Completed), Error: r.Error,
		FailedShardId: r.FailedShardID, FailedNodeId: r.FailedNodeID,
	}
}

type savedManifest struct {
	NodeID  string
	Current manifest.Manifest
	Paths   map[string]string
	LogDir  string
	Engines map[string]engineSettings
	Rollout *manifestRollout
}

type manifestState struct {
	column     *manifest.ColumnAdditionPlan
	mu         sync.Mutex
	data       savedManifest
	path       string
	lock       *os.File
	storageErr error
}

func openManifestState(dir string, m *manifest.Manifest, nodeID string, column *manifest.ColumnAdditionPlan) (*manifestState, error) {
	node, err := m.FindNode(nodeID)
	if err != nil {
		return nil, err
	}
	if err := ensureDirectory(dir); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, fmt.Sprintf("%x.json", sha256.Sum256([]byte(nodeID))))
	lock, err := lockStateFile(path + ".lock")
	if err != nil {
		return nil, fmt.Errorf("lock manifest state for node %q: %w", nodeID, err)
	}
	s := &manifestState{path: path, lock: lock, column: column}
	if err := s.open(m, node); err != nil {
		lock.Close()
		return nil, fmt.Errorf("open manifest state for node %q: %w", nodeID, err)
	}
	return s, nil
}

func lockStateFile(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}

func (s *manifestState) open(m *manifest.Manifest, node *manifest.Node) error {
	initial := savedManifest{
		NodeID: node.ID, Current: m.Canonical(), Paths: make(map[string]string),
		Engines: make(map[string]engineSettings),
	}
	if node.Repl.LogDir != "" {
		logDir, err := filepath.Abs(node.Repl.LogDir)
		if err != nil {
			return err
		}
		initial.LogDir = logDir
	}
	for _, r := range m.LocalReplicas(node.ID) {
		id := r.Shard.ShardID
		path, err := filepath.Abs(r.DataDir)
		if err != nil {
			return err
		}
		initial.Paths[id] = path
		initial.Engines[id] = engineSettings{Engine: r.Engine}
	}
	raw, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return s.saveLocked(initial)
	}
	if err != nil {
		return err
	}
	var stored savedManifest
	if err := json.Unmarshal(raw, &stored); err != nil {
		return err
	}
	if err := stored.Current.Validate(); err != nil {
		return fmt.Errorf("invalid persisted manifest: %w", err)
	}
	// A column candidate is persisted in the accepted rollout. Reconstruct it
	// on restart instead of requiring a second, trusted file at process start.
	if stored.Rollout != nil && len(stored.Rollout.ShardJoins) > 0 && stored.Rollout.Phase != replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_COMPLETED {
		plan, planErr := manifest.ColumnAddition(&stored.Current, &stored.Rollout.Desired)
		if planErr != nil {
			return fmt.Errorf("resume column rollout: %w", planErr)
		}
		s.column = plan
	}
	if s.column != nil && stored.Current.TopologyRevision() == s.column.Desired.TopologyRevision() {
		m = s.column.Desired
	}
	if _, err := manifest.Plan(&stored.Current, m); err != nil {
		// A follower's local snapshot is intentionally updated only when it
		// participates in the rollout. On a cold start the process manifest may
		// already contain the committed append-only column while its snapshot is
		// still the preceding layout. Reconcile that safe topology extension.
		plan, columnErr := manifest.ColumnTopology(&stored.Current, m)
		if columnErr != nil {
			return err
		}
		s.column = plan
	}
	if stored.NodeID != node.ID || !maps.Equal(stored.Paths, initial.Paths) || stored.LogDir != initial.LogDir {
		return errors.New("local paths or node ID differ from the persisted assignment")
	}
	if err := stored.validateRollout(); err != nil {
		return err
	}
	if len(stored.Engines) != len(initial.Engines) {
		return errors.New("persisted engine assignments are incomplete")
	}
	for id, original := range initial.Engines {
		recovered, exists := stored.Engines[id]
		if !exists || recovered.Engine.ConnectAddr != original.Engine.ConnectAddr {
			return fmt.Errorf("invalid persisted engine address for shard %q", id)
		}
		if err := recovered.Engine.ValidateSettings(); err != nil {
			return fmt.Errorf("invalid persisted engine settings for shard %q: %w", id, err)
		}
		if recovered.Updating && recovered.Generation == 0 {
			return fmt.Errorf("missing update generation for shard %q", id)
		}
	}
	// A rename may have survived while its directory sync did not.
	if err := syncDirectory(filepath.Dir(s.path)); err != nil {
		return err
	}
	s.data = stored
	return nil
}

func (s savedManifest) validateRollout() error {
	r := s.Rollout
	if r == nil {
		return nil
	}
	if err := r.Desired.Validate(); err != nil {
		return fmt.Errorf("invalid rollout manifest: %w", err)
	}
	if s.NodeID != s.Current.Coordinator() || r.Revision != r.Desired.Revision() || r.Generation == 0 ||
		r.BatchSize < 1 || r.BatchSize > maxManifestBatch || r.Total < 1 || r.Completed < 0 || r.Completed > r.Total {
		return errors.New("invalid persisted manifest rollout")
	}
	current := s.Current.Revision()
	switch r.Phase {
	case replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_COMPLETED:
		if r.Completed != r.Total || current != r.Revision {
			return errors.New("completed rollout differs from the applied manifest")
		}
	case replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING, replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_FAILED:
		if len(r.ShardJoins) != 0 {
			plan, err := manifest.ColumnAddition(&s.Current, &r.Desired)
			if err != nil || current != r.BaseRevision || len(plan.Added) != r.Total || len(r.ShardJoins) != r.Total {
				return errors.New("column rollout differs from the accepted plan")
			}
			break
		}
		changes, err := manifest.Plan(&s.Current, &r.Desired)
		if err != nil || current != r.BaseRevision || r.Completed == r.Total || len(changes) != r.Total {
			return errors.New("rollout differs from the accepted plan")
		}
	default:
		return errors.New("invalid persisted rollout phase")
	}
	return nil
}

// Saves serialize with acceptance of replica settings and coordinator progress.
// If durability becomes uncertain, subsequent changes wait for a node restart.
func (s *manifestState) saveLocked(next savedManifest) error {
	if s.storageErr != nil {
		return s.storageErr
	}
	data, err := json.Marshal(next)
	if err == nil {
		err = writeStateFile(s.path, data)
	}
	if err != nil {
		s.storageErr = fmt.Errorf("persist manifest state: %w", err)
		return s.storageErr
	}
	s.data = next
	return nil
}

func (s *manifestState) setEngine(shard string, settings engineSettings) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := s.data
	next.Engines = maps.Clone(next.Engines)
	next.Engines[shard] = settings
	return s.saveLocked(next)
}
