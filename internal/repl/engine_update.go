package repl

import (
	"cmp"
	"context"
	"fmt"
	"os/exec"
	"slices"
	"sync"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type engineControl struct {
	mu            sync.Mutex
	want          engineSettings
	running       []string
	pid           int
	err           string
	recoveryError string
	wake          chan struct{}
}

func (r *replicaRuntime) engineSettings() engineSettings {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	return r.control.want
}

func (r *replicaRuntime) recordProcess(command []string, pid int, err error) {
	c := &r.control
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running, c.pid, c.err = command, pid, ""
	c.recoveryError = ""
	if err != nil {
		c.err = err.Error()
	}
}

func (r *replicaRuntime) engineRecovered() {
	c := &r.control
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pid <= 0 || !slices.Equal(c.running, c.want.Engine.Command) {
		return
	}
	if c.want.Updating {
		ready := c.want
		ready.Updating = false
		if err := r.manifestState.setEngine(r.placement.Shard.ShardID, ready); err != nil {
			c.err = err.Error()
			r.logger.Error("could not save engine update readiness", "error", err)
		} else {
			c.want = ready
		}
	}
	r.raft.finishMaintenance()
}

func (r *replicaRuntime) engineRecoveryError(message string) {
	c := &r.control
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pid > 0 && slices.Equal(c.running, c.want.Engine.Command) {
		c.recoveryError = message
	}
}

func (r *replicaRuntime) updateStatus() *replv1.ManifestReplicaStatus {
	c := &r.control
	c.mu.Lock()
	defer c.mu.Unlock()
	raft := r.raft.status()
	var applied uint64
	running := c.pid > 0 && slices.Equal(c.running, c.want.Engine.Command)
	if running {
		applied = r.proposals.observed.Load()
	}
	config := raft.CommittedConfig
	return &replv1.ManifestReplicaStatus{
		CommittedVoters: slices.Clone(config.Voters), Joint: len(config.OldVoters) != 0,
		ShardId: r.placement.Shard.ShardID, ColumnId: r.placement.Column(),
		EngineRevision: c.want.Engine.Revision(), Generation: c.want.Generation,
		Ready:         running && !c.want.Updating && r.proposals.serving.Load(),
		AppliedOffset: applied, CommitOffset: raft.CommitOffset,
		RecoveryOffset: c.want.RecoveryOffset, Pid: int64(c.pid), Error: cmp.Or(c.err, c.recoveryError),
		Term: raft.Term, LeaderId: raft.LeaderID, HasQuorum: raft.HasQuorum,
	}
}

func (r *replicaRuntime) acceptEngine(ctx context.Context, state *manifestState, in *replv1.ReplaceEngineRequest) error {
	c := &r.control
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	next := manifest.Engine{
		ConnectAddr: c.want.Engine.ConnectAddr, Command: slices.Clone(in.Command),
		RestartDelay:    manifest.Duration{Duration: time.Duration(in.RestartDelayNanos)},
		ShutdownTimeout: manifest.Duration{Duration: time.Duration(in.ShutdownTimeoutNanos)},
	}
	if in.Generation == 0 {
		return status.Error(codes.InvalidArgument, "target generation is required")
	}
	if err := next.ValidateSettings(); err != nil {
		return status.Errorf(codes.InvalidArgument, "invalid engine update: %v", err)
	}
	if in.Generation == c.want.Generation && c.want.Engine.Revision() == next.Revision() {
		return nil
	}
	if c.want.Updating || in.Generation <= c.want.Generation || c.want.Engine.Revision() != in.ExpectedEngineRevision {
		return status.Error(codes.Aborted, "engine settings changed since the plan was accepted")
	}
	settings := engineSettings{Engine: next, Generation: in.Generation, RecoveryOffset: c.want.RecoveryOffset}
	restart := !slices.Equal(c.want.Engine.Command, next.Command)
	if restart {
		if _, err := exec.LookPath(next.Command[0]); err != nil {
			return status.Errorf(codes.FailedPrecondition, "cannot start desired engine: %v", err)
		}
		offset, err := r.raft.beginMaintenance(in.LeaderTerm, in.LeaderId)
		if err != nil {
			return err
		}
		settings.RecoveryOffset = max(offset, in.RecoveryOffset, settings.RecoveryOffset)
		settings.Updating = true
	}
	if err := state.setEngine(r.placement.Shard.ShardID, settings); err != nil {
		if restart {
			r.raft.finishMaintenance()
		}
		return status.Error(codes.Internal, err.Error())
	}
	c.want, c.err, c.recoveryError = settings, "", ""
	if restart {
		r.proposals.draining.Store(true)
	}
	select {
	case c.wake <- struct{}{}:
	default:
	}
	r.logger.Info("engine settings accepted", "generation", settings.Generation, "restart", restart, "recovery_offset", settings.RecoveryOffset)
	return nil
}

func processExitError(err error) error {
	if err == nil {
		return fmt.Errorf("engine exited before it could stay ready")
	}
	return err
}
