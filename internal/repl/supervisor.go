package repl

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// Run serves one gRPC address and restores the node's accepted manifest state.
func Run(ctx context.Context, topology *manifest.Manifest, nodeID, stateDir, token string, logger *slog.Logger) error {
	return RunWithColumn(ctx, topology, nil, "", nodeID, stateDir, token, logger)
}

func RunWithColumn(ctx context.Context, topology, column *manifest.Manifest, watchPath, nodeID, stateDir, token string, logger *slog.Logger) error {
	var candidate *manifest.ColumnAdditionPlan
	if column != nil {
		plan, err := manifest.ColumnTopology(topology, column)
		if err != nil {
			return err
		}
		candidate = plan
	}
	if candidate == nil && watchPath != "" {
		snapshot, err := manifest.Load(watchPath)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if snapshot != nil && snapshot.TopologyRevision() != topology.TopologyRevision() {
			candidate, err = manifest.ColumnTopology(topology, snapshot)
			if err != nil {
				return err
			}
		}
	}
	state, err := openManifestState(stateDir, topology, nodeID, candidate)
	if err != nil {
		return err
	}
	defer state.lock.Close()
	defer watchManifest(ctx, topology, watchPath, nodeID, state, logger)()

	return runNode(ctx, topology, nodeID, logger, nil, state, token)
}

func watchManifest(ctx context.Context, topology *manifest.Manifest, path, nodeID string, state *manifestState, logger *slog.Logger) func() {
	if path == "" || state == nil || nodeID == topology.Coordinator() {
		return func() {}
	}
	watch, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := manifest.WatchColumns(watch, topology, path, func(plan *manifest.ColumnAdditionPlan) error {
			state.mu.Lock()
			state.column = plan
			state.mu.Unlock()
			return nil
		}); err != nil {
			logger.Error("watch manifest", "error", err)
		}
	}()
	return func() { cancel(); <-done }
}

type LearnerPeer struct {
	ID       string
	ReplAddr string
}

type LearnerConfig struct {
	ClusterID   string
	ShardID     string
	NodeID      string
	ReplListen  string
	ReplConnect string
	Engine      manifest.Engine
	DataDir     string
	Source      []LearnerPeer
	Voters      []string
}

func RunLearner(ctx context.Context, config LearnerConfig, token string, logger *slog.Logger) error {
	topology, err := learnerManifest(config)
	if err != nil {
		return err
	}
	return runNodeOptions(ctx, topology, config.NodeID, logger, nil, nil, token, config.Voters, nil, true)
}

func RunLearnerManifest(ctx context.Context, topology *manifest.Manifest, nodeID, stateDir, token string, logger *slog.Logger) error {
	return RunWatchingLearner(ctx, topology, "", nodeID, stateDir, token, logger)
}

func RunWatchingLearner(ctx context.Context, topology *manifest.Manifest, watchPath, nodeID, stateDir, token string, logger *slog.Logger) error {
	var state *manifestState
	if stateDir != "" {
		var err error
		state, err = openManifestState(stateDir, topology, nodeID, nil)
		if err != nil {
			return err
		}
		defer state.lock.Close()
	}
	defer watchManifest(ctx, topology, watchPath, nodeID, state, logger)()
	voters := make(map[string][]string)
	for _, shard := range topology.Shards {
		for _, replica := range shard.Replicas {
			if replica.NodeID != nodeID {
				voters[shard.ID] = append(voters[shard.ID], replica.NodeID)
			}
		}
	}
	return runNodeOptions(ctx, topology, nodeID, logger, nil, state, token, nil, voters, true)
}

func runOnListener(ctx context.Context, topology *manifest.Manifest, nodeID string, logger *slog.Logger, listener net.Listener) error {
	return runNode(ctx, topology, nodeID, logger, listener, nil, "")
}

func runNode(ctx context.Context, topology *manifest.Manifest, nodeID string, logger *slog.Logger, listener net.Listener, state *manifestState, token string) (runErr error) {
	return runNodeOptions(ctx, topology, nodeID, logger, listener, state, token, nil, nil, false)
}

// A local bench can scale timing uniformly when many Raft groups share one host.
func configuredRaftTiming() (raftTiming, error) {
	timing := defaultRaftTiming
	if value := os.Getenv("REPL_RAFT_TIME_SCALE"); value != "" {
		scale, err := strconv.Atoi(value)
		if err != nil || scale < 1 || scale > 20 {
			return timing, fmt.Errorf("REPL_RAFT_TIME_SCALE must be an integer from 1 to 20")
		}
		multiplier := time.Duration(scale)
		timing.electionMin *= multiplier
		timing.electionMax *= multiplier
		timing.heartbeat *= multiplier
		timing.rpcTimeout *= multiplier
	}
	return timing, nil
}

func runNodeOptions(ctx context.Context, topology *manifest.Manifest, nodeID string, logger *slog.Logger, listener net.Listener, state *manifestState, token string, initialVoters []string, initialVotersByShard map[string][]string, learner bool) (runErr error) {
	if listener != nil {
		defer listener.Close()
	}
	node, err := topology.FindNode(nodeID)
	if err != nil {
		return err
	}
	timing, err := configuredRaftTiming()
	if err != nil {
		return err
	}
	local := topology.LocalReplicas(nodeID)
	var logs *componentLogs
	var logErrors <-chan error
	console := logger.Handler()
	if node.Repl.LogDir != "" {
		ids := make([]string, 0, len(local))
		for _, replica := range local {
			ids = append(ids, replica.Shard.ShardID)
		}
		logs, err = openComponentLogs(node.Repl.LogDir, ids)
		if err != nil {
			return err
		}
		defer func() { runErr = errors.Join(runErr, logs.Close()) }()
		logErrors = logs.errors
		logger = slog.New(teeLogHandler{console, slog.NewJSONHandler(logs.repl, nil)})
	}
	logger = logger.With("node_id", nodeID, "cluster_id", topology.ClusterID)
	logger.Info("repl starting", "listen_addr", node.Repl.ListenAddr, "local_replicas", len(local))
	defer func() {
		if runErr != nil {
			logger.Error("repl failed", "error", runErr)
		} else {
			logger.Info("repl stopped")
		}
	}()
	if listener == nil {
		listener, err = net.Listen("tcp", node.Repl.ListenAddr)
		if err != nil {
			return fmt.Errorf("listen on repl address %q: %w", node.Repl.ListenAddr, err)
		}
		defer listener.Close()
	}
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	isolation := demoIsolation(os.Getenv("KVCTL_DEMO_ISOLATION_FILE"))
	services := &replicaServices{clusterID: topology.ClusterID, replicas: make(map[string]*replicaRuntime, len(local)), isolation: isolation}
	// Share the transport to a remote repl across all groups that peer with it.
	peerConns := make(map[string]*grpc.ClientConn)
	defer func() {
		for _, c := range peerConns {
			runErr = errors.Join(runErr, c.Close())
		}
	}()
	for _, placement := range local {
		id := placement.Shard.ShardID
		engineHandler := console
		if logs != nil {
			engineHandler = teeLogHandler{console, slog.NewJSONHandler(logs.engines[id], nil)}
		}
		replica := &replicaRuntime{
			placement:            placement,
			isolation:            isolation,
			replAddr:             node.Repl.ConnectAddr,
			initialVoters:        slices.Clone(initialVoters),
			initialVotersByShard: initialVotersByShard,
			logger:               logger.With("shard_id", id),
			engineLogger:         slog.New(engineHandler).With("node_id", nodeID, "shard_id", id),
			control:              engineControl{want: engineSettings{Engine: placement.Engine}, wake: make(chan struct{}, 1)},
		}
		if state != nil || learner {
			replica.guardPath = filepath.Join(placement.DataDir, "wal.engine.lock")
		}
		if state != nil {
			replica.manifestState = state
			replica.control.want = state.data.Engines[id]
		}
		if err := replica.open(peerConns, timing); err != nil {
			return fmt.Errorf("open replica of shard %q: %w", id, err)
		}
		if replica.control.want.Updating && !replica.raft.soloVoterLocked() {
			replica.raft.maintenance = true
		}
		defer func() { runErr = errors.Join(runErr, replica.close()) }()
		replica.registerHealth(healthServer, len(local) == 1)
		services.replicas[id] = replica
	}
	nodeCtx, stop := context.WithCancel(ctx)
	defer stop()
	admin := &replAdminServer{logs: logs, updates: newManifestAdmin(nodeCtx, topology, nodeID, token, state, services, logger)}
	server := grpc.NewServer(grpc.MaxRecvMsgSize(maxRaftMessageSize), grpc.UnaryInterceptor(isolation.incoming))
	replv1.RegisterReplAdminServiceServer(server, admin)
	replv1.RegisterReplServiceServer(server, services)
	raftv1.RegisterRaftServiceServer(server, services)
	healthpb.RegisterHealthServer(server, healthServer)
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	replicaErrors := make(chan error, len(local))
	var workers sync.WaitGroup
	for _, replica := range services.replicas {
		workers.Go(func() {
			if err := replica.run(nodeCtx); err != nil {
				replicaErrors <- err
			}
		})
	}
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	logger.Info("repl health serving", "address", listener.Addr().String())
	admin.updates.resume()
	active := len(local)
	var failedReplicas error
	for {
		select {
		case <-ctx.Done():
		case runErr = <-logErrors:
		case err := <-serveDone:
			if ctx.Err() == nil {
				runErr = fmt.Errorf("repl gRPC server stopped: %v", err)
			}
		case err := <-replicaErrors:
			failedReplicas = errors.Join(failedReplicas, err)
			active--
			if active > 0 {
				continue
			}
			runErr = failedReplicas
		}
		break
	}
	healthServer.Shutdown()
	stop()
	workers.Wait()
	// Active streams may outlive the node. Bound the drain before closing WALs.
	timer := time.AfterFunc(250*time.Millisecond, server.Stop)
	server.GracefulStop()
	timer.Stop()
	admin.updates.workers.Wait()
	return runErr
}

func (r *replicaRuntime) supervise(ctx context.Context) {
	for ctx.Err() == nil {
		r.proposals.unavailable()
		r.proposals.observed.Store(0)
		r.control.mu.Lock()
		settings := r.control.want
		r.proposals.draining.Store(false)
		r.proposals.minimumOffset.Store(settings.RecoveryOffset)
		r.control.mu.Unlock()
		if r.runEngine(ctx, settings.Engine) {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		r.waitToRestart(ctx, settings.Engine.Command)
	}
}

func (r *replicaRuntime) waitToRestart(ctx context.Context, command []string) {
	delay := r.engineSettings().Engine.RestartDelay.Duration
	r.logger.Info("engine restart scheduled", "delay", delay)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for slices.Equal(command, r.engineSettings().Engine.Command) {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			return
		case <-r.control.wake:
		}
	}
}

// runEngine returns true for a planned replacement, which can start immediately.
func (r *replicaRuntime) runEngine(ctx context.Context, engine manifest.Engine) bool {
	cmd := exec.Command(engine.Command[0], engine.Command[1:]...)
	shard := r.placement.Shard
	env := slices.DeleteFunc(os.Environ(), func(s string) bool { return strings.HasPrefix(s, manifestauth.TokenEnv+"=") })
	cmd.Env = append(env,
		"REPL_CONNECT_ADDR="+r.replAddr,
		"KV_CLUSTER_ID="+shard.ClusterID,
		"KV_SHARD_ID="+shard.ShardID,
		fmt.Sprintf("KV_SHARD_INDEX=%d", shard.Index),
		fmt.Sprintf("KV_SHARD_COUNT=%d", shard.Count),
	)
	stdout := &engineLogWriter{logger: r.engineLogger, stream: "stdout"}
	stderr := &engineLogWriter{logger: r.engineLogger, stream: "stderr"}
	defer stdout.close()
	defer stderr.close()
	cmd.Stdout, cmd.Stderr, cmd.WaitDelay = stdout, stderr, time.Second

	process, err := startEngine(ctx, cmd, r.guardPath)
	if err != nil {
		r.recordProcess(nil, 0, err)
		r.logger.Error("engine failed to start", "command", engine.Command, "error", err)
		return false
	}
	r.recordProcess(engine.Command, process.pid, nil)
	r.logger.Info("engine started", "pid", process.pid, "command", engine.Command)

	healthCtx, stopHealth := context.WithCancel(ctx)
	var engineWorkers sync.WaitGroup
	engineWorkers.Go(func() { monitorHealth(healthCtx, engine.ConnectAddr, r.logger) })
	engineWorkers.Go(func() { r.proposals.recoverEngine(healthCtx, r.logger) })
	defer func() {
		stopHealth()
		engineWorkers.Wait()
		r.proposals.unavailable()
	}()

	for {
		select {
		case err := <-process.wait:
			r.recordProcess(nil, 0, processExitError(err))
			logEngineExit(r.logger, process.pid, err)
			return false
		case <-ctx.Done():
			stopHealth()
			shutdownEngine(process, r.engineSettings().Engine.ShutdownTimeout.Duration, r.logger)
			r.recordProcess(nil, 0, nil)
			return false
		case <-r.control.wake:
			target := r.engineSettings().Engine
			if slices.Equal(target.Command, engine.Command) {
				continue
			}
			stopHealth()
			if err := r.proposals.quiesce(ctx); err != nil {
				r.logger.Warn("could not confirm engine drain before shutdown", "error", err)
			}
			shutdownEngine(process, target.ShutdownTimeout.Duration, r.logger)
			r.recordProcess(nil, 0, nil)
			return true
		}
	}
}

func shutdownEngine(process *engineProcess, timeout time.Duration, logger *slog.Logger) {
	pid := process.pid
	logger.Info("stopping engine", "pid", pid)
	if err := process.signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, os.ErrClosed) && !errors.Is(err, syscall.EPIPE) {
		logger.Warn("send SIGTERM to engine", "pid", pid, "error", err)
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-process.wait:
		logEngineExit(logger, pid, err)
	case <-timer.C:
		logger.Warn("engine shutdown timed out; killing", "pid", pid, "timeout", timeout)
		if err := process.signal(os.Kill); err != nil && !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, os.ErrClosed) && !errors.Is(err, syscall.EPIPE) {
			logger.Error("kill engine", "pid", pid, "error", err)
		}
		logEngineExit(logger, pid, <-process.wait)
	}
}

func logEngineExit(logger *slog.Logger, pid int, err error) {
	if err == nil {
		logger.Info("engine exited", "pid", pid, "exit_code", 0, "reason", "normal exit")
		return
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		logger.Warn("engine exited", "pid", pid, "exit_code", exitErr.ExitCode(), "reason", exitErr.Error())
		return
	}
	logger.Warn("engine exited", "pid", pid, "reason", err)
}

// engineLogWriter turns each process output line into a structured log entry.
type engineLogWriter struct {
	mu     sync.Mutex
	logger *slog.Logger
	stream string
	buffer []byte
}

const maxLogLine = 64 * 1024

func (w *engineLogWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := len(p)
	w.buffer = append(w.buffer, p...)
	for {
		if index := bytes.IndexByte(w.buffer, '\n'); index >= 0 && index < maxLogLine {
			w.emit(w.buffer[:index])
			w.buffer = w.buffer[index+1:]
		} else if len(w.buffer) >= maxLogLine {
			w.emit(w.buffer[:maxLogLine])
			w.buffer = w.buffer[maxLogLine:]
		} else {
			break
		}
	}
	return n, nil
}

func (w *engineLogWriter) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.buffer) > 0 {
		w.emit(w.buffer)
		w.buffer = nil
	}
}

func (w *engineLogWriter) emit(line []byte) {
	w.logger.Info("engine output", "stream", w.stream, "line", string(bytes.TrimSuffix(line, []byte{'\r'})))
}
