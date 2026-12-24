package repl

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestManifestRolloutSurvivesReplCrash(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a three-node cluster, proxy and clusterstat")
	}
	dir := t.TempDir()
	replBin := buildTestBinary(t, dir, "repl")
	kvctlBin := buildTestBinary(t, dir, "kvctl")
	engineBin := buildTestBinary(t, dir, "kv-engine")
	proxyBin := buildTestBinary(t, dir, "grpc-proxy")
	statBin := buildTestBinary(t, dir, "clusterstat")
	const token = "test-token-for-this-local-rollout"
	t.Setenv(manifestauth.TokenEnv, token)

	reserve, release := reserveRolloutPorts(t)
	var nodes strings.Builder
	for _, node := range []string{"a", "b", "c"} {
		fmt.Fprintf(&nodes, "  %s: {connect_host: 127.0.0.1, repl_port: %d, engine_port: %d, metrics_port: %d}\n",
			node, reserve(1), reserve(2), reserve(2))
	}
	metricsSetup := "    columns: {}"
	defaultMetrics, err := net.Listen("tcp", "127.0.0.1:2112")
	if err == nil {
		t.Cleanup(func() { defaultMetrics.Close() })
		metricsSetup = "    columns: {a: {replica_overrides: {shard-a: {build: stable}}}}"
	} else {
		t.Logf("using computed metrics ports for all engines: %v", err)
	}
	body := fmt.Sprintf(`version: 1
cluster_id: rollout
defaults: {restart_delay: 50ms, shutdown_timeout: 1s, listen_host: 127.0.0.1, data_dir: %q, log_dir: %q}
engine_builds:
  stable: {command: [%q, --port, "{engine_port}"]}
  metrics: {command: [%q, --port, "{engine_port}", --metrics-listen, "{metrics_listen_addr}"]}
nodes:
%sshard_sets:
  - ids: [shard-b, shard-a]
    build: metrics
    placement: {voters: [c, b, a]}
%s
`, filepath.Join(dir, "{node_id}", "{shard_id}"), filepath.Join(dir, "{node_id}", "logs"),
		engineBin, engineBin, nodes.String(), metricsSetup)
	base, err := manifest.Decode(strings.NewReader(body))
	require.NoError(t, err)
	initialPath, bootstrap := filepath.Join(dir, "initial.yaml"), filepath.Join(dir, "bootstrap.yaml")
	for _, path := range []string{initialPath, bootstrap} {
		require.NoError(t, os.WriteFile(path, []byte(body), 0600))
	}
	proxyAddr := "127.0.0.1:" + strconv.Itoa(reserve(1))
	statAddr := "127.0.0.1:" + strconv.Itoa(reserve(1))
	release()
	if defaultMetrics != nil {
		require.NoError(t, defaultMetrics.Close())
	}
	startNode := func(id string) *rolloutProcess {
		return startRolloutProcess(t, replBin, "--manifest", bootstrap, "--node-id", id)
	}
	coordinator := startNode("a")
	startNode("b")
	startNode("c")
	startRolloutProcess(t, proxyBin, "--manifest", initialPath, "--listen", proxyAddr)
	startRolloutProcess(t, statBin, "--manifest", initialPath, "--listen", statAddr, "--poll-interval", "50ms")
	proxy := kvv1.NewKVServiceClient(testConnection(t, proxyAddr))
	clients := make(map[string]replv1.ReplAdminServiceClient)
	for _, node := range base.Nodes {
		clients[node.ID] = replv1.NewReplAdminServiceClient(testConnection(t, node.Repl.ConnectAddr))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	readStatus := func(node, shard string) *replv1.GetManifestStatusResponse {
		rpc, stop := context.WithTimeout(ctx, 300*time.Millisecond)
		defer stop()
		response, _ := clients[node].GetManifestStatus(rpc, &replv1.GetManifestStatusRequest{ClusterId: base.ClusterID, ShardId: shard})
		return response
	}
	replica := func(node, shard string) *replv1.ManifestReplicaStatus {
		status := readStatus(node, shard).GetReplicas()
		if len(status) == 1 {
			return status[0]
		}
		return nil
	}
	wait := func(check func() bool, reason string) {
		t.Helper()
		require.Eventually(t, check, 10*time.Second, 30*time.Millisecond, reason)
	}
	for _, shard := range base.Shards {
		for _, r := range shard.Replicas {
			wait(func() bool { return replica(r.NodeID, shard.ID).GetReady() }, shard.ID+"/"+r.NodeID+" engine ready")
		}
	}

	httpClient := &http.Client{Timeout: 300 * time.Millisecond}
	getHTTP := func(url string) ([]byte, bool) {
		response, err := httpClient.Get(url)
		if err != nil {
			return nil, false
		}
		defer response.Body.Close()
		data, err := io.ReadAll(response.Body)
		return data, err == nil && response.StatusCode == http.StatusOK
	}
	for _, r := range base.LocalReplicas("a") {
		command := r.Engine.Command
		address := "127.0.0.1:2112"
		if len(command) > 3 {
			address = command[4]
		}
		wait(func() bool {
			data, ok := getHTTP("http://" + address + "/metrics")
			return ok && strings.Contains(string(data), "kvengine_applied_offset_bytes")
		}, "engine metrics at "+address)
	}

	set := func(key, value string) {
		t.Helper()
		// A fixed value without TTL can be retried by this test client while a
		// real cluster settles an election. The proxy still sends it only once
		// unless the contacted replica explicitly rejected it before append.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			rpc, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			_, err := proxy.Set(rpc, &kvv1.SetRequest{Key: []byte(key), Value: []byte(value)})
			require.NoError(c, err)
		}, 8*time.Second, 50*time.Millisecond, "write "+key+" through proxy")
	}
	get := func(key, value string) {
		t.Helper()
		wait(func() bool {
			rpc, stop := context.WithTimeout(ctx, 300*time.Millisecond)
			defer stop()
			result, err := proxy.Get(rpc, &kvv1.GetRequest{Key: []byte(key)})
			return err == nil && string(result.Value) == value
		}, "read "+key+" through proxy")
	}
	set("alpha", "before")
	set("beta", "sibling")
	get("alpha", "before")
	old := replica("a", "shard-a").GetPid()
	sibling := replica("a", "shard-b").GetPid()

	wrapper, gate := filepath.Join(dir, "next-engine"), filepath.Join(dir, "release-engine")
	require.NoError(t, os.WriteFile(wrapper, []byte("#!/bin/sh\nwhile [ ! -f \"$1\" ]; do sleep 0.05; done\nshift\nexec \"$@\"\n"), 0700))
	save := func(name string, m *manifest.Manifest) string {
		t.Helper()
		file := filepath.Join(dir, name)
		data, err := m.ExpandedYAML()
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(file, data, 0600))
		return file
	}
	canary := base.Canonical()
	canaryEngine := &canary.Shards[0].Replicas[0].Engine
	canaryEngine.Command = append([]string{wrapper, gate}, canaryEngine.Command...)
	canaryPath := save("canary.yaml", &canary)
	_, err = clients["a"].ApplyManifest(ctx, &replv1.ApplyManifestRequest{ClusterId: base.ClusterID})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = clients["a"].PreviewManifest(ctx, &replv1.PreviewManifestRequest{ClusterId: base.ClusterID})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	runApply := func(desired, answer string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, kvctlBin, "_apply", "--timeout", "40s", "-f", desired)
		cmd.Stdin = strings.NewReader(answer)
		return cmd.CombinedOutput()
	}
	for _, answer := range []string{"n\n", "", "\n"} {
		out, err := runApply(canaryPath, answer)
		require.NoError(t, err, "%s", out)
		require.Contains(t, string(out), "shard-a")
		require.Contains(t, string(out), "[y/N]")
		require.Contains(t, string(out), "Cancelled")
		before, err := clients["a"].GetManifestStatus(ctx, &replv1.GetManifestStatusRequest{ClusterId: base.ClusterID})
		require.NoError(t, err)
		require.Nil(t, before.Operation)
		require.Equal(t, base.Revision(), before.CurrentRevision)
	}
	apply := func(desired string) ([]byte, error) {
		return runApply(desired, "y\n")
	}
	// Put the canary on the leader to exercise the real handoff path.
	var leaderTerm uint64
	wait(func() bool {
		if current := replica("a", "shard-a"); current.GetHasQuorum() {
			leaderTerm = current.GetTerm()
			return true
		}
		for _, id := range []string{"b", "c"} {
			current := replica(id, "shard-a")
			if !current.GetHasQuorum() {
				continue
			}
			rpc, cancel := context.WithTimeout(ctx, 2*time.Second)
			request := &replv1.TransferShardLeadershipRequest{
				ClusterId: base.ClusterID, NodeId: id, ShardId: "shard-a", SuccessorId: "a", Term: current.GetTerm(),
			}
			signed, err := manifestauth.Sign(rpc, token, replv1.ReplAdminService_TransferShardLeadership_FullMethodName, request)
			if err == nil {
				_, _ = clients[id].TransferShardLeadership(signed, request)
			}
			cancel()
			break
		}
		return false
	}, "coordinator leads shard-a")
	waitApply := make(chan error, 1)
	go func() {
		output, err := apply(canaryPath)
		if err != nil {
			err = fmt.Errorf("%w\n%s", err, output)
		}
		waitApply <- err
	}()
	var installing int64
	wait(func() bool {
		r := replica("a", "shard-a")
		installing = r.GetPid()
		return r.GetGeneration() == 1 && installing > 0 && installing != old && !r.GetReady() &&
			r.GetRecoveryOffset() > 0 && r.GetTerm() > leaderTerm
	}, "first engine replaced after leadership transfer")
	require.NotEqual(t, "a", replica("a", "shard-a").GetLeaderId())
	require.Equal(t, sibling, replica("a", "shard-b").GetPid())
	require.ErrorIs(t, syscall.Kill(int(old), 0), syscall.ESRCH)
	set("alpha", "during")
	get("alpha", "during")
	get("beta", "sibling")

	readClusterstat := func() *replv1.GetManifestStatusResponse {
		data, ok := getHTTP("http://" + statAddr + "/api/v1/manifest")
		var result replv1.GetManifestStatusResponse
		if !ok || protojson.Unmarshal(data, &result) != nil {
			return nil
		}
		return &result
	}
	wait(func() bool {
		return readClusterstat().GetOperation().GetPhase() == replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING
	}, "clusterstat sees rollout in progress")

	require.NoError(t, syscall.Kill(int(installing), syscall.SIGKILL))
	var restarted int64
	wait(func() bool {
		r := replica("a", "shard-a")
		restarted = r.GetPid()
		return restarted > 0 && restarted != installing && !r.GetReady()
	}, "engine crashed during recovery and supervisor retried")
	coordinator.killAndWait(t)
	// Even a changed bootstrap file must honor the saved per-replica settings.
	save("bootstrap.yaml", &canary)
	startNode("a")
	require.NoError(t, os.WriteFile(gate, nil, 0600))
	select {
	case err := <-waitApply:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.ErrorIs(t, syscall.Kill(int(restarted), 0), syscall.ESRCH)
	canaryReady := replica("a", "shard-a")
	require.Equal(t, canaryEngine.Revision(), canaryReady.GetEngineRevision())
	require.GreaterOrEqual(t, canaryReady.GetAppliedOffset(), canaryReady.GetRecoveryOffset())
	updatedPID := canaryReady.GetPid()
	get("alpha", "during")
	output, err := apply(canaryPath)
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), "No changes")
	require.NotContains(t, string(output), "[y/N]")
	require.Equal(t, updatedPID, replica("a", "shard-a").GetPid())

	column := canary.Canonical()
	siblingEngine := &column.Shards[1].Replicas[0].Engine
	siblingEngine.Command = append([]string{wrapper, gate}, siblingEngine.Command...)
	columnPath := save("column.yaml", &column)
	sibling = replica("a", "shard-b").GetPid()
	output, err = apply(columnPath)
	require.NoError(t, err, "%s", output)
	require.Equal(t, updatedPID, replica("a", "shard-a").GetPid())
	newSibling := replica("a", "shard-b").GetPid()
	require.NotEqual(t, sibling, newSibling)
	get("beta", "sibling")
	require.Equal(t, column.Revision(), readClusterstat().GetCurrentRevision())

	timeoutOnly := column.Canonical()
	timeoutOnly.Shards[1].Replicas[0].Engine.RestartDelay.Duration = 125 * time.Millisecond
	timeoutPath := save("timeout.yaml", &timeoutOnly)
	output, err = apply(timeoutPath)
	require.NoError(t, err, "%s", output)
	require.Equal(t, newSibling, replica("a", "shard-b").GetPid())

	bad := timeoutOnly.Canonical()
	bad.Shards[1].Replicas[0].Engine.Command[0] = filepath.Join(dir, "missing-engine")
	badPath := save("bad.yaml", &bad)
	output, err = apply(badPath)
	require.Error(t, err)
	require.Contains(t, string(output), "cannot start desired engine")
	require.Equal(t, newSibling, replica("a", "shard-b").GetPid())
	failed := readClusterstat().GetOperation()
	require.Equal(t, "shard-b", failed.GetFailedShardId())
	require.Equal(t, "a", failed.GetFailedNodeId())
	require.Equal(t, replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_FAILED, failed.GetPhase())
	require.NoError(t, os.Symlink(wrapper, bad.Shards[1].Replicas[0].Engine.Command[0]))
	output, err = apply(badPath)
	require.NoError(t, err, "%s", output)
	require.NotEqual(t, newSibling, replica("a", "shard-b").GetPid())
	get("beta", "sibling")
}

type rolloutProcess struct {
	cmd  *exec.Cmd
	done chan error
}

func startRolloutProcess(t *testing.T, executable string, args ...string) *rolloutProcess {
	t.Helper()
	cmd := exec.Command(executable, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	output := new(lockedBuffer)
	cmd.Stdout, cmd.Stderr = output, output
	require.NoError(t, cmd.Start())
	p := &rolloutProcess{cmd: cmd, done: make(chan error, 1)}
	go func() {
		p.done <- cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		<-p.done
		if t.Failed() {
			t.Logf("%s %v\n%s", filepath.Base(executable), args, output.String())
		}
	})
	return p
}

func (p *rolloutProcess) killAndWait(t *testing.T) {
	t.Helper()
	require.NoError(t, p.cmd.Process.Kill())
	require.Error(t, <-p.done)
}

func reserveRolloutPorts(t *testing.T) (reserve func(int) int, release func()) {
	t.Helper()
	var sockets []net.Listener
	release = func() {
		for _, socket := range sockets {
			socket.Close()
		}
	}
	t.Cleanup(release)
	reserve = func(size int) int {
		t.Helper()
		for range 100 {
			first, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			port := first.Addr().(*net.TCPAddr).Port
			group := []net.Listener{first}
			for i := 1; i < size; i++ {
				next, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port+i))
				if err != nil {
					break
				}
				group = append(group, next)
			}
			if len(group) == size {
				sockets = append(sockets, group...)
				return port
			}
			for _, socket := range group {
				socket.Close()
			}
		}
		t.Fatal("could not reserve adjacent ports")
		return 0
	}
	return reserve, release
}
