package repl

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	enginev1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/engine/v1"
	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestJoinShardWithRealReplProcesses(t *testing.T) {
	if testing.Short() {
		t.Skip("builds four repl processes and engines")
	}
	dir := t.TempDir()
	replBin := buildTestBinary(t, dir, "repl")
	engineBin := buildTestBinary(t, dir, "kv-engine")
	proxyBin := buildTestBinary(t, dir, "grpc-proxy")
	kvctlBin := buildTestBinary(t, dir, "kvctl")
	addresses := make([]string, 8)
	for i := range addresses {
		addresses[i] = freeAddress(t)
	}
	manifestText := fmt.Sprintf(`version: 1
cluster_id: join-process
nodes:
  - id: a
    repl: {listen_addr: %s, connect_addr: %s}
  - id: b
    repl: {listen_addr: %s, connect_addr: %s}
  - id: c
    repl: {listen_addr: %s, connect_addr: %s}
shards:
  - id: main
    replicas:
      - node_id: a
        data_dir: %q
        engine: {connect_addr: %s, command: [%q, --host, 127.0.0.1, --port, %q, --metrics-listen, 127.0.0.1:0], restart_delay: 50ms, shutdown_timeout: 1s}
      - node_id: b
        data_dir: %q
        engine: {connect_addr: %s, command: [%q, --host, 127.0.0.1, --port, %q, --metrics-listen, 127.0.0.1:0], restart_delay: 50ms, shutdown_timeout: 1s}
      - node_id: c
        data_dir: %q
        engine: {connect_addr: %s, command: [%q, --host, 127.0.0.1, --port, %q, --metrics-listen, 127.0.0.1:0], restart_delay: 50ms, shutdown_timeout: 1s}
`, addresses[0], addresses[0], addresses[1], addresses[1], addresses[2], addresses[2],
		filepath.Join(dir, "a"), addresses[3], engineBin, strings.TrimPrefix(addresses[3], "127.0.0.1:"),
		filepath.Join(dir, "b"), addresses[4], engineBin, strings.TrimPrefix(addresses[4], "127.0.0.1:"),
		filepath.Join(dir, "c"), addresses[5], engineBin, strings.TrimPrefix(addresses[5], "127.0.0.1:"))
	manifestPath := filepath.Join(dir, "cluster.yaml")
	require.NoError(t, os.WriteFile(manifestPath, []byte(manifestText), 0600))
	m, err := manifest.Load(manifestPath)
	require.NoError(t, err)
	t.Setenv(manifestauth.TokenEnv, "join-process-token")
	start := func(args ...string) *rolloutProcess { return startRolloutProcess(t, replBin, args...) }
	baseArgs := func(id string) []string {
		return []string{"--manifest", manifestPath, "--node-id", id, "--state-dir", filepath.Join(dir, "state")}
	}
	processes := []*rolloutProcess{start(baseArgs("a")...), start(baseArgs("b")...), start(baseArgs("c")...)}
	proxyAddr := addresses[6]
	startRolloutProcess(t, proxyBin, "--manifest", manifestPath, "--listen", proxyAddr)
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	clients := make(map[string]replv1.ReplAdminServiceClient)
	for _, node := range m.Nodes {
		conn, err := grpc.NewClient(node.Repl.ConnectAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		clients[node.ID] = replv1.NewReplAdminServiceClient(conn)
	}
	wait := func(check func() bool) { require.Eventually(t, check, 20*time.Second, 50*time.Millisecond) }
	var leaderClient replv1.ReplAdminServiceClient
	waitForCluster := func() {
		wait(func() bool {
			leaderClient = nil
			for id := range clients {
				status, err := clients[id].GetManifestStatus(ctx, &replv1.GetManifestStatusRequest{ClusterId: m.ClusterID, ShardId: "main"})
				if err != nil || len(status.GetReplicas()) != 1 || !status.Replicas[0].Ready {
					return false
				}
				if status.Replicas[0].LeaderId == id && status.Replicas[0].HasQuorum {
					leaderClient = clients[id]
				}
			}
			return leaderClient != nil
		})
	}
	waitForCluster()
	set := func(key, value string) {
		cmd := exec.CommandContext(ctx, kvctlBin, "--address", proxyAddr, "set", key, value, "0")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	}
	set("before-a", "one")
	set("before-b", "two")

	dRepl, dEngine := addresses[7], freeAddress(t)
	dirD := filepath.Join(dir, "d")
	source := []string{"a", "b", "c"}
	dArgs := []string{"--learner", "--cluster-id", m.ClusterID, "--shard-id", "main", "--node-id", "d", "--repl-listen", dRepl, "--repl-connect", dRepl, "--engine-address", dEngine, "--data-dir", dirD}
	for _, arg := range []string{engineBin, "--host", "127.0.0.1", "--port", strings.TrimPrefix(dEngine, "127.0.0.1:"), "--metrics-listen", "127.0.0.1:0"} {
		dArgs = append(dArgs, "--engine-command="+arg)
	}
	for _, id := range source {
		node, err := m.FindNode(id)
		require.NoError(t, err)
		dArgs = append(dArgs, "--source-peer="+id+"="+node.Repl.ConnectAddr)
	}
	d := startRolloutProcess(t, replBin, dArgs...)
	dConn, err := grpc.NewClient(dRepl, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { dConn.Close() })
	dAdmin := replv1.NewReplAdminServiceClient(dConn)
	dEngineConn, err := grpc.NewClient(dEngine, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { dEngineConn.Close() })
	engine := enginev1.NewEngineServiceClient(dEngineConn)
	kv := kvv1.NewKVServiceClient(dEngineConn)
	readD := func(key, value string) bool {
		got, err := kv.Get(ctx, &kvv1.GetRequest{Key: []byte(key)})
		return err == nil && string(got.Value) == value
	}
	localD := func() *replv1.ManifestReplicaStatus {
		s, err := dAdmin.GetManifestStatus(ctx, &replv1.GetManifestStatusRequest{ClusterId: m.ClusterID, ShardId: "main"})
		if err != nil || len(s.GetReplicas()) != 1 {
			return nil
		}
		return s.Replicas[0]
	}
	wait(func() bool {
		_, err := engine.GetOffset(ctx, &enginev1.GetOffsetRequest{})
		return err == nil && localD().GetPid() > 0
	})
	before := localD()
	require.Positive(t, before.GetPid())
	require.False(t, before.GetReady())
	_, err = kv.Get(ctx, &kvv1.GetRequest{Key: []byte("before-a")})
	require.Equal(t, codes.Unavailable, status.Code(err))
	req := &replv1.JoinShardRequest{ClusterId: m.ClusterID, ShardId: "main", OperationId: "join-d-1", Revision: m.Revision(),
		SourceVoters: source, NodeId: "d", ReplAddress: dRepl, EngineAddress: dEngine, DataDir: dirD,
		EngineCommand: []string{engineBin}, SourceNodeIds: source, SourceReplAddresses: []string{addresses[0], addresses[1], addresses[2]}}
	signed, err := manifestauth.Sign(ctx, ManifestTokenEnvValue(), replv1.ReplAdminService_JoinShard_FullMethodName, req)
	require.NoError(t, err)
	response, err := leaderClient.JoinShard(signed, req)
	require.NoError(t, err)
	require.Equal(t, replv1.JoinPhase_JOIN_PHASE_LEARNER, response.Phase)
	require.Positive(t, response.CatchupIndex)
	require.Positive(t, response.CatchupOffset)
	set("during-d", "in-flight")
	statusRequest := &replv1.GetJoinStatusRequest{ClusterId: m.ClusterID, ShardId: "main", OperationId: req.OperationId, NodeId: "d"}
	var joined *replv1.GetJoinStatusResponse
	wait(func() bool {
		signed, _ := manifestauth.Sign(ctx, ManifestTokenEnvValue(), replv1.ReplAdminService_GetJoinStatus_FullMethodName, statusRequest)
		response, err := leaderClient.GetJoinStatus(signed, statusRequest)
		if err == nil && response.Phase == replv1.JoinPhase_JOIN_PHASE_COMPLETED {
			joined = response
			return true
		}
		if err == nil && response.GetReason() != "" {
			t.Logf("join phase=%s reason=%s target=%v", response.Phase, response.Reason, response.Target)
		}
		return false
	})
	require.True(t, joined.Target.GetReady())
	require.Equal(t, "d", joined.Target.NodeId)
	require.GreaterOrEqual(t, joined.Target.AppliedOffset, response.CatchupOffset)
	require.GreaterOrEqual(t, joined.Target.RaftIndex, response.CatchupIndex)
	require.True(t, readD("before-a", "one"))
	require.True(t, readD("before-b", "two"))
	signed, err = manifestauth.Sign(ctx, ManifestTokenEnvValue(), replv1.ReplAdminService_JoinShard_FullMethodName, req)
	require.NoError(t, err)
	repeated, err := leaderClient.JoinShard(signed, req)
	require.NoError(t, err)
	require.Equal(t, replv1.JoinPhase_JOIN_PHASE_COMPLETED, repeated.Phase)
	set("after-d", "three")
	allValuesOnD := func() bool {
		return readD("before-a", "one") && readD("before-b", "two") && readD("during-d", "in-flight") && readD("after-d", "three")
	}
	wait(allValuesOnD)
	for _, p := range processes {
		p.killAndWait(t)
	}
	d.killAndWait(t)
	// This single-shard proxy knows A-C only. Elect a leader there first.
	for _, id := range source {
		start(baseArgs(id)...)
	}
	waitForCluster()
	startRolloutProcess(t, replBin, dArgs...)
	wait(func() bool {
		after := localD()
		return after.GetReady() && after.GetPid() > 0 && after.Pid != before.Pid && allValuesOnD()
	})
	signed, err = manifestauth.Sign(ctx, ManifestTokenEnvValue(), replv1.ReplAdminService_JoinShard_FullMethodName, req)
	require.NoError(t, err)
	repeated, err = leaderClient.JoinShard(signed, req)
	require.NoError(t, err)
	require.Equal(t, replv1.JoinPhase_JOIN_PHASE_COMPLETED, repeated.Phase)
	require.True(t, repeated.Target.GetReady())
	set("restarted", "four")
	wait(func() bool { return readD("restarted", "four") })
	cmd := exec.CommandContext(ctx, kvctlBin, "--address", proxyAddr, "get", "during-d")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), `value: "in-flight"`)
}

func ManifestTokenEnvValue() string { return "join-process-token" }
