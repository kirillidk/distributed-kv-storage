//go:build unix

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/manifestauth"
	"github.com/kirillidk/distributed-kv-storage/api/sharding"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestFinalDemoColumn(t *testing.T) {
	if testing.Short() {
		t.Skip("runs twelve repl processes and twelve engines")
	}
	bin := t.TempDir()
	out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin+"/", "../../cmd/repl", "../../cmd/kvctl", "../../cmd/kv-engine", "../../cmd/grpc-proxy", "../../cmd/clusterstat").CombinedOutput()
	require.NoError(t, err, "%s", out)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	f := newFinalFixture(t)
	client := &http.Client{Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	wait := func(fn func(*assert.CollectT)) {
		t.Helper()
		require.EventuallyWithT(t, fn, 20*time.Second, 150*time.Millisecond)
	}
	start := func() func() {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- f.run(ctx, true) }()
		stop := sync.OnceFunc(func() { cancel(); require.NoError(t, <-done); f.requirePortsReleased(t) })
		t.Cleanup(stop)
		wait(func(c *assert.CollectT) {
			res, err := client.Get("http://" + f.ui + "/api/state")
			require.NoError(c, err)
			res.Body.Close()
		})
		return stop
	}
	stop := start()
	token, err := os.ReadFile(filepath.Join(f.dir, "manifest-token"))
	require.NoError(t, err)
	secret := strings.TrimSpace(string(token))
	apply := func(want string) {
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, filepath.Join(bin, "kvctl"), "_apply", "-f", f.paths[want])
		cmd.Stdin = strings.NewReader("y\n")
		cmd.Env = append(os.Environ(), manifestTokenEnv+"="+secret)
		output, err := cmd.CombinedOutput()
		t.Logf("apply %s\n%s", want, output)
		require.NoError(t, err)
	}
	dial := func(addr string) *grpc.ClientConn {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	proxy := kvv1.NewKVServiceClient(dial(f.proxy))
	checkProxy := func(order0 string) {
		t.Helper()
		for key, value := range map[string]string{"order-0": order0, "order-1": "packed", "order-3": "shipped"} {
			wait(func(c *assert.CollectT) {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				got, err := proxy.Get(ctx, &kvv1.GetRequest{Key: []byte(key)})
				require.NoError(c, err)
				require.Equal(c, value, string(got.Value))
			})
		}
	}
	require.NoError(t, seedFinal(t.Context(), f.proxy, f.paths["base"]))
	checkProxy("paid")
	apply("selected")
	checkProxy("paid")
	apply("column")
	checkProxy("paid")
	pids := func(name string) map[replicaID]int64 {
		m := f.manifests[name]
		result := make(map[replicaID]int64)
		wait(func(c *assert.CollectT) {
			for _, n := range m.Nodes {
				status, err := getManifestStatus(t.Context(), client, f.stat, n.ID)
				require.NoError(c, err)
				require.Equal(c, m.TopologyRevision(), status.TopologyRevision)
				require.Len(c, status.Replicas, 1)
				for _, r := range status.Replicas {
					require.True(c, r.Ready)
					require.False(c, r.Joint)
					require.Len(c, r.CommittedVoters, len(m.Shards[0].Replicas))
					require.Positive(c, r.Pid)
					result[replicaID{n.ID, r.ShardId}] = r.Pid
				}
			}
		})
		return result
	}
	before := pids("column")
	load := func(body string) {
		resp, err := client.Post("http://"+f.ui+"/api/action", "application/json", strings.NewReader(body))
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}
	load("{\"action\":\"load\",\"rate\":" + strconv.Itoa(finalLoadRate) + "}")
	apply("with-d")
	load("{\"action\":\"load\",\"rate\":0}")
	checkProxy("paid")
	// Let the last one-second sample include the in-flight requests.
	wait(func(c *assert.CollectT) {
		res, err := client.Get("http://" + f.ui + "/api/state")
		require.NoError(c, err)
		defer res.Body.Close()
		var state struct {
			Active int `json:"active_load"`
			Shards []struct{ History []sample }
		}
		require.NoError(c, json.NewDecoder(res.Body).Decode(&state))
		require.Zero(c, state.Active)
		var ok, failed, timeouts int
		for _, group := range state.Shards {
			require.NotEmpty(c, group.History)
			require.Zero(c, group.History[len(group.History)-1].Sent)
			for _, s := range group.History {
				ok += s.OK
				failed += s.Failed
				timeouts += s.Timeouts
			}
		}
		require.Positive(c, ok)
		t.Logf("sampled load during join: confirmed=%d failed=%d including timeouts=%d", ok, failed, timeouts)
	})
	after := pids("with-d")
	require.Len(t, after, 12)
	for id, pid := range before {
		require.Equal(t, pid, after[id])
	}
	t.Logf("nine PIDs preserved, expanded PIDs %v", after)
	apply("with-d")
	require.Equal(t, after, pids("with-d"))
	checkProxy("paid")
	m := f.manifests["with-d"]
	shard := m.SortedShards()[sharding.ForKey([]byte("order-0"), 3)]
	learner := shard.Replicas[3].NodeID
	checkD := func(order0 string) {
		wait(func(c *assert.CollectT) {
			res, err := client.Get("http://" + f.ui + "/api/state")
			require.NoError(c, err)
			defer res.Body.Close()
			var state struct {
				Nodes     []nodeState
				Dashboard *demoView
			}
			require.NoError(c, json.NewDecoder(res.Body).Decode(&state))
			require.Len(c, state.Nodes, 12)
			require.NotNil(c, state.Dashboard)
			require.Equal(c, m.Revision(), state.Dashboard.CurrentRevision)
			require.Len(c, state.Dashboard.Replicas[learner], 1)
			require.Equal(c, uint32(3), state.Dashboard.Operation.Done)
		})
		for key, value := range map[string]string{"order-0": order0, "order-1": "packed", "order-3": "shipped"} {
			shard := m.SortedShards()[sharding.ForKey([]byte(key), 3)]
			for _, r := range shard.Replicas {
				if r.Column() != "d" {
					continue
				}
				kv := kvv1.NewKVServiceClient(dial(r.Engine.ConnectAddr))
				got, err := kv.Get(t.Context(), &kvv1.GetRequest{Key: []byte(key)})
				require.NoError(t, err)
				require.Equal(t, value, string(got.Value))
			}
		}
	}
	checkD("paid")

	status, err := getManifestStatus(t.Context(), client, f.stat, learner)
	require.NoError(t, err)
	for _, r := range status.Replicas {
		if r.ShardId != shard.ID || r.LeaderId == learner {
			continue
		}
		node, err := m.FindNode(r.LeaderId)
		require.NoError(t, err)
		admin := replv1.NewReplAdminServiceClient(dial(node.Repl.ConnectAddr))
		req := &replv1.TransferShardLeadershipRequest{ClusterId: m.ClusterID, ShardId: shard.ID, NodeId: r.LeaderId, SuccessorId: learner, Term: r.Term}
		ctx, err := manifestauth.Sign(t.Context(), secret, replv1.ReplAdminService_TransferShardLeadership_FullMethodName, req)
		require.NoError(t, err)
		_, err = admin.TransferShardLeadership(ctx, req)
		require.NoError(t, err)
	}
	wait(func(c *assert.CollectT) {
		status, err := getManifestStatus(t.Context(), client, f.stat, learner)
		require.NoError(c, err)
		for _, r := range status.Replicas {
			if r.ShardId == shard.ID {
				require.Equal(c, learner, r.LeaderId)
				require.True(c, r.HasQuorum)
			}
		}
	})
	_, err = proxy.Set(t.Context(), &kvv1.SetRequest{Key: []byte("order-0"), Value: []byte("confirmed-on-d")})
	require.NoError(t, err)
	t.Logf("proxy write with D leading %s succeeded", shard.ID)
	stop()
	stop = start()
	pids("with-d")
	checkD("confirmed-on-d")
	checkProxy("confirmed-on-d")
	// Normal build changes still use the expanded membership.
	build := m.Canonical()
	target := &build.Shards[0].Replicas[3]
	oldPID := pids("with-d")[replicaID{target.NodeID, build.Shards[0].ID}]
	for i, arg := range target.Engine.Command {
		if arg == "--memory-limit-mib" {
			target.Engine.Command[i+1] = "96"
		}
	}
	data, err := build.ExpandedYAML()
	require.NoError(t, err)
	f.paths["build"] = filepath.Join(f.dir, "build.yaml")
	require.NoError(t, os.WriteFile(f.paths["build"], data, 0600))
	apply("build")
	require.NotEqual(t, oldPID, pids("with-d")[replicaID{target.NodeID, build.Shards[0].ID}])
	stop()
}
