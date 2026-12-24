//go:build unix

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/api/sharding"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestDirectPeerManifest(t *testing.T) {
	path := testManifest(t)
	source, err := manifest.Load(path)
	require.NoError(t, err)
	c := &cluster{clusterOptions: clusterOptions{directPeers: true}, cancel: func() {}}
	t.Cleanup(c.close)
	require.NoError(t, c.configure(t.TempDir(), path))
	require.Len(t, c.links, 5)
	for _, link := range c.links {
		require.Nil(t, link.forward)
		require.Nil(t, link.reverse)
		require.True(t, link.Up)
	}
	for _, node := range c.nodes {
		require.Equal(t, c.nodes[0].manifest, node.manifest)
	}
	snapshot, err := manifest.Load(c.nodes[0].manifest)
	require.NoError(t, err)
	require.Equal(t, source.TopologyRevision(), snapshot.TopologyRevision())
	require.Equal(t, source.Revision(), snapshot.Revision())
	require.ErrorContains(t, c.setNetwork(0, false), directPeersMessage)
	require.False(t, c.nodes[0].Isolated)
}

type finalFixture struct {
	dir             string
	paths           map[string]string
	manifests       map[string]*manifest.Manifest
	ui, proxy, stat string
	metrics         map[replicaID]string
	ports           []string
}

func newFinalFixture(t *testing.T) finalFixture {
	t.Helper()
	f := finalFixture{
		dir: t.TempDir(), paths: make(map[string]string), manifests: make(map[string]*manifest.Manifest),
	}
	var held []net.Listener
	defer func() {
		for _, listener := range held {
			listener.Close()
		}
	}()
	reserve := func() string {
		// Keep service listeners out of the ephemeral range used by engine
		// metrics and outgoing TCP connections during startup.
		for range 100 {
			addr := fmt.Sprintf("127.0.0.1:%d", 10000+rand.IntN(6000))
			listener, err := net.Listen("tcp4", addr)
			if err == nil {
				held = append(held, listener)
				f.ports = append(f.ports, addr)
				return addr
			}
		}
		t.Fatal("no free local test ports")
		return ""
	}
	f.ui, f.proxy, f.stat = reserve(), reserve(), reserve()
	nodes := map[string]string{}
	engines := make(map[replicaID]string)
	f.metrics = make(map[replicaID]string)
	for _, name := range []string{"base", "selected", "column", "with-d"} {
		m, err := manifest.Load("../../examples/" + name + ".yaml")
		require.NoError(t, err)
		// Keep the process tests small. The first three shards cover both
		// rollout steps (0 and 1, then 2) and the addition of column D.
		require.GreaterOrEqual(t, len(m.Shards), 3)
		m.Shards = m.Shards[:3]
		used := make(map[string]bool)
		for _, shard := range m.Shards {
			for _, r := range shard.Replicas {
				used[r.NodeID] = true
			}
		}
		m.Nodes = slices.DeleteFunc(m.Nodes, func(n manifest.Node) bool { return !used[n.ID] })
		for i, n := range m.Nodes {
			if nodes[n.ID] == "" {
				nodes[n.ID] = reserve()
			}
			n.Repl.ListenAddr, n.Repl.ConnectAddr = nodes[n.ID], nodes[n.ID]
			n.Repl.LogDir = filepath.Join(f.dir, "logs", n.ID)
			m.Nodes[i] = n
		}
		for _, shard := range m.Shards {
			for i := range shard.Replicas {
				r := &shard.Replicas[i]
				id := replicaID{r.NodeID, shard.ID}
				if engines[id] == "" {
					engines[id] = reserve()
				}
				r.DataDir = filepath.Join(f.dir, id.node, id.shard)
				r.Engine.ConnectAddr = engines[id]
				_, port, err := net.SplitHostPort(r.Engine.ConnectAddr)
				require.NoError(t, err)
				for j, arg := range r.Engine.Command {
					switch arg {
					case "--port":
						r.Engine.Command[j+1] = port
					case "--metrics-listen":
						if f.metrics[id] == "" {
							f.metrics[id] = reserve()
						}
						r.Engine.Command[j+1] = f.metrics[id]
					}
				}
			}
		}
		path := filepath.Join(f.dir, name+".yaml")
		data, err := m.ExpandedYAML()
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, data, 0600))
		f.paths[name], f.manifests[name] = path, m
	}
	return f
}

func (f finalFixture) run(ctx context.Context, final bool) error {
	_, port, _ := net.SplitHostPort(f.ui)
	uiPort, _ := strconv.Atoi(port)
	options := clusterOptions{directPeers: true, proxyAddress: f.proxy, stateDir: filepath.Join(f.dir, "repl-state")}
	var demo *finalDemo
	if final {
		demo = &finalDemo{statAddress: f.stat, dataDir: f.dir}
	}
	return run(ctx, uiPort, f.paths["base"], options, demo)
}

func (f finalFixture) requirePortsReleased(t *testing.T) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, addr := range f.ports {
			l, err := net.Listen("tcp4", addr)
			require.NoError(c, err, "endpoint %s is still in use", addr)
			l.Close()
		}
	}, 4*time.Second, 100*time.Millisecond)
}

func TestFinalDemoRollout(t *testing.T) {
	if testing.Short() {
		t.Skip("starts nine local repl nodes, nine engines, grpc-proxy and clusterstat")
	}
	bin := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin+"/", "../../cmd/repl", "../../cmd/kvctl", "../../cmd/kv-engine", "../../cmd/grpc-proxy", "../../cmd/clusterstat")
	output, err := build.CombinedOutput()
	require.NoError(t, err, "%s", output)
	path := bin + string(os.PathListSeparator) + os.Getenv("PATH")
	t.Setenv("PATH", path)
	f := newFinalFixture(t)

	t.Run("occupied port", func(t *testing.T) {
		l, err := net.Listen("tcp4", f.stat)
		require.NoError(t, err)
		defer l.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		err = f.run(ctx, true)
		require.ErrorContains(t, err, "reserve demo endpoint "+f.stat)
	})
	f.requirePortsReleased(t)

	t.Run("partial startup", func(t *testing.T) {
		shim := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(shim, "clusterstat"), []byte("#!/bin/sh\nexit 17\n"), 0700))
		t.Setenv("PATH", shim+string(os.PathListSeparator)+path)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.ErrorContains(t, f.run(ctx, true), "clusterstat exited")
		f.requirePortsReleased(t)
	})

	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	conn, err := grpc.NewClient(f.proxy, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	require.NoError(t, err)
	defer conn.Close()
	proxy := kvv1.NewKVServiceClient(conn)
	wait := func(description string, fn func(*assert.CollectT)) {
		t.Helper()
		require.EventuallyWithT(t, fn, 12*time.Second, 100*time.Millisecond, description)
	}
	readUI := func(c *assert.CollectT) map[string]json.RawMessage {
		res, err := client.Get("http://" + f.ui + "/api/state")
		require.NoError(c, err)
		defer res.Body.Close()
		require.Equal(c, http.StatusOK, res.StatusCode)
		var state map[string]json.RawMessage
		require.NoError(c, json.NewDecoder(res.Body).Decode(&state))
		return state
	}
	start := func(final bool) func() {
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() { result <- f.run(ctx, final) }()
		stop := sync.OnceFunc(func() {
			cancel()
			select {
			case err := <-result:
				require.NoError(t, err)
			case <-time.After(20 * time.Second):
				t.Fatal("emulator did not exit")
			}
			f.requirePortsReleased(t)
		})
		t.Cleanup(stop)
		wait("emulator UI ready", func(c *assert.CollectT) {
			select {
			case err := <-result:
				result <- err
				require.FailNow(c, "emulator failed", "%v", err)
			default:
			}
			require.JSONEq(c, "true", string(readUI(c)["direct_peers"]))
		})
		return stop
	}
	action := func(body string, want int) string {
		t.Helper()
		res, err := client.Post("http://"+f.ui+"/api/action", "application/json", strings.NewReader(body))
		require.NoError(t, err)
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.Equal(t, want, res.StatusCode, "%s", data)
		return string(data)
	}

	snapshot := func(name string, generation uint64) map[replicaID]int64 {
		t.Helper()
		m := f.manifests[name]
		var pids map[replicaID]int64
		wait("all replicas ready for "+name, func(c *assert.CollectT) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			state, err := getManifestStatus(ctx, client, f.stat, "")
			require.NoError(c, err)
			require.Equal(c, m.Coordinator(), state.GetNodeId())
			require.Equal(c, m.Revision(), state.GetCurrentRevision())
			require.Equal(c, generation, state.GetOperation().GetGeneration())
			if generation != 0 {
				require.Equal(c, replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_COMPLETED, state.GetOperation().GetPhase())
				require.Equal(c, m.Revision(), state.GetOperation().GetRevision())
			}
			next := make(map[replicaID]int64)
			leaders := make(map[string]int)
			for _, n := range m.Nodes {
				state, err := getManifestStatus(ctx, client, f.stat, n.ID)
				require.NoError(c, err)
				require.Equal(c, n.ID, state.GetNodeId())
				require.Equal(c, m.TopologyRevision(), state.GetTopologyRevision())
				require.Len(c, state.GetReplicas(), 1)
				expected := make(map[string]manifest.Engine)
				for _, r := range m.LocalReplicas(n.ID) {
					expected[r.Shard.ShardID] = r.Engine
				}
				for _, r := range state.GetReplicas() {
					id := replicaID{n.ID, r.GetShardId()}
					require.True(c, r.GetReady(), id)
					require.Positive(c, r.GetPid(), id)
					require.Equal(c, expected[id.shard].Revision(), r.GetEngineRevision(), id)
					require.GreaterOrEqual(c, r.GetAppliedOffset(), r.GetRecoveryOffset(), id)
					if r.GetHasQuorum() && r.GetLeaderId() == n.ID {
						leaders[id.shard]++
					}
					next[id] = r.GetPid()
				}
			}
			require.Len(c, next, 9)
			for _, shard := range m.Shards {
				require.Equal(c, 1, leaders[shard.ID], shard.ID)
			}
			pids = next
		})
		return pids
	}

	stop := start(true)
	initial := snapshot("base", 0)
	initialUI := make(map[string]json.RawMessage)
	res, err := client.Get("http://" + f.ui + "/api/state")
	require.NoError(t, err)
	require.NoError(t, json.NewDecoder(res.Body).Decode(&initialUI))
	res.Body.Close()
	for _, op := range []string{"isolate", "reconnect"} {
		require.Contains(t, action(fmt.Sprintf("{\"action\":%q,\"index\":0}", op), http.StatusConflict), directPeersMessage)
	}
	wait("direct topology is unchanged", func(c *assert.CollectT) {
		state := readUI(c)
		require.JSONEq(c, string(initialUI["links"]), string(state["links"]))
		require.JSONEq(c, string(initialUI["nodes"]), string(state["nodes"]))
	})

	tokenPath := filepath.Join(f.dir, "manifest-token")
	token, err := os.ReadFile(tokenPath)
	require.NoError(t, err)
	info, err := os.Stat(tokenPath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
	apply := func(desired, secret string) (string, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, filepath.Join(bin, "kvctl"), "_apply", "--timeout", "25s", "-f", f.paths[desired])
		cmd.Stdin = strings.NewReader("y\n")
		cmd.Env = append(os.Environ(), manifestTokenEnv+"="+secret)
		output, err := cmd.CombinedOutput()
		return string(output), err
	}
	logs, err := apply("selected", "incorrect")
	require.Error(t, err)
	require.Contains(t, logs, "Unauthenticated")

	action("{\"action\":\"write\",\"key\":\"from-ui\",\"value\":\"proxied\"}", http.StatusOK)
	payload := "{\"records\":[\"" + strings.Repeat("order:paid;", 744) + "\"]}"
	keys := []struct{ key, value string }{
		{"order-0", "paid"}, {"order-1", "packed"}, {"order-3", "shipped"}, {"from-ui", "proxied"}, {"demo-json-4", payload},
	}
	require.EqualValues(t, 1, sharding.ForKey([]byte("demo-json-4"), 3))
	shards := make(map[uint32]bool)
	for i, item := range keys {
		if i < 3 {
			shards[sharding.ForKey([]byte(item.key), 3)] = true
		}
		wait("write "+item.key, func(c *assert.CollectT) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err := proxy.Set(ctx, &kvv1.SetRequest{Key: []byte(item.key), Value: []byte(item.value)})
			require.NoError(c, err)
		})
	}
	require.Len(t, shards, 3)
	checkKeys := func() {
		t.Helper()
		for _, item := range keys {
			wait("read "+item.key, func(c *assert.CollectT) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				got, err := proxy.Get(ctx, &kvv1.GetRequest{Key: []byte(item.key)})
				require.NoError(c, err)
				require.Equal(c, item.value, string(got.GetValue()))
			})
		}
	}
	checkKeys()
	action("{\"action\":\"load\",\"rate\":12}", http.StatusOK)
	wait("load wrote through proxy", func(c *assert.CollectT) {
		state := readUI(c)
		var shards []struct{ History []sample }
		require.NoError(c, json.Unmarshal(state["shards"], &shards))
		for _, shard := range shards {
			for _, period := range shard.History {
				if period.OK > 0 {
					return
				}
			}
		}
		require.FailNow(c, "no acknowledged load writes")
	})

	readMetrics := func(c *assert.CollectT, node string) map[string]float64 {
		id := replicaID{node, "shard-1"}
		res, err := client.Get("http://" + f.metrics[id] + "/metrics")
		require.NoError(c, err)
		defer res.Body.Close()
		require.Equal(c, http.StatusOK, res.StatusCode)
		body, err := io.ReadAll(res.Body)
		require.NoError(c, err)
		metrics := make(map[string]float64)
		for _, line := range strings.Split(string(body), "\n") {
			if strings.HasPrefix(line, "kvengine_") {
				name, value, ok := strings.Cut(line, " ")
				if ok {
					parsed, err := strconv.ParseFloat(value, 64)
					require.NoError(c, err)
					metrics[name] = parsed
				}
			}
		}
		return metrics
	}

	previous := initial
	for _, step := range []struct {
		desired    string
		generation uint64
		changed    []replicaID
	}{
		{"selected", 1, []replicaID{{"shard-0-c", "shard-0"}, {"shard-1-c", "shard-1"}}},
		{"column", 2, []replicaID{{"shard-2-c", "shard-2"}}},
		{"column", 2, nil},
	} {
		logs, err := apply(step.desired, strings.TrimSpace(string(token)))
		require.NoError(t, err, "%s", logs)
		next := snapshot(step.desired, step.generation)
		var changed []replicaID
		for id, pid := range next {
			if previous[id] != pid {
				changed = append(changed, id)
			}
		}
		require.ElementsMatch(t, step.changed, changed)
		t.Logf("%s generation=%d replaced=%v", step.desired, step.generation, changed)
		checkKeys()
		previous = next
		if step.desired == "selected" {
			action("{\"action\":\"load\",\"rate\":0}", http.StatusOK)
			wait("replicas with the same data report different stored sizes", func(c *assert.CollectT) {
				a := readMetrics(c, "shard-1-a")
				b := readMetrics(c, "shard-1-b")
				cMetrics := readMetrics(c, "shard-1-c")
				require.Equal(c, float64(128<<20), a["kvengine_memory_limit_bytes"])
				require.Equal(c, float64(128<<20), b["kvengine_memory_limit_bytes"])
				require.Equal(c, float64(128<<20), cMetrics["kvengine_memory_limit_bytes"])
				require.Positive(c, b["kvengine_applied_offset_bytes"])
				require.Equal(c, b["kvengine_applied_offset_bytes"], cMetrics["kvengine_applied_offset_bytes"])
				require.GreaterOrEqual(c, b["kvengine_value_logical_bytes"], float64(len(payload)))
				require.Equal(c, b["kvengine_value_logical_bytes"], cMetrics["kvengine_value_logical_bytes"])
				require.Equal(c, b["kvengine_value_logical_bytes"], b["kvengine_value_stored_bytes"])
				require.Less(c, cMetrics["kvengine_value_stored_bytes"], b["kvengine_value_stored_bytes"])
			})
		}
	}
	stop()
	for _, pid := range previous {
		require.ErrorIs(t, syscall.Kill(int(pid), 0), syscall.ESRCH)
	}

	stop = start(true)
	snapshot("column", 2)
	checkKeys()
	retainedToken, err := os.ReadFile(tokenPath)
	require.NoError(t, err)
	require.True(t, string(retainedToken) == string(token), "manifest token changed after restart")

	action("{\"action\":\"proof\"}", http.StatusOK)
	wait("durability proof with direct peers", func(c *assert.CollectT) {
		var result proofState
		require.NoError(c, json.Unmarshal(readUI(c)["proof"], &result))
		require.Equal(c, "verified", result.Stage, "%s", result.Message)
		require.Len(c, result.Results, 3)
		for _, row := range result.Results {
			require.Len(c, row.Readings, 3)
			for _, replica := range row.Readings {
				require.Equal(c, "OK", replica.Code)
				require.Equal(c, row.Value, replica.Value)
			}
		}
	})
	snapshot("column", 2)
	checkKeys()
	logs, err = apply("base", strings.TrimSpace(string(token)))
	require.NoError(t, err, "%s", logs)
	snapshot("base", 3)

	// Keep the first target offline until the coordinator has durably accepted
	// the operation, then restart the whole demo while the rollout is running.
	action("{\"action\":\"kill\",\"index\":5}", http.StatusOK)
	applyResult := make(chan error, 1)
	go func() {
		logs, err := apply("selected", strings.TrimSpace(string(token)))
		if err != nil {
			err = fmt.Errorf("%w: %s", err, logs)
		}
		applyResult <- err
	}()
	wait("coordinator accepted the pending rollout", func(c *assert.CollectT) {
		state, err := getManifestStatus(t.Context(), client, f.stat, "")
		require.NoError(c, err)
		require.Equal(c, f.manifests["base"].Revision(), state.GetCurrentRevision())
		require.Equal(c, f.manifests["selected"].Revision(), state.GetOperation().GetRevision())
		require.Equal(c, uint64(4), state.GetOperation().GetGeneration())
		require.Equal(c, replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING, state.GetOperation().GetPhase())
		require.Zero(c, state.GetOperation().GetCompleted())
	})
	stop()

	stop = start(true)
	snapshot("selected", 4)
	select {
	case err := <-applyResult:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("CLI did not observe the resumed rollout")
	}
	checkKeys()
	logs, err = apply("base", strings.TrimSpace(string(token)))
	require.NoError(t, err, "%s", logs)
	snapshot("base", 5)
	stop()

	stop = start(false)
	wait("engines ready while proxy is absent", func(c *assert.CollectT) {
		var shards []struct{ Replicas []replicaState }
		require.NoError(c, json.Unmarshal(readUI(c)["shards"], &shards))
		require.Len(c, shards, 3)
		for _, s := range shards {
			leaders := 0
			for _, r := range s.Replicas {
				require.True(c, r.Ready)
				if r.Leader {
					leaders++
				}
			}
			require.Equal(c, 1, leaders)
		}
	})
	action("{\"action\":\"write\",\"key\":\"order-0\",\"value\":\"must-not-write\"}", http.StatusServiceUnavailable)
	var read struct{ Readings []reading }
	require.NoError(t, json.Unmarshal([]byte(action("{\"action\":\"read\",\"key\":\"order-0\"}", http.StatusOK)), &read))
	require.Len(t, read.Readings, 3)
	for _, row := range read.Readings {
		require.Equal(t, "OK", row.Code)
		require.Equal(t, "paid", row.Value)
	}
	stop()
}

func TestFinalDemoWaitsForResumedRollout(t *testing.T) {
	f := newFinalFixture(t)
	d := finalDemo{statAddress: f.stat, dataDir: f.dir}
	require.NoError(t, d.configure(f.paths["base"], &clusterOptions{directPeers: true, proxyAddress: f.proxy}))
	base, selected := f.manifests["base"], f.manifests["selected"]
	// Between batches all nine engines can be ready, but only the first
	// target has been replaced. The operator must wait before the next apply.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		node := r.URL.Query().Get("node_id")
		state := &replv1.GetManifestStatusResponse{NodeId: node, TopologyRevision: selected.TopologyRevision()}
		if node == "" {
			state.NodeId = selected.Coordinator()
			state.CurrentRevision = base.Revision()
			state.Operation = &replv1.ManifestOperation{
				Phase:    replv1.ManifestOperationPhase_MANIFEST_OPERATION_PHASE_RUNNING,
				Revision: selected.Revision(), Generation: 1, Completed: 1, Total: 2,
			}
		} else {
			for _, replica := range base.LocalReplicas(node) {
				id := replicaID{node, replica.Shard.ShardID}
				revision := replica.Engine.Revision()
				if id == (replicaID{"shard-0-c", "shard-0"}) {
					revision = d.revisions[selected.Revision()][id]
				}
				state.Replicas = append(state.Replicas, &replv1.ManifestReplicaStatus{
					ShardId: id.shard, ColumnId: node[len(node)-1:], Pid: 1, Ready: true,
					LeaderId: selected.Coordinator(), HasQuorum: node == selected.Coordinator(), EngineRevision: revision,
				})
			}
		}
		body, err := protojson.Marshal(state)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(body)
	}))
	defer server.Close()
	d.statAddress = server.Listener.Addr().String()
	_, err := d.readyState(t.Context(), server.Client())
	require.ErrorContains(t, err, "1/2")
}
