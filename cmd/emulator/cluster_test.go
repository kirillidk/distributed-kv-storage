//go:build unix

package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"github.com/kirillidk/distributed-kv-storage/api/sharding"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gopkg.in/yaml.v3"
)

// Exercise the checked-in placement without sharing the demo's ports or WAL.
func testManifest(t *testing.T) string {
	t.Helper()
	m, err := manifest.Load("../../examples/demo.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var listeners []net.Listener
	defer func() {
		for _, l := range listeners {
			l.Close()
		}
	}()
	// Repl and engine listeners are reopened by child processes. Keep their
	// ports outside the ephemeral pool used by metrics and outbound RPCs.
	reserve := func() string {
		for range 100 {
			addr := fmt.Sprintf("127.0.0.1:%d", 10000+rand.IntN(6000))
			l, err := net.Listen("tcp4", addr)
			if err == nil {
				listeners = append(listeners, l)
				return addr
			}
		}
		t.Fatal("no free local test ports")
		return ""
	}
	for i := range m.Nodes {
		addr := reserve()
		m.Nodes[i].Repl = manifest.Repl{ListenAddr: addr, ConnectAddr: addr}
	}
	dir := t.TempDir()
	for _, sh := range m.Shards {
		for j := range sh.Replicas {
			r := &sh.Replicas[j]
			r.DataDir = filepath.Join(dir, r.NodeID, sh.ID)
			r.Engine.ConnectAddr = reserve()
			_, port, _ := net.SplitHostPort(r.Engine.ConnectAddr)
			for k, arg := range r.Engine.Command {
				switch arg {
				case "--port":
					r.Engine.Command[k+1] = port
				case "--metrics-listen":
					// No test client needs a fixed metrics port. Let the engine
					// bind it after all peer proxy listeners have opened.
					r.Engine.Command[k+1] = "127.0.0.1:0"
				}
			}
		}
	}
	data, err := yaml.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "cluster.yaml")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLargeDemoManifest(t *testing.T) {
	m, err := manifest.Load("../../examples/demo-large.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Nodes) != 3*len(m.Shards) || len(m.Nodes) <= 6 {
		t.Fatalf("unexpected large demo: %d nodes, %d shards", len(m.Nodes), len(m.Shards))
	}
	seen := map[string]bool{}
	keys := loadKeys(len(m.Shards), 32)
	for i, sh := range m.SortedShards() {
		if len(sh.Replicas) != 3 || len(keys[i]) != 32 {
			t.Fatalf("wrong replica or key count for %s", sh.ID)
		}
		for _, r := range sh.Replicas {
			if seen[r.NodeID] {
				t.Fatalf("node %s used twice", r.NodeID)
			}
			seen[r.NodeID] = true
		}
		for _, key := range keys[i] {
			if sharding.ForKey([]byte(key), uint32(len(m.Shards))) != uint32(i) {
				t.Fatalf("key %q outside %s", key, sh.ID)
			}
		}
	}
}

// Exercise the network with overlapping groups without opening hundreds
// of sockets in CI. The middle two nodes share a link across both shards.
func TestDemoLinks(t *testing.T) {
	c := &cluster{cancel: func() {}}
	t.Cleanup(c.close)
	if err := c.configure(t.TempDir(), testManifest(t)); err != nil {
		t.Fatal(err)
	}
	if len(c.links) != 5 {
		t.Fatalf("got %d links", len(c.links))
	}
	c.setNetwork(0, false)
	down := 0
	for _, l := range c.links {
		if l.A == 0 && l.B == 3 {
			t.Fatal("proxy between unrelated nodes")
		}
		if !l.Up {
			down++
		}
	}
	if down != 2 {
		t.Fatalf("isolation disabled %d links", down)
	}
}

func TestSingleNodeManifest(t *testing.T) {
	path := testManifest(t)
	m, err := manifest.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	m.Nodes = m.Nodes[:1]
	m.Nodes[0].ID = "solo"
	m.Shards = m.Shards[:1]
	m.Shards[0].ID = "orders"
	m.Shards[0].Replicas = m.Shards[0].Replicas[:1]
	m.Shards[0].Replicas[0].NodeID = "solo"
	m.Shards[0].Replicas[0].ColumnID = "west"
	data, err := yaml.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	c := &cluster{cancel: func() {}}
	t.Cleanup(c.close)
	if err := c.configure(t.TempDir(), path); err != nil {
		t.Fatal(err)
	}
	if len(c.nodes) != 1 || c.nodes[0].Name != "solo" || len(c.links) != 0 ||
		len(c.shards) != 1 || c.shardForKey("key").ID != "orders" || len(c.shards[0].Replicas) != 1 {
		t.Fatal("configured topology differs from manifest")
	}
	if got := c.shards[0].Replicas[0].Column; got != "west" {
		t.Fatalf("replica column = %q, want west", got)
	}
}

func TestDemoFailoverAndRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("starts four local repl processes and six engines")
	}
	bin := t.TempDir()
	build := exec.Command("go", "build", "-o", bin+"/", "../../cmd/repl", "../../cmd/kv-engine")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build demo processes: %s: %v", out, err)
	}
	c, err := newCluster(t.TempDir(), filepath.Join(bin, "repl"), testManifest(t), clusterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	a, b := c.shards[0], c.shards[1]
	write := func(group *shard, value string) error {
		ctx, cancel := context.WithTimeout(t.Context(), 1200*time.Millisecond)
		defer cancel()
		return c.write(ctx, group.Key, value)
	}
	values := func(group *shard, expected map[int]string) bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		rows := c.read(ctx, group.Key)
		if len(rows) != 3 {
			t.Fatalf("%s has %d readings", group.ID, len(rows))
		}
		for i, row := range rows {
			if row.Code != "OK" || row.Value != expected[group.Replicas[i].Node] {
				return false
			}
		}
		return true
	}
	all := func(value string) map[int]string { return map[int]string{0: value, 1: value, 2: value, 3: value} }

	eventually(t, "both shards writable", func() bool { return write(a, "before") == nil && write(b, "before") == nil })
	eventually(t, "all replicas applied", func() bool { return values(a, all("before")) && values(b, all("before")) })
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	_, err = kvv1.NewKVServiceClient(b.Replicas[0].engine).Get(ctx, &kvv1.GetRequest{Key: []byte(a.Key)})
	cancel()
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("wrong shard accepted key: %v", err)
	}

	old := -1
	eventually(t, "observe initial leader", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, r := range a.Replicas {
			if r.Leader {
				old = r.Node
				return true
			}
		}
		return false
	})
	c.setNetwork(old, false)
	eventually(t, "RPC-based routing reaches majority", func() bool { return write(a, "after") == nil && write(b, "after") == nil })
	expected := all("after")
	expected[old] = "before"
	eventually(t, "isolated replica stays behind", func() bool { return values(a, expected) })
	if err := c.restore(); err != nil {
		t.Fatal(err)
	}
	eventually(t, "replicas catch up", func() bool { return values(a, all("after")) && values(b, all("after")) })

	if err := c.kill(old); err != nil {
		t.Fatal(err)
	}
	eventually(t, "one node failure preserves both shards", func() bool { return write(a, "one-failure") == nil && write(b, "one-failure") == nil })
	if err := c.restore(); err != nil {
		t.Fatal(err)
	}
	eventually(t, "restore before partial failure", func() bool { return values(a, all("one-failure")) && values(b, all("one-failure")) })
	for _, i := range []int{0, 1} {
		if err := c.kill(i); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "second shard retains a majority", func() bool { return write(b, "available") == nil })
	if err := write(a, "uncertain"); err == nil {
		t.Fatal("first shard confirmed without a majority")
	}

	c.configureLoad(100, 32, 1024)
	eventually(t, "load exposes partial availability", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if len(a.History) == 0 || len(b.History) == 0 {
			return false
		}
		return a.History[len(a.History)-1].Failed > 0 && b.History[len(b.History)-1].OK > 0
	})
	eventually(t, "configured key set and payload reach the engine", func() bool {
		c.mu.Lock()
		keys := append([]string(nil), b.LoadKeys...)
		c.mu.Unlock()
		if len(keys) != 32 {
			t.Fatalf("load has %d keys", len(keys))
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		rows := c.read(ctx, keys[0])
		// node-3 and node-4 are the surviving members of shard-b.
		return rows[1].Code == "OK" && rows[2].Code == "OK" && len(rows[1].Value) == 1024 && len(rows[2].Value) == 1024
	})
	c.configureLoad(maxLoadRate, 32, 1024)
	eventually(t, "high-rate accounting", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.activeLoad > loadConcurrencyPerShard*len(c.shards) {
			t.Fatal("generator exceeded concurrency limit")
		}
		h := b.History
		return len(h) > 0 && h[len(h)-1].Requested > 500 && h[len(h)-1].Sent > 0
	})
	// The proof must drain this load, terminate every old process, and restore
	// six replicas from the existing directories.
	c.controlMu.Lock()
	c.beginProof()
	c.controlMu.Unlock()
	eventually(t, "all processes stopped during proof", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.proof.Stage != "stopped" {
			return false
		}
		for _, n := range c.nodes {
			if n.Running || n.cmd != nil {
				t.Fatal("proof restarted while an old process was still running")
			}
		}
		return true
	})
	eventually(t, "cold restart verifies every replica", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.proof.Stage == "failed" {
			t.Fatal(c.proof.Message)
		}
		if c.proof.Stage != "verified" || c.busy {
			return false
		}
		if len(c.proof.Results) != 2 {
			t.Fatal("missing proof results")
		}
		for _, result := range c.proof.Results {
			if len(result.Readings) != 3 {
				t.Fatal("proof missed a replica")
			}
			for _, row := range result.Readings {
				if row.Code != "OK" || row.Value != result.Value {
					t.Fatal("proof accepted mismatching data")
				}
			}
		}
		return true
	})
	eventually(t, "ordinary keys also survive", func() bool { return values(b, all("available")) })
}

func eventually(t *testing.T, want string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", want)
}
