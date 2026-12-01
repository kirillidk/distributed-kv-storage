//go:build unix

package main

import (
	"context"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Exercise the actual peer routes, including connections established before a
// partition. A simulator-only test would miss accidental direct Raft traffic.
func TestDemoFailoverAndRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("starts three local repl and engine processes")
	}
	bin := t.TempDir()
	build := exec.Command("go", "build", "-o", bin+"/", "../../cmd/repl", "../../cmd/kv-engine")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build demo processes: %s: %v", out, err)
	}
	c, err := newCluster(t.TempDir(), filepath.Join(bin, "repl"), filepath.Join(bin, "kv-engine"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)

	leader := func(exclude int) int {
		c.mu.Lock()
		defer c.mu.Unlock()
		for i, n := range c.nodes {
			if i != exclude && n.Leader {
				return i
			}
		}
		return -1
	}
	write := func(value string) error {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		return c.write(ctx, "demo/check", value)
	}
	values := func(expected [nodeCount]string) bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		for i, r := range c.read(ctx, "demo/check") {
			if r.Code != "OK" || r.Value != expected[i] {
				return false
			}
		}
		return true
	}

	eventually(t, "initial write", func() bool { return write("before") == nil })
	eventually(t, "replication", func() bool { return values([3]string{"before", "before", "before"}) })
	old := leader(-1)
	if old < 0 {
		t.Fatal("no initial leader")
	}
	c.setNetwork(old, false)
	eventually(t, "leader in majority", func() bool { return leader(old) >= 0 && write("after") == nil })
	split := [3]string{"after", "after", "after"}
	split[old] = "before"
	eventually(t, "isolated replica keeps previous value", func() bool { return values(split) })

	other := (old + 1) % nodeCount
	c.setNetwork(other, false)
	c.setNetwork(old, true)
	for _, l := range c.links {
		if l.Up != (l.A != other && l.B != other) {
			t.Fatal("healing one node changed another node's isolation")
		}
	}
	c.setNetwork(other, true)
	eventually(t, "replicas catch up", func() bool { return values([3]string{"after", "after", "after"}) })
	c.setRate(10)
	eventually(t, "load commits", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		h := c.metrics.history
		return len(h) > 0 && h[len(h)-1].OK > 0
	})
	old = leader(-1)
	if old < 0 {
		t.Fatal("no leader before crash")
	}
	if err := c.kill(old); err != nil {
		t.Fatal(err)
	}
	eventually(t, "writes after leader crash", func() bool { return leader(old) >= 0 && write("durable") == nil })
	next := leader(old)
	if next < 0 {
		t.Fatal("no leader before second crash")
	}
	if err := c.kill(next); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	err = c.write(ctx, "demo/no-quorum", "unconfirmed")
	cancel()
	if err == nil {
		t.Fatal("write succeeded without quorum")
	}
	eventually(t, "load reports errors without quorum", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		h := c.metrics.history
		return len(h) > 0 && h[len(h)-1].Failed > 0 && h[len(h)-1].OK == 0
	})
	c.setRate(0)
	for _, i := range []int{old, next} {
		if err := c.start(i); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "durable value after restart", func() bool { return values([3]string{"durable", "durable", "durable"}) })
}

func eventually(t *testing.T, want string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", want)
}
