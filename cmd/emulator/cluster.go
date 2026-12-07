//go:build unix

package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gopkg.in/yaml.v3"
)

const nodeCount = 4

type nodeState struct {
	Name     string `json:"name"`
	Running  bool   `json:"running"`
	Isolated bool   `json:"isolated"`
}

type node struct {
	nodeState
	manifest string
	cmd      *exec.Cmd
	exited   chan struct{}
	repl     *grpc.ClientConn
}

type replicaState struct {
	Node   int    `json:"node"`
	Ready  bool   `json:"ready"`
	Leader bool   `json:"leader"`
	Offset uint64 `json:"offset"`
}

type replica struct {
	replicaState
	engine *grpc.ClientConn
}

type shard struct {
	ID       string     `json:"id"`
	Key      string     `json:"key"`
	LoadKeys []string   `json:"-"`
	Replicas []*replica `json:"replicas"`
	History  []sample   `json:"history"`
	metrics  loadMetrics
	routeMu  sync.Mutex
	route    int
}

type link struct {
	A                int  `json:"a"`
	B                int  `json:"b"`
	Up               bool `json:"up"`
	forward, reverse *peerProxy
}

type event struct {
	Time time.Time `json:"time"`
	Text string    `json:"text"`
}

type cluster struct {
	mu         sync.Mutex
	controlMu  sync.Mutex
	ctx        context.Context
	busy       bool
	proof      proofState
	keyCount   int
	valueBytes int
	activeLoad int
	nodes      [nodeCount]node
	links      []*link
	shards     []*shard
	events     []event
	replBin    string
	rate       int
	workers    sync.WaitGroup
	cancel     context.CancelFunc
}

func (c *cluster) log(message string) {
	c.events = append(c.events, event{time.Now(), message})
	if len(c.events) > 60 {
		c.events = slices.Delete(c.events, 0, 1)
	}
}

func newCluster(dir, replBin, engineBin string) (*cluster, error) {
	ctx, cancel := context.WithCancel(context.Background())
	c := &cluster{replBin: replBin, cancel: cancel, ctx: ctx, keyCount: 256, valueBytes: 256}
	err := c.configure(dir, engineBin)
	if err == nil {
		for i := range c.nodes {
			if err = c.start(i); err != nil {
				break
			}
		}
	}
	if err != nil {
		c.close()
		return nil, err
	}
	c.workers.Go(func() { c.monitor(ctx) })
	c.workers.Go(func() { c.generateLoad(ctx) })
	return c, nil
}

func (c *cluster) configure(dir, engineBin string) error {
	// Reserve the endpoints until all real and proxy ports have been allocated.
	var reserved []net.Listener
	defer func() {
		for _, l := range reserved {
			l.Close()
		}
	}()
	topology := manifest.Manifest{Version: 1, ClusterID: "kv-lab"}
	reserve := func() (string, error) {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return "", err
		}
		reserved = append(reserved, l)
		return l.Addr().String(), nil
	}
	connect := grpc.WithTransportCredentials(insecure.NewCredentials())
	for i := range c.nodes {
		n := &c.nodes[i]
		n.Name = fmt.Sprintf("node-%d", i+1)
		addr, err := reserve()
		if err != nil {
			return err
		}
		n.repl, err = grpc.NewClient(addr, connect)
		if err != nil {
			return err
		}
		topology.Nodes = append(topology.Nodes, manifest.Node{ID: n.Name, Repl: manifest.Repl{ListenAddr: addr, ConnectAddr: addr}})
	}

	// Both groups tolerate one node failure and have independent majorities.
	placements := [][]int{{0, 1, 2}, {1, 2, 3}}
	for index, members := range placements {
		id := fmt.Sprintf("shard-%c", 'a'+index)
		group := &shard{ID: id, Key: exampleKey("demo/message", index, len(placements)), LoadKeys: loadKeys(index, len(placements), c.keyCount)}
		c.shards = append(c.shards, group)
		entry := manifest.Shard{ID: id}
		for _, i := range members {
			addr, err := reserve()
			if err != nil {
				return err
			}
			engine, err := grpc.NewClient(addr, connect)
			if err != nil {
				return err
			}
			group.Replicas = append(group.Replicas, &replica{replicaState: replicaState{Node: i}, engine: engine})
			_, port, _ := net.SplitHostPort(addr)
			n := &c.nodes[i]
			entry.Replicas = append(entry.Replicas, manifest.Replica{NodeID: n.Name, DataDir: filepath.Join(dir, n.Name, id), Engine: manifest.Engine{
				ConnectAddr: addr, Command: []string{engineBin, "--host", "127.0.0.1", "--port", port, "--metrics-listen", "127.0.0.1:0"},
				RestartDelay: manifest.Duration{Duration: time.Second}, ShutdownTimeout: manifest.Duration{Duration: time.Second},
			}})
		}
		topology.Shards = append(topology.Shards, entry)
	}

	var routes [nodeCount][nodeCount]string
	for i := range c.nodes {
		for j := i + 1; j < nodeCount; j++ {
			fwd, err := newProxy(topology.Nodes[j].Repl.ListenAddr)
			if err != nil {
				return err
			}
			rev, err := newProxy(topology.Nodes[i].Repl.ListenAddr)
			if err != nil {
				fwd.shutdown()
				return err
			}
			c.links = append(c.links, &link{A: i, B: j, Up: true, forward: fwd, reverse: rev})
			routes[i][j], routes[j][i] = fwd.Addr().String(), rev.Addr().String()
		}
	}
	for i := range c.nodes {
		for j := range topology.Nodes {
			addr := topology.Nodes[j].Repl.ListenAddr
			if i != j {
				addr = routes[i][j]
			}
			topology.Nodes[j].Repl.ConnectAddr = addr
		}
		path := filepath.Join(dir, c.nodes[i].Name+".yaml")
		if err := topology.Validate(); err != nil {
			return err
		}
		data, err := yaml.Marshal(topology)
		if err != nil {
			return err
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			return err
		}
		c.nodes[i].manifest = path
	}
	return nil
}

func (c *cluster) start(i int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ctx.Err(); err != nil {
		return err
	}
	n := &c.nodes[i]
	for n.cmd != nil && !n.Running {
		exited := n.exited
		c.mu.Unlock()
		<-exited
		c.mu.Lock()
	}
	if n.Running {
		return nil
	}
	if err := c.ctx.Err(); err != nil {
		return err
	}
	cmd := exec.Command(c.replBin, "--manifest", n.manifest, "--node-id", n.Name)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	n.cmd, n.Running, n.exited = cmd, true, make(chan struct{})
	c.log(n.Name + " запущена")
	c.workers.Go(func() {
		err := cmd.Wait()
		c.mu.Lock()
		defer c.mu.Unlock()
		// If repl itself exited unexpectedly, also stop its supervised engine.
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if n.Running {
			c.log(fmt.Sprintf("%s завершилась (%v)", n.Name, err))
		}
		c.clearNode(i)
		n.cmd = nil
		close(n.exited)
	})
	return nil
}

func (c *cluster) kill(i int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := &c.nodes[i]
	if !n.Running {
		return nil
	}
	if err := syscall.Kill(-n.cmd.Process.Pid, syscall.SIGKILL); err != nil && err != syscall.ESRCH {
		return err
	}
	c.clearNode(i)
	c.log(n.Name + " остановлена")
	return nil
}

func (c *cluster) setNetwork(i int, connected bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodes[i].Isolated = !connected
	for _, l := range c.links {
		up := !c.nodes[l.A].Isolated && !c.nodes[l.B].Isolated
		if l.Up == up {
			continue
		}
		l.forward.setBlocked(!up)
		l.reverse.setBlocked(!up)
		l.Up = up
		action := " отключена"
		if up {
			action = " восстановлена"
		}
		c.log("Связь " + c.nodes[l.A].Name + " ↔ " + c.nodes[l.B].Name + action)
	}
}

// Called with c.mu held, including on an unexpected supervisor exit.
func (c *cluster) clearNode(i int) {
	n := &c.nodes[i]
	n.Running = false
	for _, group := range c.shards {
		for _, r := range group.Replicas {
			if r.Node == i {
				r.Ready, r.Leader, r.Offset = false, false, 0
			}
		}
	}
}

func (c *cluster) close() {
	c.cancel()
	for i := range c.nodes {
		c.kill(i)
	}
	c.workers.Wait()
	for _, l := range c.links {
		l.forward.shutdown()
		l.reverse.shutdown()
	}
	for _, n := range c.nodes {
		if n.repl != nil {
			n.repl.Close()
		}
	}
	for _, group := range c.shards {
		for _, r := range group.Replicas {
			r.engine.Close()
		}
	}
}
