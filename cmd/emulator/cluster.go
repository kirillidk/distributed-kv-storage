//go:build unix

package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gopkg.in/yaml.v3"
)

type nodeState struct {
	Name               string `json:"name"`
	Running            bool   `json:"running"`
	Isolated           bool   `json:"isolated"`
	IsolationAvailable bool   `json:"isolation_available"`
}

type node struct {
	nodeState
	manifest string
	cmd      *exec.Cmd
	exited   chan struct{}
	repl     *grpc.ClientConn
}

type replicaState struct {
	Column string `json:"column"`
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

const directPeersMessage = "Изоляция сети недоступна при прямых соединениях между узлами"

type clusterOptions struct {
	column        *manifest.Manifest
	columnPath    string
	directPeers   bool
	proxyAddress  string
	stateDir      string
	manifestToken string
	endpoints     []string
}

type cluster struct {
	clusterOptions
	projectID        string
	power            func(context.Context, string, bool) error
	isolate          func(context.Context, string, bool) error
	readAttached     func(context.Context, string) ([]reading, error)
	writeConn        *grpc.ClientConn
	writeClient      kvv1.KVServiceClient
	mu               sync.Mutex
	controlMu        sync.Mutex
	ctx              context.Context
	busy             bool
	proof            proofState
	keyCount         int
	valueBytes       int
	activeLoad       int
	demoView         *demoView
	dashboardEnabled bool
	nodes            []node
	links            []*link
	shards           []*shard
	events           []event
	replBin          string
	rate             int
	workers          sync.WaitGroup
	cancel           context.CancelFunc
}

func (c *cluster) log(message string) {
	c.events = append(c.events, event{time.Now(), message})
	if len(c.events) > 60 {
		c.events = slices.Delete(c.events, 0, 1)
	}
}

func newCluster(dir, replBin, manifestPath string, options clusterOptions) (*cluster, error) {
	return startCluster(context.Background(), dir, replBin, manifestPath, options)
}

func startCluster(startup context.Context, dir, replBin, manifestPath string, options clusterOptions) (*cluster, error) {
	ctx, cancel := context.WithCancel(context.Background())
	c := &cluster{clusterOptions: options, replBin: replBin, cancel: cancel, ctx: ctx, keyCount: 256, valueBytes: 256}
	if err := c.configure(dir, manifestPath); err != nil {
		c.close()
		return nil, err
	}
	for i := range c.nodes {
		if err := startup.Err(); err != nil {
			c.close()
			return nil, err
		}
		if err := c.start(i); err != nil {
			c.close()
			return nil, err
		}
	}
	c.workers.Go(func() { c.monitor(ctx) })
	c.workers.Go(func() { c.generateLoad(ctx) })
	return c, nil
}

func (c *cluster) configure(dir, manifestPath string) error {
	m, err := manifest.Load(manifestPath)
	if err != nil {
		return err
	}
	topology := m.Canonical()
	// All processes share the same host. Check endpoints before opening any
	// proxies so we neither attach to an existing cluster nor reuse its ports.
	var reserved []net.Listener
	defer func() {
		for _, l := range reserved {
			l.Close()
		}
	}()
	reserve := func(addr string) error {
		host, _, err := net.SplitHostPort(addr)
		if err != nil || (host != "localhost" && !net.ParseIP(host).IsLoopback()) {
			return fmt.Errorf("demo requires local loopback addresses, got %q", addr)
		}
		l, err := net.Listen("tcp", addr)
		if err != nil {
			return fmt.Errorf("reserve demo endpoint %s: %w", addr, err)
		}
		reserved = append(reserved, l)
		return nil
	}

	for _, addr := range c.endpoints {
		if err := reserve(addr); err != nil {
			return err
		}
	}

	// Keep node addresses stable for the process waiters when the column joins.
	capacity := len(topology.Nodes)
	if c.column != nil {
		capacity = len(c.column.Nodes)
	}
	c.nodes = make([]node, len(topology.Nodes), capacity)
	if c.column != nil {
		c.columnPath = filepath.Join(dir, "column-candidate.yaml")
		data, err := c.column.ExpandedYAML()
		if err != nil {
			return err
		}
		if err := os.WriteFile(c.columnPath, data, 0600); err != nil {
			return err
		}
	}
	c.links = []*link{}
	index := make(map[string]int)
	connect := grpc.WithTransportCredentials(insecure.NewCredentials())
	if c.proxyAddress != "" {
		c.writeConn, err = grpc.NewClient(c.proxyAddress, connect, grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		c.writeClient = kvv1.NewKVServiceClient(c.writeConn)
	}
	for i, entry := range topology.Nodes {
		addr := entry.Repl.ConnectAddr
		if addr != entry.Repl.ListenAddr {
			return fmt.Errorf("demo node %s requires matching repl listen_addr and connect_addr", entry.ID)
		}
		if err := reserve(addr); err != nil {
			return err
		}
		index[entry.ID] = i
		n := &c.nodes[i]
		n.Name = entry.ID
		n.repl, err = grpc.NewClient(addr, connect)
		if err != nil {
			return err
		}
	}
	dirs := make(map[string]bool)
	keys := loadKeys(len(topology.Shards), c.keyCount)
	for i, entry := range topology.Shards {
		count := len(topology.Shards)
		group := &shard{ID: entry.ID, Key: exampleKey("demo/message", i, count), LoadKeys: keys[i]}
		c.shards = append(c.shards, group)
		for _, r := range entry.Replicas {
			path, err := filepath.Abs(r.DataDir)
			if err != nil {
				return err
			}
			if dirs[path] {
				return fmt.Errorf("demo replicas share data directory %q", path)
			}
			dirs[path] = true
			addr := r.Engine.ConnectAddr
			if err := reserve(addr); err != nil {
				return err
			}
			engine, err := grpc.NewClient(addr, connect)
			if err != nil {
				return err
			}
			group.Replicas = append(group.Replicas, &replica{replicaState: replicaState{Node: index[r.NodeID], Column: r.Column()}, engine: engine})
		}
	}

	// A node pair shares one link across all its common shards.
	routes := make([]map[int]string, len(c.nodes))
	for i := range routes {
		routes[i] = make(map[int]string)
	}
	for _, group := range c.shards {
		for k, src := range group.Replicas {
			for _, dst := range group.Replicas[k+1:] {
				i, j := src.Node, dst.Node
				if _, exists := routes[i][j]; exists {
					continue
				}
				l := &link{A: i, B: j, Up: true}
				if !c.directPeers {
					l.forward, err = newProxy(topology.Nodes[j].Repl.ListenAddr)
					if err != nil {
						return err
					}
					l.reverse, err = newProxy(topology.Nodes[i].Repl.ListenAddr)
					if err != nil {
						l.forward.shutdown()
						return err
					}
					routes[i][j], routes[j][i] = l.forward.Addr().String(), l.reverse.Addr().String()
				} else {
					routes[i][j], routes[j][i] = "", ""
				}
				c.links = append(c.links, l)
			}
		}
	}
	if c.directPeers {
		path := filepath.Join(dir, "cluster.yaml")
		data, err := topology.ExpandedYAML()
		if err != nil {
			return err
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			return err
		}
		for i := range c.nodes {
			c.nodes[i].manifest = path
		}
		return nil
	}

	// Only remote repl addresses differ between the temporary node views.
	for i := range c.nodes {
		for j, n := range topology.Nodes {
			topology.Nodes[j].Repl.ConnectAddr = cmp.Or(routes[i][j], n.Repl.ListenAddr)
		}
		path := filepath.Join(dir, fmt.Sprintf("node-%d.yaml", i))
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
	args := []string{"--manifest", n.manifest, "--node-id", n.Name}
	if c.columnPath != "" {
		if n.manifest == c.columnPath {
			args = append([]string{"--learner"}, args...)
		} else {
			args = append(args, "--column-manifest", c.columnPath)
		}
	}
	if c.stateDir != "" {
		// repl namespaces the persistent state files by node ID.
		args = append(args, "--state-dir", c.stateDir)
	}
	cmd := exec.Command(c.replBin, args...)
	cmd.Env = append(os.Environ(), "PATH="+filepath.Dir(c.replBin)+string(os.PathListSeparator)+os.Getenv("PATH"))
	if c.manifestToken != "" {
		cmd.Env = append(cmd.Env, manifestTokenEnv+"="+c.manifestToken)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	n.cmd, n.Running, n.exited = cmd, true, make(chan struct{})
	c.log(n.Name + " started")
	c.workers.Go(func() {
		err := cmd.Wait()
		c.mu.Lock()
		defer c.mu.Unlock()
		// If repl itself exited unexpectedly, also stop its supervised engine.
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		n := &c.nodes[i] // column addition may have reallocated the slice
		if n.Running {
			c.log(fmt.Sprintf("%s exited (%v)", n.Name, err))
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
	c.log(n.Name + " stopped")
	return nil
}

func (c *cluster) setNetwork(i int, connected bool) error {
	if c.directPeers {
		return errors.New(directPeersMessage)
	}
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
		action := " disconnected"
		if up {
			action = " restored"
		}
		c.log("Link " + c.nodes[l.A].Name + " <-> " + c.nodes[l.B].Name + action)
	}
	return nil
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
	// Let repl stop and reap its engines. Bound shutdown even if a child hangs.
	c.mu.Lock()
	for i := range c.nodes {
		if cmd := c.nodes[i].cmd; cmd != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
	}
	c.mu.Unlock()
	timer := time.AfterFunc(8*time.Second, func() {
		for i := range c.nodes {
			_ = c.kill(i)
		}
	})
	c.workers.Wait()
	timer.Stop()
	for _, l := range c.links {
		if l.forward != nil {
			l.forward.shutdown()
			l.reverse.shutdown()
		}
	}
	if c.writeConn != nil {
		c.writeConn.Close()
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
