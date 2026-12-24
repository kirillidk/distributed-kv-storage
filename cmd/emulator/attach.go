//go:build unix

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"time"

	kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/deploy"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func runAttached(ctx context.Context, port int, manifestPath, proxyAddress, statAddress string) error {
	m, err := manifest.Load(manifestPath)
	if err != nil {
		return err
	}
	store, err := deploy.NewStore()
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(proxyAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	diagnostics := &http.Client{Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer diagnostics.CloseIdleConnections()
	ctx, cancel := context.WithCancel(ctx)
	c := &cluster{
		clusterOptions: clusterOptions{directPeers: true}, dashboardEnabled: true,
		writeClient: kvv1.NewKVServiceClient(conn), ctx: ctx, keyCount: 256, valueBytes: 4096,
		power: func(ctx context.Context, node string, start bool) error {
			return store.NodePower(ctx, m.ClusterID, node, start)
		},
		isolate: func(ctx context.Context, node string, blocked bool) error {
			return store.NodeIsolation(ctx, m.ClusterID, node, blocked)
		},
		readAttached: func(ctx context.Context, key string) ([]reading, error) {
			payload, err := json.Marshal(map[string]string{"key": key})
			if err != nil {
				return nil, err
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+statAddress+"/api/v1/replica-readings", bytes.NewReader(payload))
			if err != nil {
				return nil, err
			}
			req.Header.Set("Content-Type", "application/json")
			res, err := diagnostics.Do(req)
			if err != nil {
				return nil, err
			}
			defer res.Body.Close()
			if res.StatusCode != http.StatusOK {
				return nil, fmt.Errorf("сравнение реплик недоступно: clusterstat HTTP %d", res.StatusCode)
			}
			var rows []reading
			err = json.NewDecoder(io.LimitReader(res.Body, 8<<20)).Decode(&rows)
			return rows, err
		},
	}
	c.projectID = m.ClusterID
	c.setObservedTopology(m)
	d := &finalDemo{base: m, layout: m.TopologyRevision(), statAddress: statAddress,
		columns: make(map[replicaID]string), builds: make(map[replicaID]map[string]string),
		revisions: make(map[string]map[replicaID]string), metricsAddrs: make(map[replicaID]string),
	}
	d.metricsURL = func(id replicaID) string {
		query := url.Values{"shard_id": {id.shard}}
		return "http://" + statAddress + "/api/v1/components/" + url.PathEscape(id.node) + "/kv-engine/metrics?" + query.Encode()
	}
	c.workers.Go(func() { c.generateLoad(ctx) })
	c.workers.Go(func() { d.observeAttached(ctx, c, manifestPath) })
	defer func() { cancel(); c.workers.Wait() }()
	listener, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return err
	}
	defer listener.Close()
	server := &http.Server{Handler: c.handler(listener.Addr().String()), ReadHeaderTimeout: 5 * time.Second}
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// The shard slice stays fixed so the load generator preserves its counters.
// Node indices remain stable while the coordinator admits new replicas.
func (c *cluster) setObservedTopology(m *manifest.Manifest) {
	if c.shards == nil {
		keys := loadKeys(len(m.Shards), c.keyCount)
		for i, shardID := range m.SortedShards() {
			c.shards = append(c.shards, &shard{ID: shardID.ID, Key: exampleKey("demo/message", i, len(m.Shards)), LoadKeys: keys[i]})
		}
	}
	index := make(map[string]int)
	for i, n := range c.nodes {
		index[n.Name] = i
	}
	for _, n := range m.Nodes {
		if _, ok := index[n.ID]; !ok {
			index[n.ID] = len(c.nodes)
			c.nodes = append(c.nodes, node{nodeState: nodeState{Name: n.ID}})
		}
	}
	for i, sh := range m.SortedShards() {
		group := c.shards[i]
		if len(group.Replicas) == len(sh.Replicas) {
			continue
		}
		existing := make(map[int]bool, len(group.Replicas))
		for _, r := range group.Replicas {
			existing[r.Node] = true
		}
		for _, r := range sh.Replicas {
			n := index[r.NodeID]
			if existing[n] {
				continue
			}
			for _, peer := range group.Replicas {
				c.links = append(c.links, &link{A: peer.Node, B: n, Up: true})
			}
			group.Replicas = append(group.Replicas, &replica{replicaState: replicaState{Column: r.Column(), Node: n}})
		}
	}
}

func (d *finalDemo) observeAttached(ctx context.Context, c *cluster, path string) {
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	tick := time.NewTicker(350 * time.Millisecond)
	defer tick.Stop()
	var previous *demoView
	var history rolloutHistory
	for {
		current, err := manifest.Load(path)
		if err == nil {
			d.base, d.layout, d.column = current, current.TopologyRevision(), nil
			remote, _ := getManifestStatus(ctx, client, d.statAddress, "")
			pending, _ := manifest.Load(filepath.Join(filepath.Dir(path), "pending.yaml"))
			if pending != nil && pending.ClusterID == current.ClusterID && remote.GetOperation().GetRevision() == pending.Revision() {
				if plan, err := manifest.ColumnTopology(current, pending); err == nil {
					d.base, d.column = pending, plan
				}
				d.registerAttachedBuilds(pending)
			}
			d.registerAttachedBuilds(current)
		}
		view := d.collect(ctx, client, previous)
		expected := len(d.revisions[view.CurrentRevision])
		if d.column != nil {
			expected = len(d.revisions[d.column.Current.Revision()])
		}
		history.observe(view, expected)
		c.mu.Lock()
		c.setObservedTopology(d.base)
		c.updateAttachedReplicas(view)
		view.computeQuorumAndCatchUp(d, previous, c.nodes, c.rate == 0 && c.activeLoad == 0)
		c.demoView = view
		c.mu.Unlock()
		previous = view
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// Attached mode has no direct engine probes. Publish the same status sample
// to both the overview and the matrix, clearing stale roles on disconnect.
func (c *cluster) updateAttachedReplicas(view *demoView) {
	for i := range c.nodes {
		n := &c.nodes[i]
		_, n.Running = view.Replicas[n.Name]
		n.Isolated, n.IsolationAvailable = view.isolation[n.Name]
	}
	for _, sh := range c.shards {
		for _, r := range sh.Replicas {
			nodeID := c.nodes[r.Node].Name
			report := view.Replicas[nodeID][sh.ID]
			r.Ready = report.Ready
			r.Leader = !c.nodes[r.Node].Isolated && report.LeaderID == nodeID && report.HasQuorum
			r.Offset = report.Applied
		}
	}
	for _, link := range c.links {
		link.Up = !c.nodes[link.A].Isolated && !c.nodes[link.B].Isolated
	}
}

func (d *finalDemo) registerAttachedBuilds(m *manifest.Manifest) {
	revision := m.Revision()
	if _, exists := d.revisions[revision]; exists {
		return
	}
	rows := make(map[replicaID]string)
	for _, sh := range m.Shards {
		for _, r := range sh.Replicas {
			id := replicaID{r.NodeID, sh.ID}
			engine := r.Engine.Revision()
			d.columns[id], rows[id] = r.Column(), engine
			if d.builds[id] == nil {
				d.builds[id] = make(map[string]string)
			}
			d.builds[id][engine] = finalBuild(r.Engine.Command)
			d.metricsAddrs[id] = r.Engine.ConnectAddr
		}
	}
	d.revisions[revision] = rows
}
