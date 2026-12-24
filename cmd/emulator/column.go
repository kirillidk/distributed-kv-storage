//go:build unix

package main

import (
	"context"
	"errors"
	"time"

	replv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/repl/v1"
	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func (d *finalDemo) matchesLayout(layout string) bool {
	return layout == d.layout || (d.column != nil && layout == d.column.Desired.TopologyRevision())
}

// Called by the startup loop, then by the dashboard observer. Only a
// coordinator operation matching the local trusted snapshot can launch D.
func (d *finalDemo) expandIfRequested(ctx context.Context, c *cluster) error {
	if d.column == nil || d.base == d.column.Desired {
		return nil
	}
	rpc, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	state, err := replv1.NewReplAdminServiceClient(c.nodes[0].repl).GetManifestStatus(rpc, &replv1.GetManifestStatusRequest{ClusterId: d.base.ClusterID})
	if err != nil || state.NodeId != d.base.Coordinator() {
		return nil
	}
	plan := d.column
	if state.GetOperation().GetRevision() != plan.Desired.Revision() && state.TopologyRevision != plan.Desired.TopologyRevision() {
		return nil
	}
	started, err := c.startColumn(plan)
	if err != nil || !started {
		return err
	}

	// Draining clusterstat can take several seconds. Keep the dashboard
	// controls available while the observer restarts the collector.
	d.stat.stop()
	next, err := startDemoProcess("clusterstat", "--manifest", c.columnPath, "--listen", d.statAddress)
	if err != nil {
		return err
	}
	d.stat = next
	d.base = plan.Desired
	return nil
}

func (c *cluster) startColumn(plan *manifest.ColumnAdditionPlan) (bool, error) {
	c.controlMu.Lock()
	defer c.controlMu.Unlock()
	c.mu.Lock()
	busy := c.busy
	c.mu.Unlock()
	if busy || c.ctx.Err() != nil {
		return false, nil
	}
	first := len(plan.Current.Nodes)
	if len(c.nodes) == first {
		if err := c.attachColumn(plan); err != nil {
			return false, err
		}
	}
	for i := first; i < len(c.nodes); i++ {
		if err := c.start(i); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (c *cluster) attachColumn(plan *manifest.ColumnAdditionPlan) error {
	for i, added := range plan.Added {
		if c.shards[i].ID != added.Shard.ID {
			return errors.New("candidate shard order differs from demo")
		}
	}
	credentials := grpc.WithTransportCredentials(insecure.NewCredentials())
	var connections []*grpc.ClientConn
	dial := func(addr string) (*grpc.ClientConn, error) {
		conn, err := grpc.NewClient(addr, credentials)
		if err != nil {
			for _, open := range connections {
				open.Close()
			}
			return nil, err
		}
		connections = append(connections, conn)
		return conn, nil
	}
	indices := make(map[string]int)
	nodes := make([]node, 0, len(plan.Nodes))
	for _, added := range plan.Nodes {
		conn, err := dial(added.Repl.ConnectAddr)
		if err != nil {
			return err
		}
		indices[added.ID] = len(c.nodes) + len(nodes)
		nodes = append(nodes, node{nodeState: nodeState{Name: added.ID}, manifest: c.columnPath, repl: conn})
	}
	engines := make([]*grpc.ClientConn, 0, len(plan.Added))
	for _, added := range plan.Added {
		engine, err := dial(added.Replica.Engine.ConnectAddr)
		if err != nil {
			return err
		}
		engines = append(engines, engine)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodes = append(c.nodes, nodes...)
	linked := make(map[[2]int]bool)
	for i, s := range c.shards {
		index := indices[plan.Added[i].Node.ID]
		for _, peer := range s.Replicas {
			pair := [2]int{peer.Node, index}
			if !linked[pair] {
				c.links = append(c.links, &link{A: peer.Node, B: index, Up: true})
				linked[pair] = true
			}
		}
		s.Replicas = append(s.Replicas, &replica{replicaState: replicaState{Node: index, Column: plan.Column}, engine: engines[i]})
	}
	return nil
}
