package manifest

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
)

type AddedReplica struct {
	Node    Node
	Shard   Shard
	Replica Replica
}

func FormatColumnAddition(plan *ColumnAdditionPlan) string {
	var out strings.Builder
	fmt.Fprintf(&out, "column=%q shards=%d engines=+%d repl=+%d replacements=0\n", plan.Column, len(plan.Added), len(plan.Added), len(plan.Nodes))
	for _, added := range plan.Added {
		fmt.Fprintf(&out, "shard_id=%q column=%q node_id=%q membership=add\n", added.Shard.ID, plan.Column, added.Replica.NodeID)
	}
	return out.String()
}

type ColumnAdditionPlan struct {
	Current *Manifest
	Desired *Manifest
	Nodes   []Node
	Column  string
	Added   []AddedReplica
}

// ColumnAddition accepts only an append-only one-column topology change.
// Existing voter IDs, WAL paths and engine settings must remain byte-for-byte
// equivalent after canonicalization.
func ColumnAddition(current, desired *Manifest) (*ColumnAdditionPlan, error) {
	return columnPlan(current, desired, false)
}

// ColumnTopology checks placement at startup, before earlier build rollouts.
func ColumnTopology(current, desired *Manifest) (*ColumnAdditionPlan, error) {
	return columnPlan(current, desired, true)
}

func columnPlan(current, desired *Manifest, topologyOnly bool) (*ColumnAdditionPlan, error) {
	have, want := current.Canonical(), desired.Canonical()
	if have.Version != want.Version || have.ClusterID != want.ClusterID {
		return nil, fmt.Errorf("manifest version or cluster_id changed")
	}
	if len(have.Nodes) == 0 || len(want.Nodes) <= len(have.Nodes) || have.Coordinator() != want.Coordinator() {
		return nil, fmt.Errorf("column addition must add nodes and preserve the coordinator")
	}
	result := &ColumnAdditionPlan{Current: current, Desired: desired}
	// New node IDs may sort between existing nodes when each shard has its own repl.
	addedNodes := make(map[string]Node)
	old := 0
	for _, node := range want.Nodes {
		if old < len(have.Nodes) && have.Nodes[old].ID == node.ID {
			if !reflect.DeepEqual(have.Nodes[old], node) {
				return nil, fmt.Errorf("column addition changes node %q", node.ID)
			}
			old++
			continue
		}
		addedNodes[node.ID] = node
		result.Nodes = append(result.Nodes, node)
	}
	if old != len(have.Nodes) {
		return nil, fmt.Errorf("column addition must preserve existing nodes")
	}
	used := make(map[string]bool)
	if len(want.Shards) != len(have.Shards) {
		return nil, fmt.Errorf("column addition cannot change shard count")
	}
	var column string
	for i, oldShard := range have.Shards {
		newShard := want.Shards[i]
		if oldShard.ID != newShard.ID || len(newShard.Replicas) != len(oldShard.Replicas)+1 {
			return nil, fmt.Errorf("shard %q is not an append-only replica change", oldShard.ID)
		}
		var added Replica
		matched := 0
		for _, next := range newShard.Replicas {
			if _, isNew := addedNodes[next.NodeID]; isNew {
				if added.NodeID != "" {
					return nil, fmt.Errorf("shard %q adds more than one replica", oldShard.ID)
				}
				added = next
				continue
			}
			if matched == len(oldShard.Replicas) {
				return nil, fmt.Errorf("shard %q changes an existing replica", oldShard.ID)
			}
			old := oldShard.Replicas[matched]
			if topologyOnly && old.Engine.ConnectAddr == next.Engine.ConnectAddr {
				old.Engine = next.Engine
			}
			if !reflect.DeepEqual(old, next) {
				return nil, fmt.Errorf("shard %q changes an existing replica", oldShard.ID)
			}
			matched++
		}
		node, ok := addedNodes[added.NodeID]
		if !ok || added.Column() == "" || slices.ContainsFunc(oldShard.Replicas, func(r Replica) bool { return r.Column() == added.Column() }) {
			return nil, fmt.Errorf("shard %q has an invalid added column", oldShard.ID)
		}
		if column == "" {
			column = added.Column()
		} else if column != added.Column() {
			return nil, fmt.Errorf("added column differs between shards")
		}
		used[node.ID] = true
		result.Added = append(result.Added, AddedReplica{Node: node, Shard: oldShard, Replica: added})
	}
	if column == "" {
		return nil, fmt.Errorf("added column is empty")
	}
	result.Column = column
	if len(used) != len(addedNodes) {
		return nil, fmt.Errorf("column addition contains unused nodes")
	}
	return result, nil
}
