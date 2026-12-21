package manifest

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
)

type AddedReplica struct {
	Shard   Shard
	Replica Replica
}

func FormatColumnAddition(plan *ColumnAdditionPlan) string {
	var out strings.Builder
	fmt.Fprintf(&out, "column=%q node_id=%q shards=%d engines=+%d repl=+1 replacements=0\n", plan.Column, plan.Node.ID, len(plan.Added), len(plan.Added))
	for _, added := range plan.Added {
		fmt.Fprintf(&out, "shard_id=%q column=%q node_id=%q membership=add\n", added.Shard.ID, plan.Column, added.Replica.NodeID)
	}
	return out.String()
}

type ColumnAdditionPlan struct {
	Current *Manifest
	Desired *Manifest
	Node    Node
	Column  string
	Added   []AddedReplica
}

// ColumnAddition accepts only an append-only one-column topology change.
// Existing voter IDs, WAL paths and engine settings must remain byte-for-byte
// equivalent after canonicalization.
func ColumnAddition(current, desired *Manifest) (*ColumnAdditionPlan, error) {
	have, want := current.Canonical(), desired.Canonical()
	if have.Version != want.Version || have.ClusterID != want.ClusterID {
		return nil, fmt.Errorf("manifest version or cluster_id changed")
	}
	if len(want.Nodes) != len(have.Nodes)+1 {
		return nil, fmt.Errorf("column addition must add exactly one repl node")
	}
	var addedNode Node
	for _, node := range want.Nodes {
		if _, err := have.FindNode(node.ID); err != nil {
			if addedNode.ID != "" {
				return nil, fmt.Errorf("column addition adds multiple repl nodes")
			}
			addedNode = node
		}
	}
	if addedNode.ID == "" {
		return nil, fmt.Errorf("column addition did not add a node")
	}
	if len(want.Shards) != len(have.Shards) {
		return nil, fmt.Errorf("column addition cannot change shard count")
	}
	var column string
	result := &ColumnAdditionPlan{Current: current, Desired: desired, Node: addedNode}
	for i, oldShard := range have.Shards {
		newShard := want.Shards[i]
		if oldShard.ID != newShard.ID || len(newShard.Replicas) != len(oldShard.Replicas)+1 {
			return nil, fmt.Errorf("shard %q is not an append-only replica change", oldShard.ID)
		}
		for j := range oldShard.Replicas {
			if !reflect.DeepEqual(oldShard.Replicas[j], newShard.Replicas[j]) {
				return nil, fmt.Errorf("shard %q changes an existing replica", oldShard.ID)
			}
		}
		added := newShard.Replicas[len(oldShard.Replicas)]
		if added.NodeID != addedNode.ID || added.Column() == "" || slices.ContainsFunc(oldShard.Replicas, func(r Replica) bool { return r.Column() == added.Column() }) {
			return nil, fmt.Errorf("shard %q has an invalid added column", oldShard.ID)
		}
		if column == "" {
			column = added.Column()
		} else if column != added.Column() {
			return nil, fmt.Errorf("added column differs between shards")
		}
		result.Added = append(result.Added, AddedReplica{Shard: oldShard, Replica: added})
	}
	if column == "" {
		return nil, fmt.Errorf("added column is empty")
	}
	result.Column = column
	result.Current, result.Desired = current, desired
	return result, nil
}
