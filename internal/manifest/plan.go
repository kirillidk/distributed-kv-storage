package manifest

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"

	"gopkg.in/yaml.v3"
)

// Canonical returns an independent, deterministic explicit manifest.
func (m *Manifest) Canonical() Manifest {
	result := *m
	result.Nodes = slices.Clone(m.Nodes)
	slices.SortFunc(result.Nodes, func(a, b Node) int { return cmp.Compare(a.ID, b.ID) })
	for i := range result.Nodes {
		repl := &result.Nodes[i].Repl
		if repl.LogDir != "" {
			repl.LogDir = filepath.Clean(repl.LogDir)
		}
	}
	result.Shards = m.SortedShards()
	for i := range result.Shards {
		shard := &result.Shards[i]
		shard.Replicas = slices.Clone(shard.Replicas)
		slices.SortFunc(shard.Replicas, func(a, b Replica) int { return cmp.Compare(a.NodeID, b.NodeID) })
		for j := range shard.Replicas {
			r := &shard.Replicas[j]
			r.ColumnID = r.Column()
			r.DataDir = filepath.Clean(r.DataDir)
			r.Engine.Command = slices.Clone(r.Engine.Command)
		}
	}
	return result
}

func (m *Manifest) ExpandedYAML() ([]byte, error) {
	return yaml.Marshal(m.Canonical())
}

func (m *Manifest) Revision() string {
	return revision(m.Canonical())
}

func (m *Manifest) TopologyRevision() string {
	members := m.Canonical()
	for _, shard := range members.Shards {
		for i := range shard.Replicas {
			engine := &shard.Replicas[i].Engine
			*engine = Engine{ConnectAddr: engine.ConnectAddr}
		}
	}
	return revision(members)
}

func (e Engine) Revision() string {
	return revision(e)
}

// These values contain only JSON-serializable scalars, structs and slices.
func revision(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (m *Manifest) Coordinator() string {
	var first string
	for _, shard := range m.Shards {
		for _, r := range shard.Replicas {
			if first == "" || r.NodeID < first {
				first = r.NodeID
			}
		}
	}
	return first
}

type EngineChange struct {
	ShardID, ColumnID, NodeID string
	Current, Desired          Engine
}

func (c EngineChange) Restart() bool {
	return !slices.Equal(c.Current.Command, c.Desired.Command)
}

// Plan rejects changes to placement before reporting engine settings changes.
func Plan(current, desired *Manifest) ([]EngineChange, error) {
	have, want := current.Canonical(), desired.Canonical()
	if have.Version != want.Version || have.ClusterID != want.ClusterID {
		return nil, fmt.Errorf("manifest version or cluster_id changed")
	}
	if !slices.EqualFunc(have.Shards, want.Shards, func(a, b Shard) bool { return a.ID == b.ID }) {
		return nil, fmt.Errorf("shard IDs changed the key hash assignment")
	}
	var changes []EngineChange
	for i, shard := range have.Shards {
		next := want.Shards[i]
		if !slices.EqualFunc(shard.Replicas, next.Replicas, func(a, b Replica) bool { return a.NodeID == b.NodeID }) {
			return nil, fmt.Errorf("shard %q changed its voter placement", shard.ID)
		}
		for j, replica := range shard.Replicas {
			target := next.Replicas[j]
			if replica.ColumnID != target.ColumnID || replica.DataDir != target.DataDir {
				return nil, fmt.Errorf("shard %q on node %q changed its column or WAL binding", shard.ID, replica.NodeID)
			}
			if replica.Engine.ConnectAddr != target.Engine.ConnectAddr {
				return nil, fmt.Errorf("shard %q on node %q changed its engine address", shard.ID, replica.NodeID)
			}
			if !slices.Equal(replica.Engine.Command, target.Engine.Command) ||
				replica.Engine.RestartDelay != target.Engine.RestartDelay ||
				replica.Engine.ShutdownTimeout != target.Engine.ShutdownTimeout {
				changes = append(changes, EngineChange{shard.ID, replica.ColumnID, replica.NodeID, replica.Engine, target.Engine})
			}
		}
	}
	if !slices.Equal(have.Nodes, want.Nodes) {
		return nil, fmt.Errorf("repl nodes, addresses or log directories changed")
	}
	return changes, nil
}
