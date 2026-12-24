//go:build unix

package main

import (
	"testing"

	"github.com/kirillidk/distributed-kv-storage/internal/manifest"
	"github.com/stretchr/testify/require"
)

func TestRolloutHistoryKeepsCompletedChanges(t *testing.T) {
	history := rolloutHistory{}
	base := &demoView{
		CoordinatorOK: true,
		Operation:     &rolloutView{Generation: 0, Phase: "COMPLETED"},
		Replicas: map[string]map[string]replicaView{
			"node-a": {"shard-0": {NodeID: "node-a", ShardID: "shard-0", PID: 10, Revision: "base", Generation: 0, Ready: true}},
		},
	}
	history.observe(base, 1)
	next := &demoView{
		CoordinatorOK: true,
		Operation:     &rolloutView{Generation: 1, Phase: "COMPLETED"},
		Replicas: map[string]map[string]replicaView{
			"node-a": {"shard-0": {NodeID: "node-a", ShardID: "shard-0", PID: 11, Revision: "selected", Generation: 1, Ready: true}},
		},
	}
	history.observe(next, 1)
	require.Equal(t, pidChange{Before: 10, After: 11}, next.Changes["node-a"]["shard-0"])
	nextPoll := &demoView{
		CoordinatorOK: true,
		Operation:     next.Operation,
		Replicas: map[string]map[string]replicaView{
			"node-a": {"shard-0": {NodeID: "node-a", ShardID: "shard-0", PID: 11, Revision: "selected", Generation: 1, Ready: true}},
		},
	}
	history.observe(nextPoll, 1)
	require.Equal(t, next.Changes, nextPoll.Changes)
}

func TestRolloutHistorySeparatesCrashRestart(t *testing.T) {
	history := rolloutHistory{}
	history.observe(&demoView{CoordinatorOK: true, Operation: &rolloutView{Generation: 1},
		Replicas: map[string]map[string]replicaView{"node-a": {"shard-0": {NodeID: "node-a", ShardID: "shard-0", PID: 20, Revision: "selected", Generation: 1, Ready: true}}}}, 1)
	history.observe(&demoView{CoordinatorOK: true, Operation: &rolloutView{Generation: 1},
		Replicas: map[string]map[string]replicaView{"node-a": {"shard-0": {NodeID: "node-a", ShardID: "shard-0", PID: 0, Revision: "selected", Generation: 1, Ready: false}}}}, 1)
	restarted := &demoView{CoordinatorOK: true, Operation: &rolloutView{Generation: 1},
		Replicas: map[string]map[string]replicaView{"node-a": {"shard-0": {NodeID: "node-a", ShardID: "shard-0", PID: 21, Revision: "selected", Generation: 1, Ready: true}}}}
	history.observe(restarted, 1)
	require.Equal(t, pidChange{Before: 20, After: 21}, restarted.Restarts["node-a"]["shard-0"])
	require.Empty(t, restarted.Changes)
}

func TestBrowseErrorDoesNotExposeDetails(t *testing.T) {
	require.Equal(t, "Ошибка авторизации или доступа", browseError("rpc error: code = Unauthenticated desc = token /tmp/private"))
	require.NotContains(t, browseError("some secret path /tmp/private"), "/tmp/private")
}

func TestDashboardQuorumIgnoresTermFromIsolatedNode(t *testing.T) {
	d := &finalDemo{base: &manifest.Manifest{Shards: []manifest.Shard{{
		ID: "shard-0", Replicas: []manifest.Replica{{NodeID: "a"}, {NodeID: "b"}, {NodeID: "c"}, {NodeID: "d"}},
	}}}}
	view := &demoView{Replicas: map[string]map[string]replicaView{
		"a": {"shard-0": {NodeID: "a", Term: 3, LeaderID: "a", HasQuorum: true}},
		"b": {"shard-0": {NodeID: "b", Term: 3, LeaderID: "a"}},
		"c": {"shard-0": {NodeID: "c", Term: 3, LeaderID: "a"}},
		"d": {"shard-0": {NodeID: "d", Term: 9}},
	}}
	nodes := []node{
		{nodeState: nodeState{Name: "a", Running: true}},
		{nodeState: nodeState{Name: "b", Running: true}},
		{nodeState: nodeState{Name: "c", Running: true}},
		{nodeState: nodeState{Name: "d", Running: true, Isolated: true}},
	}
	view.computeQuorumAndCatchUp(d, nil, nodes, false)
	require.NotNil(t, view.Quorum["shard-0"])
	require.True(t, *view.Quorum["shard-0"])
	nodes[3].Isolated = false
	view.computeQuorumAndCatchUp(d, nil, nodes, false)
	require.False(t, *view.Quorum["shard-0"])
}

func TestAttachedOverviewUsesShardStatus(t *testing.T) {
	c := &cluster{nodes: []node{{nodeState: nodeState{Name: "a"}}},
		shards: []*shard{{ID: "s1", Replicas: []*replica{{}}}, {ID: "s2", Replicas: []*replica{{}}}}}
	view := &demoView{Replicas: map[string]map[string]replicaView{
		"a": {"s1": {Ready: true, LeaderID: "a", HasQuorum: true, Applied: 42}, "s2": {Ready: true, LeaderID: "b", Applied: 7}},
	}}
	c.updateAttachedReplicas(view)
	require.True(t, c.nodes[0].Running)
	require.Equal(t, replicaState{Ready: true, Leader: true, Offset: 42}, c.shards[0].Replicas[0].replicaState)
	require.Equal(t, replicaState{Ready: true, Offset: 7}, c.shards[1].Replicas[0].replicaState)
	c.updateAttachedReplicas(&demoView{})
	require.False(t, c.nodes[0].Running)
	require.Equal(t, replicaState{}, c.shards[0].Replicas[0].replicaState)
}
