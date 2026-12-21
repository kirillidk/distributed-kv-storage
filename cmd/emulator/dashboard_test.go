//go:build unix

package main

import (
	"testing"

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
