package manifest

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColumnAdditionRejectsMixedChangesAndAddsOneReplicaPerShard(t *testing.T) {
	current, err := Load("../../examples/column.yaml")
	require.NoError(t, err)
	desired, err := Load("../../examples/with-d.yaml")
	require.NoError(t, err)
	plan, err := ColumnAddition(current, desired)
	require.NoError(t, err)
	require.Equal(t, "d", plan.Column)
	require.Len(t, plan.Added, 7)
	require.Len(t, plan.Nodes, len(current.Shards))
	for i, shard := range current.Shards {
		id := shard.ID + "-d"
		require.Equal(t, id, plan.Nodes[i].ID)
		require.Equal(t, id, plan.Added[i].Node.ID)
	}
	moved := desired.Canonical()
	moved.Nodes[0].Repl.ConnectAddr = "127.0.0.1:7777"
	_, err = ColumnAddition(current, &moved)
	require.Error(t, err)
	bad := desired.Canonical()
	bad.Shards[0].Replicas[0].Engine.Command = append(bad.Shards[0].Replicas[0].Engine.Command, "--bad")
	_, err = ColumnAddition(current, &bad)
	require.Error(t, err)
}

func TestColumnAdditionMatchesStableIDs(t *testing.T) {
	current, err := Load("../../examples/column.yaml")
	require.NoError(t, err)
	data, err := os.ReadFile("../../examples/with-d.yaml")
	require.NoError(t, err)
	// The new node sorts between existing members in each shard.
	desired := decodeCompact(t, strings.Replace(string(data), "    d:", "    aa:", 1))
	addition, err := ColumnAddition(current, desired)
	require.NoError(t, err)
	require.Equal(t, "aa", addition.Column)
	require.Len(t, addition.Added, len(current.Shards))
	require.Equal(t, "shard-0-aa", addition.Added[0].Replica.NodeID)
}

func TestDemoBuildChanges(t *testing.T) {
	current, err := Load("../../examples/base.yaml")
	require.NoError(t, err)
	require.Len(t, current.Shards, 7)
	require.Len(t, current.Nodes, 21)
	for _, step := range []struct {
		name   string
		shards []int
	}{
		{"selected", []int{0, 1, 3, 5, 6}},
		{"column", []int{2, 4}},
		{"column", nil},
	} {
		next, err := Load("../../examples/" + step.name + ".yaml")
		require.NoError(t, err)
		changes, err := Plan(current, next)
		require.NoError(t, err)
		require.Len(t, changes, len(step.shards))
		for i, change := range changes {
			require.Equal(t, fmt.Sprintf("shard-%d", step.shards[i]), change.ShardID)
			require.Equal(t, "c", change.ColumnID)
			require.True(t, change.Restart())
		}
		current = next
	}
}
